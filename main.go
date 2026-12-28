// pgair-bridge runs inside Condense. It accepts batches of Kafka records over HTTPS
// (sent by the forwarder on the source VM) and produces them, in order, to the
// Condense Kafka. A batch is acknowledged only after Kafka has accepted every record.
package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"crypto/tls"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Record is one Kafka record. Key and Value are raw bytes (base64 in JSON); a null Value is a tombstone.
type Record struct {
	Topic string `json:"topic"`
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

type batch struct {
	Records []Record `json:"records"`
}

type config struct {
	brokers               []string
	user, pass, mechanism string
	tls                   bool
	token, port, prefix   string
	partitions            int32
	maxBody               int64
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func loadConfig() (config, error) {
	p, err := strconv.Atoi(env("TOPIC_PARTITIONS", "12"))
	if err != nil || p < 1 {
		return config{}, fmt.Errorf("TOPIC_PARTITIONS must be a positive number")
	}
	c := config{
		user: env("KAFKA_USERNAME", ""), pass: os.Getenv("KAFKA_PASSWORD"),
		mechanism: strings.ToUpper(env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")),
		tls:       env("KAFKA_SSL", "false") == "true",
		token:     os.Getenv("BRIDGE_TOKEN"), port: env("PORT", "8080"),
		prefix:     env("TOPIC_PREFIX", "pgair."),
		partitions: int32(p), maxBody: 16 << 20,
	}
	if b := env("KAFKA_BROKERS", ""); b != "" {
		c.brokers = strings.Split(b, ",")
	}
	if len(c.brokers) == 0 {
		return c, errors.New("KAFKA_BROKERS must be set")
	}
	if len(c.token) < 16 {
		return c, errors.New("BRIDGE_TOKEN must be set (at least 16 characters)")
	}
	return c, nil
}

func (c config) kafkaOpts() ([]kgo.Opt, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(60 * time.Second),
		kgo.ProducerBatchMaxBytes(1 << 20),
		kgo.ProducerLinger(5 * time.Millisecond),
	}
	if c.user != "" {
		auth := scram.Auth{User: c.user, Pass: c.pass}
		switch c.mechanism {
		case "SCRAM-SHA-512":
			opts = append(opts, kgo.SASL(auth.AsSha512Mechanism()))
		case "SCRAM-SHA-256":
			opts = append(opts, kgo.SASL(auth.AsSha256Mechanism()))
		default:
			return nil, fmt.Errorf("unsupported KAFKA_SASL_MECHANISM %q", c.mechanism)
		}
	}
	if c.tls {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	return opts, nil
}

type server struct {
	cfg    config
	cl     *kgo.Client
	adm    *kadm.Client
	mu     sync.Mutex // one batch at a time keeps the forwarder's order across requests
	known  sync.Map   // topics already checked
	counts struct {
		sync.Mutex
		batches, records int64
	}
}

// ensureTopics creates missing topics with cfg.partitions. Failure (e.g. no ACL) is logged;
// producing still works if the broker auto-creates or the topics already exist.
func (s *server) ensureTopics(ctx context.Context, topics []string) {
	var missing []string
	for _, t := range topics {
		if _, ok := s.known.Load(t); !ok {
			missing = append(missing, t)
		}
	}
	if len(missing) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	res, err := s.adm.CreateTopics(ctx, s.cfg.partitions, -1, nil, missing...)
	if err != nil {
		slog.Warn("topic check failed; relying on existing or auto-created topics", "err", err)
	}
	for _, r := range res {
		if r.Err == nil {
			slog.Info("topic created", "topic", r.Topic, "partitions", s.cfg.partitions)
		} else if !strings.Contains(r.Err.Error(), "TOPIC_ALREADY_EXISTS") {
			slog.Warn("could not create topic", "topic", r.Topic, "err", r.Err)
		}
	}
	for _, t := range missing {
		s.known.Store(t, true)
	}
}

func (s *server) authorized(r *http.Request) bool {
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.token)) == 1
}

func (s *server) records(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var b batch
	if err := json.NewDecoder(io.LimitReader(r.Body, s.cfg.maxBody)).Decode(&b); err != nil {
		http.Error(w, "bad JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	topics := map[string]bool{}
	recs := make([]*kgo.Record, 0, len(b.Records))
	for i, rec := range b.Records {
		if !strings.HasPrefix(rec.Topic, s.cfg.prefix) {
			http.Error(w, fmt.Sprintf("record %d: topic %q not allowed", i, rec.Topic), http.StatusBadRequest)
			return
		}
		topics[rec.Topic] = true
		recs = append(recs, &kgo.Record{Topic: rec.Topic, Key: rec.Key, Value: rec.Value})
	}
	list := make([]string, 0, len(topics))
	for t := range topics {
		list = append(list, t)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureTopics(r.Context(), list)
	// ProduceSync keeps per-partition order and returns once every record is acknowledged.
	if err := s.cl.ProduceSync(r.Context(), recs...).FirstErr(); err != nil {
		slog.Error("produce failed; batch not acknowledged", "records", len(recs), "err", err)
		http.Error(w, "kafka: "+err.Error(), http.StatusBadGateway)
		return
	}
	s.counts.Lock()
	s.counts.batches++
	s.counts.records += int64(len(recs))
	s.counts.Unlock()
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"accepted":%d}`, len(recs))
}

func (s *server) health(w http.ResponseWriter, _ *http.Request) {
	s.counts.Lock()
	defer s.counts.Unlock()
	fmt.Fprintf(w, `{"ok":true,"batches":%d,"records":%d}`, s.counts.batches, s.counts.records)
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	cfg, err := loadConfig()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(1)
	}
	opts, err := cfg.kafkaOpts()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(1)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		slog.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer cl.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	if err := cl.Ping(pctx); err != nil {
		slog.Warn("kafka not reachable yet", "err", err)
	}
	cancel()

	s := &server{cfg: cfg, cl: cl, adm: kadm.NewClient(cl)}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/records", s.records)
	mux.HandleFunc("/healthz", s.health)
	mux.HandleFunc("/", s.health)
	srv := &http.Server{Addr: ":" + cfg.port, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, c := context.WithTimeout(context.Background(), 30*time.Second)
		defer c()
		_ = srv.Shutdown(sctx)
	}()
	slog.Info("bridge started", "port", cfg.port, "topicPrefix", cfg.prefix)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("http", "err", err)
		os.Exit(1)
	}
}
