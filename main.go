// Postgres CDC: one app that reads Postgres and writes every change to Kafka.
// Debezium Server does the reading. This program starts it, watches it, and has
// it read the tables again whenever a migration dashboard asks for that.
package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

var tables = []string{"flight", "booking", "booking_leg", "passenger"}

const topicPrefix = "pgair." + schema

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	for _, k := range []string{"KAFKA_BROKERS", "PG_HOST", "PG_PASSWORD", "DASHBOARD_URL"} {
		if env(k, "") == "" {
			return fmt.Errorf("%s must be set", k)
		}
	}
	dir, err := os.MkdirTemp("", "cdc")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	// Postgres: the certificate is checked against PG_CA unless that is left empty for a local test.
	mode, ca := "disable", filepath.Join(dir, "ca.pem")
	if v := env("PG_CA", ""); v != "" {
		pem, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			return fmt.Errorf("PG_CA is not base64")
		}
		if err := os.WriteFile(ca, pem, 0o600); err != nil {
			return err
		}
		mode = "verify-full"
	} else if env("PG_PLAINTEXT", "") != "yes" {
		return fmt.Errorf("PG_CA must be set")
	}
	dsn := url.URL{Scheme: "postgres", User: url.UserPassword(env("PG_USER", "condense_cdc"), os.Getenv("PG_PASSWORD")),
		Host: net.JoinHostPort(env("PG_HOST", ""), env("PG_PORT", "5432")), Path: "/" + env("PG_DB", "postgres_air")}
	q := url.Values{"sslmode": {mode}, "connect_timeout": {"10"}}
	if mode != "disable" {
		q.Set("sslrootcert", ca)
	}
	dsn.RawQuery = q.Encode()

	// Kafka
	user, pass, mech := env("KAFKA_USERNAME", ""), os.Getenv("KAFKA_PASSWORD"), strings.ToUpper(env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"))
	secure := env("KAFKA_SSL", "false") == "true"
	opts := []kgo.Opt{kgo.SeedBrokers(strings.Split(env("KAFKA_BROKERS", ""), ",")...), kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(30 * time.Second)}
	protocol, jaas := "PLAINTEXT", ""
	if user != "" {
		auth := scram.Auth{User: user, Pass: pass}
		m := auth.AsSha512Mechanism()
		if mech == "SCRAM-SHA-256" {
			m = auth.AsSha256Mechanism()
		}
		opts = append(opts, kgo.SASL(m))
		esc := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
		protocol = "SASL_PLAINTEXT"
		jaas = fmt.Sprintf(`org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";`, esc.Replace(user), esc.Replace(pass))
	}
	if secure {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
		protocol = strings.Replace(protocol, "PLAINTEXT", "SSL", 1)
	}
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer kc.Close()
	adm := kadm.NewClient(kc)
	var topics []string
	for _, t := range tables {
		topics = append(topics, topicPrefix+t)
	}
	counts := func(ctx context.Context) (map[string]int64, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ends, err := adm.ListEndOffsets(ctx, topics...)
		if err != nil {
			return nil, fmt.Errorf("kafka: %w", err)
		}
		out := map[string]int64{}
		ends.Each(func(o kadm.ListedOffset) {
			if o.Err == nil { // a missing topic holds nothing
				out[strings.TrimPrefix(o.Topic, topicPrefix)] += o.Offset
			}
		})
		return out, nil
	}

	home := env("DEBEZIUM_HOME", "/debezium")
	d := &debezium{file: filepath.Join(dir, "signals"),
		args: append(append([]string{"java"}, strings.Fields(env("JAVA_OPTS", "-Xmx384m -XX:+UseSerialGC -XX:MaxMetaspaceSize=128m"))...),
			"-cp", home+"/runner.jar:"+home+"/config:"+home+"/lib/*", "io.debezium.server.Main"),
		env: []string{"KAFKA_PROTOCOL=" + protocol, "KAFKA_JAAS=" + jaas, "PG_SSLMODE=" + mode, "PG_CA_FILE=" + ca,
			"SIGNAL_FILE=" + filepath.Join(dir, "signals")}}
	s := &source{dashboards: urls(env("DASHBOARD_URL", "")), dsn: dsn.String(), hc: &http.Client{}, dbz: d, counts: counts,
		send: func(ctx context.Context, r *kgo.Record) bool {
			err := kc.ProduceSync(ctx, r).FirstErr()
			if err != nil {
				slog.Warn("cannot write to Kafka", "err", err)
			}
			return err == nil
		}}
	s.handler = s.handle

	// Health and counters. The counters follow the Kafka topics, once every few seconds.
	var batches, records atomic.Int64
	srv := &http.Server{Addr: ":" + env("PORT", "8080"), ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"ok": d.up(r.Context()), "batches": batches.Load(), "records": records.Load()})
	})}
	go srv.ListenAndServe()
	defer srv.Close()
	go func() {
		for last := int64(-1); ctx.Err() == nil; {
			if now, err := counts(ctx); err != nil {
				slog.Warn("cannot read the topics", "err", err)
			} else {
				sum := int64(0)
				for _, n := range now {
					sum += n
				}
				if last >= 0 && sum > last {
					batches.Add(1)
					records.Add(sum - last)
					slog.Info("progress", "events", records.Load())
				}
				last = sum
			}
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
			}
		}
	}()
	go s.run(ctx)
	slog.Info("Postgres CDC started", "dashboards", len(s.dashboards))
	d.run(ctx)
	return nil
}
