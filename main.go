// Turns Debezium change events from postgres_air into MongoDB documents:
// booking + booking_leg + passenger become one `bookings` document, and
// flight becomes `flights`.
package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// tables are the source tables, in the order the dashboard shows them.
var tables = []string{"booking", "booking_leg", "passenger", "flight"}

type config struct {
	brokers                         []string
	user, pass, mechanism           string
	tls                             bool
	group, prefix, dlq, uri, dbName string
	password, port, bridgeURL       string
	target                          string // what the page calls the target database
	full                            bool   // offers the full migration
}

func loadConfig() (config, error) {
	env := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	c := config{
		user: env("KAFKA_USERNAME", ""), pass: os.Getenv("KAFKA_PASSWORD"),
		mechanism: strings.ToUpper(env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")), tls: env("KAFKA_SSL", "false") == "true",
		group: env("KAFKA_GROUP_ID", "pgair-transform"), prefix: env("TOPIC_PREFIX", "pgair.postgres_air."),
		dlq: env("DLQ_TOPIC", "pgair.dlq"), uri: env("MONGO_URI", ""), dbName: env("MONGO_DB", "pgair"),
		password: os.Getenv("DASHBOARD_PASSWORD"), port: env("PORT", "8080"), bridgeURL: env("BRIDGE_URL", ""),
		target: env("TARGET_NAME", "MongoDB Atlas"),
		full:   env("FULL_MIGRATION", "off") == "on",
	}
	if b := env("KAFKA_BROKERS", ""); b != "" {
		c.brokers = strings.Split(b, ",")
	}
	if len(c.brokers) == 0 || c.uri == "" {
		return c, fmt.Errorf("KAFKA_BROKERS and MONGO_URI must be set")
	}
	return c, nil
}

// clientOpts is the connection part, without any consumer.
func (c config) clientOpts() ([]kgo.Opt, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(c.brokers...)}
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

func (c config) topics() []string {
	var out []string
	for _, t := range tables {
		out = append(out, c.prefix+t)
	}
	return out
}

// consume runs the transform in one consumer group until ctx ends or an error stops it.
func consume(ctx context.Context, c config, group string, db *mongo.Database, setup func(*processor)) error {
	opts, err := c.clientOpts()
	if err != nil {
		return err
	}
	kc, err := kgo.NewClient(append(opts,
		kgo.ConsumerGroup(group), kgo.ConsumeTopics(c.topics()...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(30*time.Second))...)
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	defer kc.CloseAllowingRebalance()
	start, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := kc.Ping(start); err != nil {
		return fmt.Errorf("cannot reach Kafka: %w", err)
	}
	p := newProcessor(db, func(ctx context.Context, r *kgo.Record, cause error) error {
		return kc.ProduceSync(ctx, dlqRecord(c.dlq, r, cause)).FirstErr()
	})
	setup(p)
	if err := p.ensureIndexes(start); err != nil {
		return fmt.Errorf("cannot reach MongoDB or create indexes: %w", err)
	}
	slog.Info("transform started", "group", group, "topics", c.prefix+"*", "db", c.dbName)

	last := time.Now()
	for {
		fetches := kc.PollRecords(ctx, 2000)
		if ctx.Err() != nil {
			return nil // offsets of this batch are not committed; it is read again
		}
		fetches.EachError(func(t string, part int32, err error) {
			slog.Warn("fetch error", "topic", t, "partition", part, "err", err)
		})
		if recs := fetches.Records(); len(recs) > 0 {
			if err := p.process(ctx, recs); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			if err := kc.CommitRecords(ctx, recs...); err != nil {
				slog.Warn("offset commit failed; events may be replayed, which is safe", "err", err)
			}
		}
		kc.AllowRebalance()
		if time.Since(last) > 10*time.Second {
			slog.Info("progress", "written", p.written.Load(), "rejected", p.rejected.Load())
			last = time.Now()
		}
	}
}

func run(ctx context.Context, c config) error {
	opts, err := c.clientOpts()
	if err != nil {
		return err
	}
	mc, err := mongo.Connect(options.Client().ApplyURI(c.uri))
	if err != nil {
		return fmt.Errorf("mongo: %w", err)
	}
	defer mc.Disconnect(context.Background())
	kc, err := kgo.NewClient(opts...) // for admin requests only
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	defer kc.Close()
	g := newMigrator(c, mc.Database(c.dbName), kc)
	stop, err := g.serve(ctx)
	if err != nil {
		return err
	}
	defer stop()
	g.supervise(ctx)
	return nil
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c, err := loadConfig()
	if err == nil {
		err = run(ctx, c)
	}
	if err != nil {
		slog.Error("transform stopped", "err", err)
		os.Exit(1)
	}
}
