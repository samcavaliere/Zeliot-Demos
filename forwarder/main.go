// forwarder runs next to Debezium on the source VM. It reads the CDC topics from the
// local Kafka and POSTs them in ordered batches to pgair-bridge in Condense over HTTPS.
// Local offsets are committed only after the bridge confirms Kafka accepted the batch.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type record struct {
	Topic string `json:"topic"`
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	url := strings.TrimRight(env("BRIDGE_URL", ""), "/") + "/v1/records"
	token := os.Getenv("BRIDGE_TOKEN")
	if !strings.HasPrefix(url, "http") || token == "" {
		slog.Error("BRIDGE_URL and BRIDGE_TOKEN must be set")
		os.Exit(1)
	}
	maxBytes, _ := strconv.Atoi(env("BATCH_BYTES", "800000"))
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(env("SRC_BROKERS", "localhost:9092"), ",")...),
		kgo.ConsumerGroup(env("GROUP_ID", "pgair-forwarder")),
		kgo.ConsumeRegex(), kgo.ConsumeTopics(env("TOPICS", `^pgair\.postgres_air\..*`)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.MetadataMaxAge(15*time.Second),
	)
	if err != nil {
		slog.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer cl.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hc := &http.Client{Timeout: 90 * time.Second}
	src := &source{dashboards: urls(env("DASHBOARD_URL", "")), connect: trimURL(env("CONNECT_URL", "http://pgair-vt-connect:8083")) + "/connectors/pgair",
		dsn:     env("POSTGRES_DSN", "postgres://postgres:postgres@postgres:5432/postgres_air"),
		brokers: env("SRC_BROKERS", "localhost:9092"), hc: hc,
		send: func(ctx context.Context, c []record) bool { return post(ctx, hc, url, token, c) }}
	src.handler = src.handle
	if len(src.dashboards) > 0 {
		admin, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(src.brokers, ",")...))
		if err != nil {
			slog.Error("kafka client", "err", err)
			os.Exit(1)
		}
		defer admin.Close()
		src.kafka = admin
		go src.run(ctx)
	}
	var sent int64
	last := time.Now()
	slog.Info("forwarder started", "bridge", url)
	for ctx.Err() == nil {
		fs := cl.PollRecords(ctx, 5000)
		fs.EachError(func(t string, p int32, err error) { slog.Warn("fetch", "topic", t, "partition", p, "err", err) })
		recs := fs.Records()
		// Records of one partition stay in order in recs, and chunks go out one after another.
		for start := 0; start < len(recs) && ctx.Err() == nil; {
			var chunk []record
			size := 0
			end := start
			for ; end < len(recs) && (len(chunk) == 0 || size < maxBytes); end++ {
				r := recs[end]
				if src.stale(r.Timestamp, r.Value) {
					continue // a newer migration reads these rows again
				}
				chunk = append(chunk, record{Topic: r.Topic, Key: r.Key, Value: r.Value})
				size += len(r.Key) + len(r.Value)
			}
			if len(chunk) > 0 && !post(ctx, hc, url, token, chunk) {
				break
			}
			if err := cl.CommitRecords(ctx, recs[start:end]...); err != nil {
				slog.Warn("commit failed; batch may be resent (safe, the transform is idempotent)", "err", err)
			}
			sent += int64(len(chunk))
			for _, r := range chunk {
				src.saw(r.Topic)
			}
			start = end
		}
		cl.AllowRebalance()
		if time.Since(last) > 10*time.Second {
			slog.Info("progress", "forwarded", sent)
			last = time.Now()
		}
	}
	slog.Info("forwarder stopped", "forwarded", sent)
}

// post retries until the bridge accepts the batch or the process is stopped.
func post(ctx context.Context, hc *http.Client, url, token string, chunk []record) bool {
	body, _ := json.Marshal(map[string]any{"records": chunk})
	wait := time.Second
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := hc.Do(req)
		if err == nil {
			msg, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return true
			}
			err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusBadRequest {
				slog.Error("bridge rejected batch; fix the setting and restart", "err", err)
			}
		}
		slog.Warn("send failed, retrying", "records", len(chunk), "in", wait.String(), "err", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
		if wait < 30*time.Second {
			wait *= 2
		}
	}
}
