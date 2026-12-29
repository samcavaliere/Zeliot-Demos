package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// status watches the Condense apps from the outside: consumer group progress,
// the dead letter topic and the bridge's /healthz. The apps need no changes.

const (
	statusEvery  = 10 * time.Second
	rateWindow   = 60 * time.Second
	stalledAfter = 60 * time.Second
	maxRecent    = 8
)

type appStatus struct {
	Name   string `json:"name"`
	State  string `json:"state"` // ok, warn, down or unknown
	Detail string `json:"detail"`
}

type topicStatus struct {
	Name  string `json:"name"`
	Total int64  `json:"total"`
	Done  int64  `json:"done"`
	Lag   int64  `json:"lag"`
}

type errorEntry struct {
	At     time.Time `json:"at"`
	Table  string    `json:"table"`
	Reason string    `json:"reason"`
}

type errorStatus struct {
	Count  int64        `json:"count"`
	Recent []errorEntry `json:"recent"`
}

type snapshot struct {
	RunAt    time.Time     `json:"runAt"`
	At       time.Time     `json:"at"`
	Apps     []appStatus   `json:"apps"`
	Topics   []topicStatus `json:"topics"`
	PerSec   float64       `json:"perSec"`
	EtaSec   *int64        `json:"etaSec"` // null when unknown
	Replicas int           `json:"replicas"`
	Restarts int           `json:"restarts"`
	Errors   errorStatus   `json:"errors"`
}

type sample struct {
	at  time.Time
	pos int64
}

type status struct {
	cl             *kgo.Client
	adm            *kadm.Client
	prefix, dlq    string
	bridgeURL      string
	mu             sync.Mutex
	group          string
	start          time.Time // errors before this are not counted; zero = all
	snap           snapshot
	recent         []errorEntry
	samples        []sample
	lastMove       time.Time
	members        map[string]bool
	peak, restarts int
}

// newStatus opens its own client from the connection options (brokers, SASL,
// TLS). Do not pass consumer group options. bridgeURL may be empty.
func newStatus(conn []kgo.Opt, group, prefix, dlq, bridgeURL string) (*status, error) {
	opts := append(append([]kgo.Opt{}, conn...),
		kgo.ConsumeTopics(dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd().Relative(-maxRecent)),
		kgo.FetchMaxBytes(4<<20), kgo.MaxConcurrentFetches(1))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &status{cl: cl, adm: kadm.NewClient(cl), group: group, prefix: prefix, dlq: dlq,
		bridgeURL: strings.TrimRight(bridgeURL, "/"), snap: emptySnapshot()}, nil
}

// setRun switches to a new run: its consumer group, and the time from which
// errors and restarts count. Repeating the current run changes nothing.
func (s *status) setRun(group string, startedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if group == s.group && startedAt.Equal(s.start) {
		return
	}
	s.group, s.start = group, startedAt
	s.samples, s.lastMove = nil, time.Time{}
	s.members, s.peak, s.restarts = nil, 0, 0
	s.snap = emptySnapshot()
}

func emptySnapshot() snapshot {
	return snapshot{Apps: []appStatus{}, Topics: []topicStatus{}, Errors: errorStatus{Recent: []errorEntry{}}}
}

func (s *status) run(ctx context.Context) {
	defer s.cl.Close()
	go s.readDLQ(ctx)
	t := time.NewTicker(statusEvery)
	defer t.Stop()
	for {
		s.poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *status) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	out := s.snap
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(out)
}

func (s *status) poll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	s.mu.Lock()
	group, start := s.group, s.start
	s.mu.Unlock()

	n := snapshot{Apps: []appStatus{}, Topics: []topicStatus{}}
	n.Apps = append(n.Apps, s.bridge(ctx))

	var names []string
	for _, t := range []string{"flight", "booking", "booking_leg", "passenger"} {
		names = append(names, s.prefix+t)
	}
	begins, err1 := s.adm.ListStartOffsets(ctx, names...)
	ends, err2 := s.adm.ListEndOffsets(ctx, names...)
	if err := errors.Join(err1, err2); err != nil {
		slog.Warn("status: cannot read topic offsets", "err", err)
		n.Apps = append(n.Apps, appStatus{"Condense Kafka", "down", "The dashboard cannot read the topics"},
			appStatus{"Postgres to Mongo Transformer", "unknown", "Needs Kafka to check"})
		s.publish(n, nil, group, start)
		return
	}
	n.Apps = append(n.Apps, appStatus{"Condense Kafka", "ok", "Reachable"})

	commits, err := s.adm.FetchOffsets(ctx, group)
	if err == nil {
		err = commits.Error()
	}
	var described kadm.DescribedGroup
	if err == nil {
		var gs kadm.DescribedGroups
		if gs, err = s.adm.DescribeGroups(ctx, group); err == nil {
			described = gs[group]
			err = described.Err
			if errors.Is(err, kerr.GroupIDNotFound) {
				err = nil // nobody has used the group yet
			}
		}
	}

	var pos, lag int64
	for _, name := range names {
		t := topicStatus{Name: strings.TrimPrefix(name, s.prefix)}
		ends.Each(func(o kadm.ListedOffset) {
			if o.Topic != name || o.Err != nil {
				return
			}
			first := int64(0)
			if b, ok := begins.Lookup(name, o.Partition); ok && b.Err == nil {
				first = b.Offset
			}
			at := first
			if c, ok := commits.Lookup(name, o.Partition); ok && c.At > first {
				at = min(c.At, o.Offset)
			}
			t.Total += o.Offset - first
			t.Lag += o.Offset - at
			pos += at
		})
		t.Done = t.Total - t.Lag
		lag += t.Lag
		n.Topics = append(n.Topics, t)
	}
	if err != nil {
		slog.Warn("status: cannot read the consumer group", "err", err)
		for i := range n.Topics {
			n.Topics[i].Done, n.Topics[i].Lag = 0, 0
		}
		detail := "Could not read its progress"
		if errors.Is(err, kerr.GroupAuthorizationFailed) {
			detail = "The Kafka login may not read consumer groups"
		}
		n.Apps = append(n.Apps, appStatus{"Postgres to Mongo Transformer", "unknown", detail})
		n.Errors.Count = s.countErrors(ctx, start)
		s.publish(n, nil, group, start)
		return
	}
	n.Errors.Count = s.countErrors(ctx, start)
	s.publish(n, &progress{described, pos, lag}, group, start)
}

type progress struct {
	group    kadm.DescribedGroup
	pos, lag int64
}

// publish adds everything that depends on earlier polls and stores the result.
func (s *status) publish(n snapshot, p *progress, group string, start time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if group != s.group || !start.Equal(s.start) {
		return // a new run began during this poll
	}
	n.At, n.RunAt = time.Now().UTC(), start.UTC()
	if p != nil {
		s.trackReplicas(p.group.Members)
		if k := len(s.samples); k == 0 || p.pos != s.samples[k-1].pos {
			s.lastMove = n.At
		}
		if k := len(s.samples); k > 0 && p.pos < s.samples[k-1].pos {
			s.samples = nil // offsets were reset
		}
		s.samples = append(s.samples, sample{n.At, p.pos})
		for len(s.samples) > 2 && n.At.Sub(s.samples[0].at) > rateWindow {
			s.samples = s.samples[1:]
		}
		if sec := n.At.Sub(s.samples[0].at).Seconds(); sec > 0 {
			n.PerSec = float64(p.pos-s.samples[0].pos) / sec
		}
		if n.PerSec > 0 {
			eta := int64(float64(p.lag) / n.PerSec)
			n.EtaSec = &eta
		}
		n.Replicas, n.Restarts = len(p.group.Members), s.restarts

		a := appStatus{Name: "Postgres to Mongo Transformer"}
		quiet := n.At.Sub(s.lastMove)
		switch {
		case n.Replicas == 0 && n.At.Sub(start) < stalledAfter:
			a.State, a.Detail = "ok", "Starting the run"
		case n.Replicas == 0:
			a.State, a.Detail = "down", "No replica is connected to Kafka"
		case p.lag == 0:
			a.State, a.Detail = "ok", "Caught up"
		case quiet > stalledAfter:
			a.State, a.Detail = "warn", fmt.Sprintf("No progress for %d s", int(quiet.Seconds()))
		case n.PerSec == 0:
			a.State, a.Detail = "ok", "Connected, waiting for the first progress"
		default:
			a.State, a.Detail = "ok", fmt.Sprintf("%.0f Kafka records read/s", n.PerSec)
		}
		if a.State == "ok" && s.restarts > 0 {
			a.State, a.Detail = "warn", fmt.Sprintf("%s, %d restart(s) seen", a.Detail, s.restarts)
		}
		n.Apps = append(n.Apps, a)
	}
	n.Errors.Recent = []errorEntry{}
	for _, e := range s.recent {
		if !e.At.Before(start) {
			n.Errors.Recent = append(n.Errors.Recent, e)
		}
	}
	s.snap = n
}

// trackReplicas counts a restart when a new member appears without the group
// growing past the largest size seen. A deliberate scale-up is not a restart.
func (s *status) trackReplicas(ms []kadm.DescribedGroupMember) {
	if s.members == nil {
		if len(ms) == 0 {
			return
		}
		s.members = map[string]bool{}
	}
	fresh := 0
	for _, m := range ms {
		if !s.members[m.MemberID] {
			s.members[m.MemberID] = true
			fresh++
		}
	}
	grown := max(0, len(ms)-s.peak)
	s.peak += grown
	s.restarts += max(0, fresh-grown)
}

func (s *status) countErrors(ctx context.Context, start time.Time) int64 {
	from, err := s.adm.ListStartOffsets(ctx, s.dlq)
	if !start.IsZero() {
		from, err = s.adm.ListOffsetsAfterMilli(ctx, start.UnixMilli(), s.dlq)
	}
	if err != nil {
		return 0
	}
	ends, err := s.adm.ListEndOffsets(ctx, s.dlq)
	if err != nil {
		return 0
	}
	var n int64
	ends.Each(func(e kadm.ListedOffset) {
		if f, ok := from.Lookup(e.Topic, e.Partition); ok && f.Err == nil && e.Err == nil && f.Offset >= 0 {
			n += max(0, e.Offset-f.Offset)
		}
	})
	return n
}

func (s *status) readDLQ(ctx context.Context) {
	for {
		f := s.cl.PollFetches(ctx)
		if ctx.Err() != nil || f.IsClientClosed() {
			return
		}
		var got []errorEntry
		f.EachRecord(func(r *kgo.Record) {
			var b struct{ SourceTopic, Error string }
			if json.Unmarshal(r.Value, &b) != nil {
				b.Error = "unreadable DLQ entry"
			}
			got = append(got, errorEntry{r.Timestamp.UTC(), scrub(strings.TrimPrefix(b.SourceTopic, s.prefix)), scrub(b.Error)})
		})
		if len(got) == 0 {
			select { // a missing topic returns errors at once
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		s.mu.Lock()
		s.recent = append(s.recent, got...)
		sort.SliceStable(s.recent, func(i, j int) bool { return s.recent[i].At.After(s.recent[j].At) })
		s.recent = s.recent[:min(len(s.recent), maxRecent)]
		s.mu.Unlock()
	}
}

func (s *status) bridge(ctx context.Context) appStatus {
	a := appStatus{"Postgres CDC Bridge", "down", "Not answering"}
	if s.bridgeURL == "" {
		a.State, a.Detail = "unknown", "BRIDGE_URL is not set"
		return a
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.bridgeURL+"/healthz", nil)
	if err != nil {
		return a
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return a
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		a.Detail = fmt.Sprintf("Answered with HTTP %d", res.StatusCode)
		return a
	}
	a.State, a.Detail = "ok", "Running"
	var h struct{ Records *int64 }
	if json.NewDecoder(http.MaxBytesReader(nil, res.Body, 1<<16)).Decode(&h) == nil && h.Records != nil {
		a.Detail = fmt.Sprintf("Running, %d records since it started", *h.Records)
	}
	return a
}

// The page is public, so nothing that locates or unlocks a system may pass.
var secrets = []*regexp.Regexp{
	regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://\S+`),
	regexp.MustCompile(`(?i)\b(password|passwd|pwd|token|secret|user(name)?|api[_-]?key)\b["']?\s*[:=]\s*("[^"]*"|\S+)`),
	regexp.MustCompile(`\S+@\S+`),
	regexp.MustCompile(`\b\d{1,3}(\.\d{1,3}){3}(:\d+)?\b`),
	regexp.MustCompile(`\[[0-9a-fA-F:]*:[0-9a-fA-F:]*\](:\d+)?`),
	regexp.MustCompile(`(?i)\b[a-z0-9-]+(\.[a-z0-9-]+)+:\d{2,5}\b`),
	regexp.MustCompile(`(?i)\b([a-z0-9-]+\.)+(net|com|io|cloud|internal|local|dev|app|org)\b`),
}

func scrub(t string) string {
	for _, r := range secrets {
		t = r.ReplaceAllString(t, "[hidden]")
	}
	if r := []rune(t); len(r) > 200 {
		t = string(r[:200]) + "…"
	}
	return t
}
