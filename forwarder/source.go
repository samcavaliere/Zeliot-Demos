package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// source answers the dashboard's Migrate button. The dashboard cannot reach this
// VM, so this side polls it. For each new request it counts the rows in Postgres
// and sends the counts through the bridge. Once the dashboard has wiped MongoDB
// and says the run has started, it signals Debezium to read those rows again.
type source struct {
	dashboard, dsn, connect string // connect = base URL of the connector in Kafka Connect
	brokers                 string
	kafka                   *kgo.Client
	hc                      *http.Client
	send                    func(context.Context, []record) bool
	cutoff                  atomic.Int64 // change events written before this (ms) are dropped, not sent

	planned string  // last request answered
	started string  // last request whose reading has begun
	slices  []slice // what is left to read; the first one is being read

	mu       sync.Mutex
	seen     map[string]int64 // change events per table since the last signal
	signalAt time.Time        // last signal, or last event after it
}

// slice is a part of the tables small enough for Debezium to read in seconds.
// Debezium cannot be interrupted safely while it reads, so a long migration is
// asked for piece by piece, and a new request only has to wait for one piece.
type slice struct {
	Where map[string]string // table -> condition
	Rows  map[string]int64  // rows expected per table
}

const (
	bookingsPerSlice = 5000
	flightsPerSlice  = 50000
	resendAfter      = 20 * time.Second
)

// saw counts the events passing through the forwarder.
func (s *source) saw(topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen != nil {
		s.seen[topic[strings.LastIndexByte(topic, '.')+1:]]++
		s.signalAt = time.Now()
	}
}

const (
	signalTopic  = "pgair.signals"
	controlTopic = "pgair.control"
	schema       = "postgres_air."
)

type request struct {
	ID    string `json:"request"`
	State string `json:"state"`
	Size  int64  `json:"size"`
}

type plan struct {
	Request    string           `json:"request"`
	Error      string           `json:"error,omitempty"`
	LSN        int64            `json:"lsn"`
	MaxBooking int64            `json:"maxBooking"`
	Flights    []int64          `json:"flights,omitempty"`
	Rows       map[string]int64 `json:"rows"`
}

func (s *source) run(ctx context.Context) {
	for ready := false; ctx.Err() == nil; {
		var err error
		if !ready {
			if err = s.setup(ctx); err == nil {
				ready = true
				slog.Info("ready for migrations", "dashboard", s.dashboard)
			}
		} else {
			err = s.poll(ctx)
		}
		wait := time.Second
		if err != nil && ctx.Err() == nil {
			slog.Warn("migration source", "err", err)
			wait = 5 * time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// setup lets Debezium take signals from Kafka. It also turns off Debezium's own
// first snapshot, so a restart never re-reads whole tables.
func (s *source) setup(ctx context.Context) error {
	res, err := kadm.NewClient(s.kafka).CreateTopic(ctx, 1, 1, nil, signalTopic)
	if err == nil {
		err = res.Err
	}
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("signal topic: %w", err)
	}
	cfg := map[string]string{}
	if err := s.rest(ctx, http.MethodGet, "/config", nil, &cfg); err != nil {
		return err
	}
	changed := false
	for k, v := range map[string]string{
		"signal.enabled.channels": "source,kafka", "signal.kafka.topic": signalTopic,
		"signal.kafka.bootstrap.servers": s.brokers, "signal.poll.interval.ms": "1000", "snapshot.mode": "no_data",
	} {
		if cfg[k] != v {
			cfg[k], changed = v, true
		}
	}
	if !changed {
		return nil
	}
	slog.Info("changing the Debezium settings")
	return s.rest(ctx, http.MethodPut, "/config", cfg, nil)
}

func (s *source) poll(ctx context.Context) error {
	var q request
	if err := s.get(ctx, s.dashboard+"/api/request", &q); err != nil {
		return fmt.Errorf("asking the dashboard: %w", err)
	}
	switch {
	case q.ID == "":
	case q.State == "preparing" && q.ID != s.planned:
		p, err := s.plan(ctx, q)
		if err != nil {
			slog.Error("cannot start this migration", "err", err)
			p = &plan{Request: q.ID, Error: "The Postgres side reported a problem. The forwarder log on pgair-vm has the reason."}
		}
		body, _ := json.Marshal(p)
		if s.send(ctx, []record{{Topic: controlTopic, Key: []byte(q.ID), Value: body}}) {
			s.planned = q.ID
		}
	case q.State == "running" && q.ID != s.started:
		if q.ID != s.planned { // this process was restarted in between
			if _, err := s.plan(ctx, q); err != nil {
				return err
			}
			s.planned = q.ID
		}
		s.started = q.ID
		slog.Info("reading from Postgres", "bookings", q.Size, "slices", len(s.slices))
		return s.signal(ctx)
	case q.State == "running" && q.ID == s.started && len(s.slices) > 0:
		s.mu.Lock()
		done, quiet := true, time.Since(s.signalAt)
		for t, n := range s.slices[0].Rows {
			done = done && s.seen[t] >= n
		}
		s.mu.Unlock()
		if done {
			if s.slices = s.slices[1:]; len(s.slices) == 0 {
				slog.Info("everything has been read")
				return nil
			}
			return s.signal(ctx)
		}
		if quiet > resendAfter { // Debezium ignores signals while it starts up
			slog.Warn("no events from Debezium, signalling again")
			return s.signal(ctx)
		}
	}
	return nil
}

func (s *source) plan(ctx context.Context, q request) (*plan, error) {
	ctx, cancel := context.WithTimeout(ctx, 80*time.Second)
	defer cancel()
	if err := s.healthy(ctx); err != nil {
		return nil, err
	}
	db, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	defer db.Close(context.Background())
	p := &plan{Request: q.ID, Rows: map[string]int64{}}
	where, flights := " WHERE true", " WHERE true"
	if q.Size > 0 {
		if err := db.QueryRow(ctx, `SELECT coalesce(max(booking_id),0) FROM
			(SELECT booking_id FROM `+schema+`booking ORDER BY booking_id LIMIT $1) x`, q.Size).Scan(&p.MaxBooking); err != nil {
			return nil, err
		}
		where = fmt.Sprintf(" WHERE booking_id <= %d", p.MaxBooking)
		flights = " WHERE flight_id IN (SELECT flight_id FROM " + schema + "booking_leg" + where + ")"
		rows, err := db.Query(ctx, "SELECT flight_id::bigint FROM "+schema+"flight"+flights)
		if err != nil {
			return nil, err
		}
		if p.Flights, err = pgx.CollectRows(rows, pgx.RowTo[int64]); err != nil {
			return nil, err
		}
	}
	// Flights first, so that legs find theirs already in MongoDB.
	var slices []slice
	for _, c := range []struct {
		root, id, where string
		size            int64
		tables          []string
	}{{"flight", "flight_id", flights, flightsPerSlice, []string{"flight"}},
		{"booking", "booking_id", where, bookingsPerSlice, []string{"booking", "booking_leg", "passenger"}}} {
		rows, err := db.Query(ctx, fmt.Sprintf(`SELECT max(id)::bigint FROM (SELECT %s id, (row_number() OVER (ORDER BY %[1]s) - 1) / %d part
			FROM %s%s) x GROUP BY part ORDER BY 1`, c.id, c.size, schema+c.root, c.where))
		if err != nil {
			return nil, err
		}
		ends, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return nil, err
		}
		for i, end := range ends {
			sl := slice{map[string]string{}, map[string]int64{}}
			cond := fmt.Sprintf("%s AND %s <= %d", c.where, c.id, end)
			if i > 0 {
				cond += fmt.Sprintf(" AND %s > %d", c.id, ends[i-1])
			}
			for _, t := range c.tables {
				var n int64
				if err := db.QueryRow(ctx, "SELECT count(*) FROM "+schema+t+cond).Scan(&n); err != nil {
					return nil, err
				}
				sl.Where[t], sl.Rows[t] = cond, n
				p.Rows[t] += n
			}
			slices = append(slices, sl)
		}
	}
	// Moves the log on, so that every event of this run has a higher position
	// than any event of an earlier one, even if nothing changed in between.
	if err := db.QueryRow(ctx, "SELECT pg_logical_emit_message(false,'pgair','migrate') - '0/0'::pg_lsn").Scan(&p.LSN); err != nil {
		return nil, err
	}
	s.slices = slices
	s.cutoff.Store(time.Now().UnixMilli())
	slog.Info("counted the source", "rows", p.Rows)
	return p, nil
}

// signal asks Debezium for a blocking snapshot of the first slice.
func (s *source) signal(ctx context.Context) error {
	type cond struct {
		Table  string `json:"data-collection"`
		Filter string `json:"filter"`
	}
	var names []string
	var conds []cond
	for t, where := range s.slices[0].Where {
		names = append(names, schema+t)
		conds = append(conds, cond{schema + t, "SELECT * FROM " + schema + t + where})
	}
	body, _ := json.Marshal(map[string]any{"id": s.started, "type": "execute-snapshot", "data": map[string]any{
		"type": "blocking", "data-collections": names, "additional-conditions": conds}})
	s.mu.Lock()
	s.seen, s.signalAt = map[string]int64{}, time.Now()
	s.mu.Unlock()
	// Debezium only accepts signals whose key is its topic prefix.
	return s.kafka.ProduceSync(ctx, &kgo.Record{Topic: signalTopic, Key: []byte("pgair"), Value: body}).FirstErr()
}

// healthy makes sure the connector runs. If it does not, it is reset: stopped,
// its stored position dropped, and resumed. Debezium refuses to start again
// otherwise if it was interrupted while reading, for example by a reboot. No
// change is lost, because the replication slot in Postgres keeps the position.
func (s *source) healthy(ctx context.Context) error {
	running := func() bool {
		var st struct {
			Connector struct{ State string }
			Tasks     []struct{ State string }
		}
		if err := s.rest(ctx, http.MethodGet, "/status", nil, &st); err != nil || len(st.Tasks) == 0 {
			return false
		}
		for _, t := range st.Tasks {
			if t.State != "RUNNING" {
				return false
			}
		}
		return st.Connector.State == "RUNNING"
	}
	wait := func(tries int, f func() bool) bool {
		for ; tries > 0 && ctx.Err() == nil; tries-- {
			if f() {
				return true
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
		return false
	}
	if wait(5, running) {
		return nil
	}
	slog.Info("resetting the Debezium connector")
	do := func(method, path string) func() bool {
		return func() bool { return s.rest(ctx, method, path, nil, nil) == nil }
	}
	ok := wait(10, do(http.MethodPut, "/stop")) && wait(30, do(http.MethodDelete, "/offsets"))
	// Resume even if a step failed, so that the connector is never left stopped.
	resumed := wait(10, do(http.MethodPut, "/resume"))
	if !ok || !resumed || !wait(30, running) {
		return errors.New("the Debezium connector is not running")
	}
	return nil
}

func (s *source) get(ctx context.Context, url string, out any) error {
	return s.call(ctx, http.MethodGet, url, nil, out)
}

func (s *source) rest(ctx context.Context, method, path string, in, out any) error {
	if err := s.call(ctx, method, s.connect+path, in, out); err != nil {
		return fmt.Errorf("kafka connect: %w", err)
	}
	return nil
}

func (s *source) call(ctx context.Context, method, url string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

func trimURL(u string) string { return strings.TrimRight(u, "/") }
