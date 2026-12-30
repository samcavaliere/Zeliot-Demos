package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

// source answers the dashboard's Migrate button. It asks the dashboards every
// second whether there is a request. For a new one it counts the rows in Postgres
// and sends the counts through Kafka. Once the dashboard has wiped MongoDB and
// says the run has started, it signals Debezium to read those rows again.
//
// There can be several dashboards, each writing to its own database. They read
// the same topics, so only one of them can migrate at a time; a request from
// another one is refused before anything is wiped.
type source struct {
	dashboards []string
	dsn        string
	hc         *http.Client
	dbz        *debezium
	send       func(context.Context, *kgo.Record) bool
	counts     func(context.Context) (map[string]int64, error) // events per table in Kafka so far

	owner   string    // dashboard whose migration was handled last
	refused string    // last request turned down
	alive   time.Time // when the owner was last seen making progress
	state   string    // the owner's request and state at that time

	handler func(context.Context, request) error // handle, or a stand-in in tests

	planned string            // last request answered
	started string            // last request whose reading has begun
	asked   map[string]string // last question answered, per dashboard
	slices  []slice           // what is left to read; the first one is being read

	base     map[string]int64 // counts at the last signal
	seen     int64            // events since then
	signalAt time.Time        // last signal, or last event after it
	resent   int              // signals repeated without any event in between
}

// slice is a part of the tables small enough for Debezium to read in seconds.
// Debezium cannot be interrupted safely while it reads, so a long migration is
// asked for piece by piece, and a new request only has to wait for one piece.
type slice struct {
	Where map[string]string // table -> condition
	Rows  map[string]int64  // rows expected per table
}

const (
	bookingsPerSlice = 20000
	flightsPerSlice  = 200000
	resendAfter      = 20 * time.Second
)

const (
	controlTopic = "pgair.control"
	schema       = "postgres_air."
)

type request struct {
	ID    string `json:"request"`
	State string `json:"state"`
	Size  int64  `json:"size"`
	Ask   *ask   `json:"ask,omitempty"` // a question for the application section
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
	for ctx.Err() == nil {
		err := s.poll(ctx)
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

// ownerStuck is how long the owner may be unreachable or in one unfinished state
// other than running before another dashboard gets its turn.
const ownerStuck = 3 * time.Minute

func (s *source) poll(ctx context.Context) error {
	var errs []error
	asked := map[string]request{}
	for _, d := range s.dashboards {
		var q request
		if err := s.get(ctx, d+"/api/request", &q); err != nil {
			errs = append(errs, fmt.Errorf("asking a dashboard: %w", err))
			continue
		}
		asked[d] = q
		if s.owner == "" && q.State == "running" { // this process was restarted during a run
			s.owner, s.alive = d, time.Now()
		}
	}
	for _, d := range s.dashboards {
		q, ok := asked[d]
		busy := s.ownerBusy(asked)
		switch {
		case !ok || q.ID == "":
		case d == s.owner || !busy:
			if d != s.owner && q.State != "preparing" && q.State != "running" {
				continue
			}
			if d != s.owner {
				s.owner, s.state, s.alive, s.slices = d, "", time.Now(), nil
			}
			if err := s.handler(ctx, q); err != nil {
				errs = append(errs, err)
			}
		case q.State == "preparing" && q.ID != s.refused:
			slog.Info("refused a migration, another database is being migrated")
			if s.answer(ctx, &plan{Request: q.ID, Error: "Another database is being migrated right now. Try again when that is finished."}) {
				s.refused = q.ID
			}
		}
	}
	for _, d := range s.dashboards {
		s.compare(ctx, d, asked[d].Ask, s.ownerBusy(asked))
	}
	return errors.Join(errs...)
}

func (s *source) ownerBusy(asked map[string]request) bool {
	if s.owner == "" {
		return false
	}
	q, ok := asked[s.owner]
	switch {
	case !ok: // unreachable for the moment
	case q.State == "running", q.State == "preparing" && q.ID+q.State != s.state:
		s.state, s.alive = q.ID+q.State, time.Now()
	case q.State == "preparing":
	case q.State == "" && strings.HasSuffix(s.state, "preparing"): // it reports nothing while it wipes
	default:
		return false
	}
	return time.Since(s.alive) < ownerStuck
}

func (s *source) answer(ctx context.Context, p *plan) bool {
	body, _ := json.Marshal(p)
	return s.send(ctx, &kgo.Record{Topic: controlTopic, Key: []byte(p.Request), Value: body})
}

func (s *source) handle(ctx context.Context, q request) error {
	switch {
	case q.ID == "":
	case q.State == "preparing" && q.ID != s.planned:
		p, err := s.plan(ctx, q)
		if err != nil {
			slog.Error("cannot start this migration", "err", err)
			p = &plan{Request: q.ID, Error: "The Postgres side reported a problem. The log of the Postgres CDC app has the reason."}
		}
		if s.answer(ctx, p) {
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
		now, err := s.counts(ctx)
		if err != nil {
			return err
		}
		done, sum := true, int64(0)
		for t, n := range s.slices[0].Rows {
			got := now[t] - s.base[t]
			done, sum = done && got >= n, sum+got
		}
		if sum != s.seen {
			s.seen, s.signalAt, s.resent = sum, time.Now(), 0
		}
		if done {
			if s.slices = s.slices[1:]; len(s.slices) == 0 {
				slog.Info("everything has been read")
				return nil
			}
			return s.signal(ctx)
		}
		if time.Since(s.signalAt) > resendAfter { // it was restarted, or it missed the signal
			if s.resent++; s.resent > 1 {
				s.resent = 0
				s.dbz.restart("it does not react to signals")
				return s.dbz.wait(ctx, 90*time.Second)
			}
			slog.Warn("no events from Debezium, signalling again")
			return s.signal(ctx)
		}
	}
	return nil
}

func (s *source) plan(ctx context.Context, q request) (*plan, error) {
	ctx, cancel := context.WithTimeout(ctx, 80*time.Second)
	defer cancel()
	if err := s.dbz.wait(ctx, 60*time.Second); err != nil {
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
	now, err := s.counts(ctx)
	if err != nil {
		return err
	}
	s.base, s.seen, s.signalAt = now, 0, time.Now()
	return s.dbz.signal(body)
}

func (s *source) get(ctx context.Context, url string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := s.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

func trimURL(u string) string { return strings.TrimRight(u, "/") }

// urls splits a comma-separated list of addresses.
func urls(list string) (out []string) {
	for _, u := range strings.Split(list, ",") {
		if u = trimURL(strings.TrimSpace(u)); u != "" {
			out = append(out, u)
		}
	}
	return out
}
