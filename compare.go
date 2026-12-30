package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The dashboard's "What changes for the application" section asks the same
// question on both databases. This side runs the SQL. The dashboard is public,
// so it can only name one of these fixed questions and pass whole numbers.
type ask struct {
	ID       string `json:"id"`
	Question int    `json:"question"`
	Arg      int64  `json:"arg"` // a booking, a flight, or nothing
	Max      int64  `json:"max"` // last booking that was migrated; 0 = all
}

type timing struct {
	Ms   float64 `json:"ms"`   // planning and execution, measured by Postgres
	Rows float64 `json:"rows"` // rows read from tables
}

type answer struct {
	Ask     string     `json:"ask"`
	Error   string     `json:"error,omitempty"`
	SQL     string     `json:"sql"`
	Result  [][]string `json:"result"`
	AsIs    *timing    `json:"asIs"`
	Indexes []string   `json:"indexes,omitempty"`
	Indexed *timing    `json:"indexed,omitempty"` // the same query with those indexes in place
}

// question returns the SQL, and the indexes the source lacks for it.
func (a ask) question() (string, []string) {
	sample := func(col, word string) string {
		if a.Max == 0 {
			return ""
		}
		return fmt.Sprintf("\n%s %s <= %d", word, col, a.Max)
	}
	switch a.Question {
	case 1:
		return fmt.Sprintf(`SELECT l.leg_num, f.flight_no, f.departure_airport, f.arrival_airport,
       f.scheduled_departure, b.price, p.passengers
FROM booking b
JOIN booking_leg l ON l.booking_id = b.booking_id
JOIN flight f ON f.flight_id = l.flight_id
CROSS JOIN (SELECT count(*) AS passengers FROM passenger WHERE booking_id = %d) p
WHERE b.booking_id = %[1]d
ORDER BY l.leg_num`, a.Arg), []string{"booking_leg (booking_id)", "passenger (booking_id)"}
	case 2:
		return fmt.Sprintf(`SELECT count(DISTINCT p.booking_id) AS bookings, count(*) AS passengers
FROM passenger p
WHERE p.booking_id IN (SELECT booking_id FROM booking_leg WHERE flight_id = %d)`, a.Arg) + sample("p.booking_id", "  AND"),
			[]string{"booking_leg (flight_id)", "passenger (booking_id)"}
	case 3:
		return `SELECT f.departure_airport, count(*) AS legs
FROM booking_leg l
JOIN flight f ON f.flight_id = l.flight_id` + sample("l.booking_id", "WHERE") + `
GROUP BY f.departure_airport
ORDER BY legs DESC, f.departure_airport
LIMIT 5`, nil
	}
	return "", nil
}

// compare answers a question once. It stays silent only if there is nothing to answer.
func (s *source) compare(ctx context.Context, from string, q *ask, busy bool) {
	if q == nil || q.ID == "" || q.ID == s.asked[from] {
		return
	}
	if s.asked == nil {
		s.asked = map[string]string{}
	}
	s.asked[from] = q.ID
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out := &answer{Ask: q.ID, Error: "Postgres is being read for a migration. Ask again when that is finished."}
	if !busy {
		var err error
		if out, err = s.query(ctx, *q); err != nil {
			slog.Warn("cannot answer a question", "err", err)
			out = &answer{Ask: q.ID, Error: "Postgres could not answer. The log of the Postgres CDC app has the reason."}
		}
	}
	body, _ := json.Marshal(out)
	s.send(ctx, &kgo.Record{Topic: controlTopic, Key: []byte(q.ID), Value: body})
}

// query leaves no trace: the indexes are created in a transaction that is rolled back.
func (s *source) query(ctx context.Context, q ask) (*answer, error) {
	sql, indexes := q.question()
	if sql == "" {
		return nil, errors.New("unknown question")
	}
	db, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	defer db.Close(context.Background())
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "SET LOCAL search_path = "+strings.TrimSuffix(schema, ".")+
		"; SET LOCAL statement_timeout = '15s'; SET LOCAL lock_timeout = '2s'"); err != nil {
		return nil, err
	}
	out := &answer{Ask: q.ID, SQL: sql, Result: [][]string{}}
	rows, err := tx.Query(ctx, sql) // also brings the data into memory, so the timing is of a warm run
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		var line []string
		for _, v := range vals {
			line = append(line, text(v))
		}
		out.Result = append(out.Result, line)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if out.AsIs, err = explain(ctx, tx, sql); err != nil {
		return nil, err
	}
	if len(indexes) > 0 {
		// The login may only read. This function, made by setup-postgres.sh, is its one way to add the indexes.
		if _, err := tx.Exec(ctx, "SELECT demo_indexes()"); err != nil {
			slog.Warn("no comparison with indexes", "err", err)
			return out, nil
		}
	}
	if len(indexes) > 0 {
		if out.Indexed, err = explain(ctx, tx, sql); err != nil {
			return nil, err
		}
		out.Indexes = indexes
	}
	return out, nil
}

func text(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04")
	case pgtype.Numeric:
		s, _ := x.Value()
		return fmt.Sprint(s)
	case string:
		return strings.TrimSpace(x)
	}
	return fmt.Sprint(v)
}

type node struct {
	Relation string  `json:"Relation Name"`
	Rows     float64 `json:"Actual Rows"`
	Loops    float64 `json:"Actual Loops"`
	Removed  float64 `json:"Rows Removed by Filter"`
	Plans    []node  `json:"Plans"`
}

func (n node) read() (sum float64) {
	if n.Relation != "" {
		sum = (n.Rows + n.Removed) * n.Loops
	}
	for _, p := range n.Plans {
		sum += p.read()
	}
	return sum
}

func explain(ctx context.Context, tx pgx.Tx, sql string) (*timing, error) {
	var raw []byte
	if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) "+sql).Scan(&raw); err != nil {
		return nil, err
	}
	var plans []struct {
		Plan      node
		Planning  float64 `json:"Planning Time"`
		Execution float64 `json:"Execution Time"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) == 0 {
		return nil, fmt.Errorf("unreadable plan: %v", err)
	}
	return &timing{Ms: plans[0].Planning + plans[0].Execution, Rows: plans[0].Plan.read()}, nil
}
