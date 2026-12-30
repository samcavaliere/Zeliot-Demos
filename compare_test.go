package main

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Needs a throwaway Postgres in TEST_PG_DSN; it creates the schema there.
func TestCompare(t *testing.T) {
	dsn := os.Getenv("TEST_PG_DSN")
	if dsn == "" {
		t.Skip("TEST_PG_DSN is not set")
	}
	ctx := context.Background()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	if _, err := db.Exec(ctx, `DROP SCHEMA IF EXISTS postgres_air CASCADE; CREATE SCHEMA postgres_air; SET search_path=postgres_air;
		CREATE TABLE booking(booking_id bigint PRIMARY KEY, price numeric(7,2));
		CREATE TABLE flight(flight_id int PRIMARY KEY, flight_no text, departure_airport char(3), arrival_airport char(3), scheduled_departure timestamptz);
		CREATE TABLE booking_leg(booking_leg_id int PRIMARY KEY, booking_id int, flight_id int, leg_num int);
		CREATE TABLE passenger(passenger_id int PRIMARY KEY, booking_id int);
		INSERT INTO booking SELECT i, i+0.5 FROM generate_series(1,20000) i;
		INSERT INTO flight SELECT i, i::text, (ARRAY['JFK','LAX','ORD'])[i%3+1], 'SFO', '2024-07-14 13:30+00' FROM generate_series(1,5000) i;
		INSERT INTO booking_leg SELECT i, (i+1)/2, i%5000+1, 2-i%2 FROM generate_series(1,40000) i;
		INSERT INTO passenger SELECT i, (i+2)/3 FROM generate_series(1,60000) i; ANALYZE;
		CREATE FUNCTION demo_indexes() RETURNS void LANGUAGE sql AS 'CREATE INDEX ON postgres_air.booking_leg (booking_id); CREATE INDEX ON postgres_air.passenger (booking_id); CREATE INDEX ON postgres_air.booking_leg (flight_id)'`); err != nil {
		t.Fatal(err)
	}
	var got []answer
	s := &source{dsn: dsn, send: func(_ context.Context, r *kgo.Record) bool {
		var a answer
		json.Unmarshal(r.Value, &a)
		got = append(got, a)
		return true
	}}
	s.compare(ctx, "d", nil, false)
	for i, q := range []ask{{"a", 1, 7, 0}, {"a", 1, 7, 0}, {"b", 2, 14, 100}, {"c", 3, 0, 0}, {"d", 9, 0, 0}} {
		s.compare(ctx, "d", &q, false)
		_ = i
	}
	s.compare(ctx, "d", &ask{ID: "e", Question: 1}, true)
	if len(got) != 5 {
		t.Fatalf("%d answers", len(got))
	}
	b, _ := json.MarshalIndent(got, "", " ")
	t.Logf("%s", b)
	if r := strings.Join(got[0].Result[0], "|"); r != "1|14|ORD|SFO|2024-07-14 13:30|7.50|3" || len(got[0].Result) != 2 {
		t.Error(r)
	}
	if got[0].Indexed == nil || got[0].Indexed.Rows >= got[0].AsIs.Rows {
		t.Error("the indexes made no difference")
	}
	if r := strings.Join(got[1].Result[0], "|"); r != "1|3" {
		t.Error(r)
	}
	if len(got[2].Result) != 3 || got[2].Indexed != nil || got[3].Error == "" || !strings.Contains(got[4].Error, "migration") {
		t.Error("report, unknown question or busy")
	}
	var n int
	db.QueryRow(ctx, "SELECT count(*) FROM pg_indexes WHERE schemaname='postgres_air'").Scan(&n)
	if n != 4 {
		t.Error("indexes were left behind: ", n)
	}
}
