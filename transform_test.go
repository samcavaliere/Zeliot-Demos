package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// These tests need a real MongoDB 5.2+:
//   docker run -d -p 27017:27017 mongo:8 && TEST_MONGO_URI=mongodb://localhost:27017 go test ./...

type fixture struct {
	t    *testing.T
	p    *processor
	dead []string
}

func testDB(t *testing.T) *mongo.Database {
	uri := os.Getenv("TEST_MONGO_URI")
	if uri == "" {
		t.Skip("TEST_MONGO_URI not set")
	}
	c, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	db := c.Database(fmt.Sprintf("test_%d", time.Now().UnixNano()))
	t.Cleanup(func() { db.Drop(context.Background()); c.Disconnect(context.Background()) })
	return db
}

func setup(t *testing.T) *fixture {
	f := &fixture{t: t}
	f.p = newProcessor(testDB(t), func(_ context.Context, _ *kgo.Record, err error) error {
		f.dead = append(f.dead, err.Error())
		return nil
	})
	if err := f.p.ensureIndexes(context.Background()); err != nil {
		t.Fatal(err)
	}
	return f
}

func ev(table, op string, lsn int, before, after map[string]any) *kgo.Record {
	b, _ := json.Marshal(map[string]any{"op": op, "before": before, "after": after,
		"source": map[string]any{"table": table, "lsn": lsn}})
	return &kgo.Record{Topic: "pgair.postgres_air." + table, Value: b}
}

type o = map[string]any

const ts = "2024-07-01T10:02:11.123456Z"

func booking(id int, price string) o {
	return o{"booking_id": id, "booking_ref": fmt.Sprintf("REF%d", id), "account_id": 88, "email": "$a@x.com",
		"phone": nil, "price": price, "update_ts": ts, "booking_name": "ignored"}
}
func leg(id, b, f, num int, ret bool) o {
	return o{"booking_leg_id": id, "booking_id": b, "flight_id": f, "leg_num": num, "is_returning": ret, "update_ts": ts}
}
func pax(id, b int, first string) o {
	return o{"passenger_id": id, "booking_id": b, "booking_ref": "REF", "passenger_no": 1, "first_name": first,
		"last_name": "L", "account_id": nil, "age": 40, "update_ts": ts}
}
func flight(id int, from, to string) o {
	return o{"flight_id": id, "flight_no": fmt.Sprint(id), "departure_airport": from, "arrival_airport": to,
		"scheduled_departure": ts, "scheduled_arrival": ts, "status": "On schedule", "aircraft_code": "77 ",
		"actual_departure": nil, "actual_arrival": nil, "update_ts": ts}
}

func (f *fixture) send(recs ...*kgo.Record) {
	f.t.Helper()
	if err := f.p.process(context.Background(), recs); err != nil {
		f.t.Fatal(err)
	}
}
func (f *fixture) get(id int) bson.M {
	f.t.Helper()
	var d bson.M
	if err := f.p.bookings.FindOne(context.Background(), m{"_id": id}).Decode(&d); err != nil {
		f.t.Fatal(err)
	}
	return d
}
func at(d any, path string) any {
	for _, k := range strings.Split(path, ".") {
		switch v := d.(type) {
		case bson.M:
			d = v[k]
		case bson.D:
			d = nil
			for _, e := range v {
				if e.Key == k {
					d = e.Value
				}
			}
		case bson.A:
			var i int
			fmt.Sscan(k, &i)
			if i >= len(v) {
				return nil
			}
			d = v[i]
		default:
			return nil
		}
	}
	return d
}
func (f *fixture) want(d any, path string, v any) {
	f.t.Helper()
	if got := at(d, path); fmt.Sprint(got) != fmt.Sprint(v) {
		f.t.Errorf("%s = %v, want %v", path, got, v)
	}
}

func TestSnapshotUpdatesAndReplay(t *testing.T) {
	f := setup(t)
	all := []*kgo.Record{
		ev("booking", "r", 10, nil, booking(1, "912.40")),
		ev("booking_leg", "r", 10, nil, leg(52, 1, 8, 2, true)),
		ev("booking_leg", "r", 10, nil, leg(51, 1, 7, 1, false)),
		ev("passenger", "r", 10, nil, pax(91, 1, "Ann")),
		ev("flight", "r", 10, nil, flight(7, "JFK", "LAX")),
		ev("flight", "r", 10, nil, flight(8, "LAX", "JFK")),
		ev("flight", "c", 11, nil, flight(9, "JFK", "SFO")),
		ev("booking", "u", 20, booking(1, "912.40"), booking(1, "950.00")),
		ev("booking_leg", "u", 21, leg(51, 1, 7, 1, false), leg(51, 1, 9, 1, false)),
		ev("passenger", "u", 22, pax(91, 1, "Ann"), pax(91, 1, "Anna")),
	}
	f.send(all...)
	d := f.get(1)
	for k, v := range map[string]any{"bookingRef": "REF1", "price": "950.00", "contact.email": "$a@x.com",
		"contact.phone": nil, "legCount": 2, "paxCount": 1, "origin": "JFK", "destination": "SFO",
		"legs.0.legId": 51, "legs.0.flight.flightId": 9, "legs.0.flightPending": nil, "legs.1.flight.to": "JFK",
		"passengers.0.firstName": "Anna", "passengers.0.accountId": nil} {
		f.want(d, k, v)
	}
	if _, ok := d["_id"].(int64); !ok {
		t.Errorf("_id is %T", d["_id"])
	}
	if _, ok := d["price"].(bson.Decimal128); !ok {
		t.Errorf("price is %T", d["price"])
	}
	if _, ok := d["updatedAt"].(bson.DateTime); !ok {
		t.Errorf("updatedAt is %T", d["updatedAt"])
	}
	f.send(all...) // full replay
	for i := len(all) - 1; i >= 0; i-- {
		f.send(all[i]) // and one by one, newest first
	}
	if got := f.get(1); !reflect.DeepEqual(d, got) {
		t.Errorf("replay changed the document:\n%v\n%v", d, got)
	}
	if len(f.dead) > 0 {
		t.Error(f.dead)
	}
}

func TestDeletes(t *testing.T) {
	f := setup(t)
	f.send(ev("booking", "c", 1, nil, booking(1, "1.00")), ev("flight", "c", 1, nil, flight(7, "JFK", "LAX")),
		ev("booking_leg", "c", 2, nil, leg(51, 1, 7, 1, false)), ev("passenger", "c", 3, nil, pax(91, 1, "A")),
		ev("booking_leg", "d", 4, leg(51, 1, 7, 1, false), nil), &kgo.Record{Topic: "x"})
	d := f.get(1)
	f.want(d, "legCount", 0)
	f.want(d, "origin", nil)
	f.want(d, "paxCount", 1)
	f.send(ev("booking", "d", 10, booking(1, "1.00"), nil))
	f.want(f.get(1), "_deleted", true)
	f.send(ev("passenger", "c", 9, nil, pax(92, 1, "late"))) // older than the delete
	f.want(f.get(1), "paxCount", 1)
	f.send(ev("booking_leg", "c", 12, nil, leg(53, 1, 7, 1, false)), ev("booking", "c", 11, nil, booking(1, "2.00")))
	d = f.get(1) // same id inserted again
	f.want(d, "_deleted", nil)
	f.want(d, "legCount", 1)
	f.send(ev("flight", "d", 20, flight(7, "JFK", "LAX"), nil))
	if n, _ := f.p.flights.CountDocuments(context.Background(), m{}); n != 0 {
		t.Error("flight not deleted")
	}
}

func TestOutOfOrder(t *testing.T) {
	f := setup(t)
	// Children of two bookings first: stubs must not collide on bookingRef.
	f.send(ev("booking_leg", "c", 5, nil, leg(51, 1, 7, 1, false)), ev("passenger", "c", 6, nil, pax(91, 2, "B")))
	f.want(f.get(1), "legs.0.flightPending", true)
	f.want(f.get(1), "origin", nil)
	f.send(ev("flight", "c", 3, nil, flight(7, "JFK", "LAX")))
	d := f.get(1)
	f.want(d, "legs.0.flightPending", nil)
	f.want(d, "origin", "JFK")
	f.send(ev("booking", "c", 4, nil, booking(1, "5.00")), ev("booking", "c", 4, nil, booking(2, "6.00")))
	f.want(f.get(1), "price", "5.00")
	f.want(f.get(1), "legCount", 1)
	f.want(f.get(2), "paxCount", 1)
	// A child that moves to another booking leaves the old one.
	f.send(ev("passenger", "u", 9, pax(91, 2, "B"), pax(91, 1, "B")))
	f.want(f.get(1), "paxCount", 1)
	f.want(f.get(2), "paxCount", 0)
}

func TestRejects(t *testing.T) {
	f := setup(t)
	noCol := booking(3, "1.00")
	delete(noCol, "email")
	badTime := pax(1, 3, "x")
	badTime["update_ts"] = "yesterday"
	dupRef := booking(5, "1.00")
	dupRef["booking_ref"] = "REF4"
	f.send(&kgo.Record{Value: []byte("{nope")}, ev("booking", "c", 1, nil, booking(3, "AWRo")),
		ev("booking", "c", 1, nil, noCol), ev("passenger", "c", 1, nil, badTime),
		ev("booking", "c", 1, nil, booking(4, "1.00")), ev("booking", "c", 2, nil, dupRef))
	if len(f.dead) != 5 {
		t.Errorf("want 5 rejects, got %q", f.dead)
	}
	f.want(f.get(4), "price", "1.00") // good events around bad ones still land
	f.dead = nil
	for i := 0; i <= maxArray; i++ {
		f.send(ev("passenger", "c", 10+i, nil, pax(i, 4, "x")))
	}
	f.want(f.get(4), "paxCount", maxArray)
	if len(f.dead) != 1 || !strings.Contains(f.dead[0], "array limit") {
		t.Errorf("array limit: %q", f.dead)
	}
	f.send(ev("passenger", "u", 999, nil, pax(5, 4, "changed"))) // updates still work when full
	f.want(f.get(4), "passengers.5.firstName", "changed")
}

func TestPreciseDecimalWithSchema(t *testing.T) {
	for in, want := range map[string]string{"AWRo": "912.40", "/w==": "-0.01"} {
		e, err := parseEvent([]byte(`{"schema":{"fields":[{"field":"after","fields":[{"field":"price",
		"name":"org.apache.kafka.connect.data.Decimal","parameters":{"scale":"2"}}]}]},
		"payload":{"op":"c","source":{"table":"booking","lsn":1},"after":{"price":"` + in + `"}}}`))
		if err != nil {
			t.Fatal(err)
		}
		c := &reader{r: e.After, scales: e.scales}
		if got := fmt.Sprint(c.decimal("price")); got != want || c.err != nil {
			t.Errorf("%s = %s (%v), want %s", in, got, c.err, want)
		}
	}
}

// The whole program against an in-process Kafka with SCRAM-SHA-512 login.
func TestEndToEnd(t *testing.T) {
	db := testDB(t)
	topics := []string{"pgair.dlq"}
	for _, n := range []string{"flight", "booking", "booking_leg", "passenger"} {
		topics = append(topics, "pgair.postgres_air."+n)
	}
	k, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topics...),
		kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-512", "u", "p"))
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	c := config{brokers: k.ListenAddrs(), user: "u", pass: "p", mechanism: "SCRAM-SHA-512", group: "g",
		prefix: "pgair.postgres_air.", dlq: "pgair.dlq", uri: os.Getenv("TEST_MONGO_URI"), dbName: db.Name()}
	c.port, c.password = "0", "pw"
	opts, _ := c.clientOpts()
	cl, err := kgo.NewClient(append(opts, kgo.ConsumeTopics("pgair.dlq"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	recs := []*kgo.Record{ev("booking", "c", 1, nil, booking(1, "bad"))}
	for i := 1; i <= 1000; i++ {
		recs = append(recs, ev("passenger", "r", 2, nil, pax(i, i, "x")), ev("booking_leg", "r", 2, nil, leg(i, i, i%50, 1, false)),
			ev("booking", "r", 2, nil, booking(i, "10.50")))
	}
	for i := 0; i < 50; i++ {
		recs = append(recs, ev("flight", "r", 2, nil, flight(i, "JFK", "LAX")))
	}
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	stop, halt := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(stop, c) }()
	complete := m{"price": m{"$exists": true}, "legCount": 1, "paxCount": 1, "origin": "JFK", "legs.flightPending": nil}
	for n := int64(0); n < 1000; time.Sleep(100 * time.Millisecond) {
		select {
		case err := <-done:
			t.Fatal("stopped early: ", err)
		case <-ctx.Done():
			t.Fatalf("only %d of 1000 bookings complete", n)
		default:
		}
		n, _ = db.Collection("bookings").CountDocuments(ctx, complete)
	}
	dead := cl.PollFetches(ctx).Records()
	if len(dead) != 1 || !strings.Contains(string(dead[0].Value), `"sourceTopic":"pgair.postgres_air.booking"`) {
		t.Errorf("DLQ: %v", dead)
	}
	halt()
	if err := <-done; err != nil {
		t.Error(err)
	}
}
