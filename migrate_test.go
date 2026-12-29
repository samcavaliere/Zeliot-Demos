package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// keyed adds the Debezium key, in the bare or the schema form.
func keyed(r *kgo.Record, col string, id int) *kgo.Record {
	r.Key = []byte(fmt.Sprintf(`{"%s":%d}`, col, id))
	if id%2 == 0 {
		r.Key = []byte(fmt.Sprintf(`{"schema":{"type":"struct"},"payload":%s}`, r.Key))
	}
	return r
}

// source fills a simulated Kafka with n bookings, one leg and passenger each, and 2n flights.
func source(t *testing.T, n int) (*kfake.Cluster, *kgo.Client) {
	topics := []string{"pgair.dlq"}
	for _, x := range tables {
		topics = append(topics, "pgair.postgres_air."+x)
	}
	k, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, topics...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	var recs []*kgo.Record
	for i := 1; i <= n; i++ {
		recs = append(recs, keyed(ev("booking", "r", 2, nil, booking(i, "10.50")), "booking_id", i),
			keyed(ev("booking_leg", "r", 2, nil, leg(i, i, 2*i, 1, false)), "booking_id", i),
			keyed(ev("passenger", "r", 2, nil, pax(i, i, "x")), "booking_id", i),
			keyed(ev("flight", "r", 2, nil, flight(2*i, "JFK", "LAX")), "flight_id", 2*i),
			keyed(ev("flight", "r", 2, nil, flight(2*i-1, "JFK", "LAX")), "flight_id", 2*i-1))
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return k, cl
}

type replica struct {
	g    *migrator
	h    http.Handler
	halt func()
}

func startReplica(t *testing.T, k *kfake.Cluster, db *mongo.Database) *replica {
	c := config{brokers: k.ListenAddrs(), group: "g", prefix: "pgair.postgres_air.", dlq: "pgair.dlq", password: "pw"}
	opts, _ := c.clientOpts()
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	// Its own Mongo client, as a real replica has.
	mc, _ := mongo.Connect(options.Client().ApplyURI(os.Getenv("TEST_MONGO_URI")))
	g := newMigrator(c, mc.Database(db.Name()), kc)
	g.pollEvery, g.watchEvery = 100*time.Millisecond, 200*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { g.supervise(ctx); close(done) }()
	r := &replica{g: g, h: g.routes(http.NotFoundHandler())}
	stopped := false
	r.halt = func() {
		if !stopped {
			stopped = true
			cancel()
			<-done
			kc.Close()
			mc.Disconnect(context.Background())
		}
	}
	t.Cleanup(r.halt)
	return r
}

func (r *replica) press(size int, pw string) (int, string) {
	w := httptest.NewRecorder()
	q := httptest.NewRequest("POST", "/api/migrate", strings.NewReader(fmt.Sprintf(`{"password":%q,"size":%d}`, pw, size)))
	q.Header.Set("Content-Type", "application/json")
	r.h.ServeHTTP(w, q)
	return w.Code, w.Body.String()
}

func (r *replica) view(t *testing.T) (v migrationView) {
	t.Helper()
	w := httptest.NewRecorder()
	r.g.view.at = time.Time{}
	r.h.ServeHTTP(w, httptest.NewRequest("GET", "/api/migration", nil))
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil || w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	return v
}

func (r *replica) waitFor(t *testing.T, what string, ok func(migrationView) bool) migrationView {
	t.Helper()
	var v migrationView
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if v = r.view(t); ok(v) {
			return v
		}
	}
	b, _ := json.Marshal(v)
	t.Fatalf("timed out waiting for %s: %s", what, b)
	return v
}

func finished(run int64) func(migrationView) bool {
	return func(v migrationView) bool { return v.Run == run && v.State == stateDone }
}

func TestMigrate(t *testing.T) {
	db := testDB(t)
	k, cl := source(t, 600)
	a, b := startReplica(t, k, db), startReplica(t, k, db)

	// Before any click it is the plain transform.
	a.waitFor(t, "the first load", func(v migrationView) bool { return v.Bookings == 600 && v.Flights == 1200 && v.Replicas == 2 })
	if code, _ := a.press(100, "nope"); code != 401 {
		t.Fatal("wrong password gave ", code)
	}
	db.Collection("bookings").InsertOne(context.Background(), m{"_id": int64(-5)}) // must be gone after a wipe

	// A sample run, with a second click while it is being prepared.
	if code, s := a.press(100, "pw"); code != 202 {
		t.Fatal(code, s)
	}
	if code, _ := b.press(0, "pw"); code != 409 {
		t.Fatal("second click gave ", code)
	}
	v := b.waitFor(t, "run 1", finished(1))
	if !v.Verdict.Match || v.Bookings != 100 || v.Flights != 100 || v.Rejected != 0 {
		t.Fatalf("run 1: %+v %+v", v, v.Verdict)
	}
	for _, x := range v.Tables {
		if x.Done != 100 || x.Source != 100 {
			t.Errorf("%+v", x)
		}
	}

	// Live changes still arrive after the run; ones outside the sample do not.
	cl.ProduceSync(context.Background(), keyed(ev("booking", "u", 9, nil, booking(7, "77.00")), "booking_id", 7),
		keyed(ev("booking", "u", 9, nil, booking(500, "77.00")), "booking_id", 500))
	f := &fixture{t: t, p: newProcessor(db, nil)}
	for end := time.Now().Add(10 * time.Second); fmt.Sprint(f.get(7)["price"]) != "77.00"; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("live update did not arrive")
		}
	}

	// A full run started from the other replica, restarted while it is running.
	if code, s := b.press(0, "pw"); code != 202 {
		t.Fatal(code, s)
	}
	b.waitFor(t, "run 2 to start", func(v migrationView) bool { return v.Run == 2 && v.State != stateWiping })
	if code, s := a.press(0, "pw"); code != 202 {
		t.Fatal(code, s)
	}
	v = a.waitFor(t, "run 3", finished(3))
	if !v.Verdict.Match || v.Bookings != 600 || v.Flights != 1200 {
		t.Fatalf("run 3: %+v %+v", v, v.Verdict)
	}
	// One replica goes away; the other migrates alone, and a restarted one joins the run.
	a.halt()
	if code, s := b.press(100, "pw"); code != 202 {
		t.Fatal(code, s)
	}
	b.waitFor(t, "run 4", finished(4))
	c := startReplica(t, k, db)
	c.waitFor(t, "the new replica", func(v migrationView) bool { return v.Replicas >= 2 && v.State == stateDone && v.Bookings == 100 })
}

func TestMigrateRefusesWhenKafkaExpired(t *testing.T) {
	db := testDB(t)
	k, _ := source(t, 50)
	r := startReplica(t, k, db)
	r.waitFor(t, "the first load", func(v migrationView) bool { return v.Bookings == 50 })
	ends, err := r.g.adm.ListEndOffsets(context.Background(), "pgair.postgres_air.passenger")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.g.adm.DeleteRecords(context.Background(), ends.Offsets()); err != nil {
		t.Fatal(err)
	}
	if code, s := r.press(0, "pw"); code != 202 {
		t.Fatal(code, s)
	}
	v := r.waitFor(t, "the refusal", func(v migrationView) bool { return v.Error != "" })
	if v.State != "" || v.Bookings != 50 || !strings.Contains(v.Error, "Nothing was wiped") {
		t.Fatalf("%+v", v)
	}
}

func TestMigrateOffWithoutPassword(t *testing.T) {
	g := &migrator{}
	r := &replica{g: g, h: g.routes(http.NotFoundHandler())}
	if code, _ := r.press(0, ""); code != 403 {
		t.Fatal(code)
	}
}
