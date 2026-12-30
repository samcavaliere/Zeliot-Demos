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
	topics := []string{"pgair.dlq", controlTopic}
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
	if err := cl.ProduceSync(context.Background(), rows(n, 2)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return k, cl
}

func rows(n, lsn int) (recs []*kgo.Record) {
	for i := 1; i <= n; i++ {
		recs = append(recs, keyed(ev("booking", "r", lsn, nil, booking(i, "10.50")), "booking_id", i),
			keyed(ev("booking_leg", "r", lsn, nil, leg(i, i, 2*i, 1, false)), "booking_id", i),
			keyed(ev("passenger", "r", lsn, nil, pax(i, i, "x")), "booking_id", i),
			keyed(ev("flight", "r", lsn, nil, flight(2*i, "JFK", "LAX")), "flight_id", 2*i),
			keyed(ev("flight", "r", lsn, nil, flight(2*i-1, "JFK", "LAX")), "flight_id", 2*i-1))
	}
	return recs
}

type replica struct {
	g    *migrator
	h    http.Handler
	halt func()
}

func startReplica(t *testing.T, k *kfake.Cluster, db *mongo.Database) *replica {
	c := config{brokers: k.ListenAddrs(), group: "g", prefix: "pgair.postgres_air.", dlq: "pgair.dlq", password: "pw", full: true}
	opts, _ := c.clientOpts()
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	// Its own Mongo client, as a real replica has.
	mc, _ := mongo.Connect(options.Client().ApplyURI(os.Getenv("TEST_MONGO_URI")))
	g := newMigrator(c, mc.Database(db.Name()), kc)
	g.pollEvery, g.watchEvery, g.planWait, g.stall = 100*time.Millisecond, 200*time.Millisecond, 8*time.Second, 6*time.Second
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

// vm stands in for the forwarder and Debezium: it answers requests and, once a
// run has started, sends the rows of n bookings with fresh log positions.
type vm struct {
	r      *replica
	cl     *kgo.Client
	n      int
	lsn    int
	drop   int        // passengers to lose on the way
	fault  string     // answer with this error
	answer [][]string // to any question
}

func (v *vm) run(ctx context.Context) {
	planned, started, asked := "", "", ""
	for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
		w := httptest.NewRecorder()
		v.r.h.ServeHTTP(w, httptest.NewRequest("GET", "/api/request", nil))
		var q struct {
			Request, State string
			Size           int
			Ask            *ask
		}
		json.Unmarshal(w.Body.Bytes(), &q)
		if q.Ask != nil && q.Ask.ID != asked {
			asked = q.Ask.ID
			b, _ := json.Marshal(sqlAnswer{Ask: asked, SQL: "SELECT", Result: v.answer, AsIs: &timing{Ms: 2, Rows: 9}})
			v.cl.ProduceSync(ctx, &kgo.Record{Topic: controlTopic, Value: b})
		}
		n, flights := v.n, 2*v.n
		if q.Size > 0 {
			n, flights = q.Size, q.Size
		}
		switch {
		case q.State == statePreparing && q.Request != planned:
			planned = q.Request
			v.lsn += 100
			p := plan{Request: q.Request, Error: v.fault, LSN: int64(v.lsn), Rows: map[string]int64{
				"booking": int64(n), "booking_leg": int64(n), "passenger": int64(n), "flight": int64(flights)}}
			if q.Size > 0 {
				p.MaxBooking = int64(n)
				for i := 1; i <= n; i++ {
					p.Flights = append(p.Flights, int64(2*i))
				}
			}
			b, _ := json.Marshal(p)
			v.cl.ProduceSync(ctx, &kgo.Record{Topic: controlTopic, Value: b})
		case q.State == stateRunning && q.Request != started:
			started = q.Request
			// Leftovers of an earlier run arrive late and must not count.
			v.cl.ProduceSync(ctx, keyed(ev("booking", "r", v.lsn-50, nil, booking(1, "1.00")), "booking_id", 1))
			recs := rows(n, v.lsn+1)
			for i := range recs {
				if strings.HasSuffix(recs[i].Topic, ".passenger") && i/5 < v.drop {
					recs[i].Value = nil
				}
			}
			v.cl.ProduceSync(ctx, recs...)
		}
	}
}

func finished(run int64) func(migrationView) bool {
	return func(v migrationView) bool { return v.Run == run && v.State == stateDone }
}

func TestMigrate(t *testing.T) {
	db := testDB(t)
	k, cl := source(t, 600)
	a, b := startReplica(t, k, db), startReplica(t, k, db)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go (&vm{r: b, cl: cl, n: 600}).run(ctx)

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

	w := httptest.NewRecorder()
	a.h.ServeHTTP(w, httptest.NewRequest("GET", "/api/history", nil))
	if s := w.Body.String(); !strings.HasPrefix(s, `{"points":[[`) || !strings.Contains(s, `"run":1`) {
		t.Fatal("history ", s)
	}

	// Another target's migration reads the tables again; this finished one ignores
	// that. Live changes still arrive after the run; ones outside the sample do not.
	time.Sleep(500 * time.Millisecond) // both replicas have seen that the run is done
	cl.ProduceSync(context.Background(), keyed(ev("booking", "r", 9998, nil, booking(8, "55.00")), "booking_id", 8))
	cl.ProduceSync(context.Background(), keyed(ev("booking", "u", 9999, nil, booking(7, "77.00")), "booking_id", 7),
		keyed(ev("booking", "u", 9999, nil, booking(500, "77.00")), "booking_id", 500))
	f := &fixture{t: t, p: newProcessor(db, nil)}
	for end := time.Now().Add(10 * time.Second); fmt.Sprint(f.get(7)["price"]) != "77.00"; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("live update did not arrive")
		}
	}

	time.Sleep(500 * time.Millisecond)
	if p := fmt.Sprint(f.get(8)["price"]); p != "10.50" {
		t.Fatal("a snapshot row for another target was written: ", p)
	}
	a.waitFor(t, "the live change to be counted", func(v migrationView) bool { return v.Handled == 401 })

	// A full run started from the other replica, restarted while it is running.
	if code, s := b.press(0, "pw"); code != 202 {
		t.Fatal(code, s)
	}
	b.waitFor(t, "run 2 to start", func(v migrationView) bool { return v.Run == 2 && v.State == stateRunning })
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

func TestMigrateKeepsDataWhenTheSourceFails(t *testing.T) {
	db := testDB(t)
	k, cl := source(t, 50)
	r := startReplica(t, k, db)
	r.waitFor(t, "the first load", func(v migrationView) bool { return v.Bookings == 50 })
	r.press(0, "pw") // nobody answers
	v := r.waitFor(t, "the refusal", func(v migrationView) bool { return strings.Contains(v.Error, "did not answer") })
	if v.State != "" || v.Bookings != 50 || !strings.Contains(v.Error, "Nothing was wiped") {
		t.Fatalf("%+v", v)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	src := &vm{r: r, cl: cl, n: 50, fault: "Debezium is down."}
	go src.run(ctx)
	r.press(0, "pw")
	r.waitFor(t, "the source's error", func(v migrationView) bool { return strings.Contains(v.Error, "Debezium is down.") && v.Bookings == 50 })
}

func TestMigrateReportsMissingRows(t *testing.T) {
	db := testDB(t)
	k, cl := source(t, 50)
	r := startReplica(t, k, db)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go (&vm{r: r, cl: cl, n: 50, drop: 3}).run(ctx)
	r.waitFor(t, "the first load", func(v migrationView) bool { return v.Bookings == 50 })
	r.press(0, "pw")
	if v := r.waitFor(t, "the end", finished(1)); v.Verdict.Match || v.Verdict.Rows["passenger"] != 47 {
		t.Fatalf("%+v", v.Verdict)
	}
}

func TestFullMigrationOff(t *testing.T) {
	g := &migrator{cfg: config{password: "pw"}}
	r := &replica{g: g, h: g.routes(http.NotFoundHandler())}
	for _, size := range []int{0, maxSample + 1} {
		if code, s := r.press(size, "pw"); code != 403 || !strings.Contains(s, "turned off") {
			t.Fatal(size, code, s)
		}
	}
}

func TestMigrateOffWithoutPassword(t *testing.T) {
	g := &migrator{}
	r := &replica{g: g, h: g.routes(http.NotFoundHandler())}
	if code, _ := r.press(0, ""); code != 403 {
		t.Fatal(code)
	}
}
