package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestScrub(t *testing.T) {
	in := `dial mongodb+srv://bob:pw1@c0.abc.mongodb.net/x and 10.1.2.3:9093, password=pw2 user: "bob" host kafka.foo.zz:9092 at c0.abc.mongodb.net [fe80::1]:99`
	out := scrub(in)
	for _, bad := range []string{"bob", "pw1", "pw2", "10.1", "mongodb.net", "kafka.foo", "fe80"} {
		if strings.Contains(out, bad) {
			t.Errorf("%q leaked: %s", bad, out)
		}
	}
	if s := `column "total_price" is missing`; scrub(s) != s {
		t.Errorf("harmless text changed: %s", scrub(s))
	}
}

func TestStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const px = "pg."
	k, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, px+"flight", px+"booking", px+"booking_leg", px+"passenger", "dlq"))
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	conn := []kgo.Opt{kgo.SeedBrokers(k.ListenAddrs()...)}
	bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"ok":true,"batches":2,"records":300}`)
	}))
	defer bridge.Close()

	prod, _ := kgo.NewClient(conn...)
	defer prod.Close()
	put := func(topic, v string) {
		if err := prod.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(v)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 300; i++ {
		put(px+"booking", "x")
	}
	put("dlq", `{"sourceTopic":"pg.flight","error":"old"}`)
	time.Sleep(20 * time.Millisecond)
	begin := time.Now()
	time.Sleep(20 * time.Millisecond)

	s, err := newStatus(conn, "", px, "dlq", bridge.URL)
	if err != nil {
		t.Fatal(err)
	}
	s.setRun("g", begin)
	go s.readDLQ(ctx)
	defer s.cl.Close()
	get := func() (o snapshot) {
		s.poll(ctx)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, nil)
		if err := json.Unmarshal(w.Body.Bytes(), &o); err != nil {
			t.Fatal(err)
		}
		return
	}
	app := func(o snapshot) appStatus { return o.Apps[len(o.Apps)-1] }

	o := get()
	if app(o).State != "ok" || o.Topics[1].Total != 300 || o.Topics[1].Lag != 300 || o.Errors.Count != 0 {
		t.Fatalf("before start: %+v", o)
	}
	if o.Apps[0].State != "ok" || !strings.Contains(o.Apps[0].Detail, "300") {
		t.Fatalf("bridge: %+v", o.Apps[0])
	}

	consumer := func(max int) *kgo.Client {
		c, err := kgo.NewClient(append(conn, kgo.ConsumerGroup("g"), kgo.ConsumeTopics(px+"booking"), kgo.DisableAutoCommit(),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < max; {
			r := c.PollRecords(ctx, max-n).Records()
			n += len(r)
			if err := c.CommitRecords(ctx, r...); err != nil {
				t.Fatal(err)
			}
		}
		return c
	}
	c := consumer(100)
	put("dlq", `{"sourceTopic":"pg.booking","error":"bad row at 10.0.0.1:27017"}`)
	time.Sleep(1500 * time.Millisecond)
	o = get()
	if app(o).State != "ok" || o.Replicas != 1 || o.Topics[1].Done != 100 || o.PerSec <= 0 || o.EtaSec == nil || o.Restarts != 0 {
		t.Fatalf("running: %+v", o)
	}
	if o.Errors.Count != 1 || len(o.Errors.Recent) != 1 || o.Errors.Recent[0].Table != "booking" || o.Errors.Recent[0].Reason != "bad row at [hidden]" {
		t.Fatalf("errors: %+v", o.Errors)
	}

	s.lastMove = time.Now().Add(-2 * time.Minute)
	if o = get(); app(o).State != "warn" {
		t.Fatalf("stalled: %+v", app(o))
	}

	c.Close()
	s.start = begin.Add(-2 * time.Minute) // past the grace period
	if o = get(); app(o).State != "down" {
		t.Fatalf("stopped: %+v", app(o))
	}
	c = consumer(200)
	defer c.Close()
	if o = get(); o.Restarts != 1 || o.Topics[1].Lag != 0 {
		t.Fatalf("restarted: %+v", o)
	}

	s.setRun("g", time.Now())
	if o = get(); o.Errors.Count != 0 || o.Restarts != 0 {
		t.Fatalf("new run: %+v", o)
	}
}

func TestReplicaCounting(t *testing.T) {
	s := &status{}
	m := func(ids ...string) (o []kadm.DescribedGroupMember) {
		for _, id := range ids {
			o = append(o, kadm.DescribedGroupMember{MemberID: id})
		}
		return
	}
	s.trackReplicas(m("a"))
	s.trackReplicas(m("a", "b", "c"))
	if s.restarts != 0 {
		t.Fatal("a scale-up is not a restart")
	}
	s.trackReplicas(m("a", "b"))
	s.trackReplicas(m("a", "b", "d"))
	if s.restarts != 1 {
		t.Fatalf("restarts = %d", s.restarts)
	}
}
