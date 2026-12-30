package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Two dashboards share the source: only one may migrate at a time.
func TestTwoDashboards(t *testing.T) {
	state := map[string]request{}
	down := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d := strings.Split(r.URL.Path, "/")[1]
		if down[d] {
			w.WriteHeader(502)
			return
		}
		json.NewEncoder(w).Encode(state[d])
	}))
	defer srv.Close()
	var handled, refused []string
	s := &source{dashboards: urls(srv.URL + "/a/, " + srv.URL + "/b"), hc: srv.Client()}
	s.handler = func(_ context.Context, q request) error {
		if q.State == "preparing" || q.State == "running" {
			handled = append(handled, q.ID+" "+q.State)
		}
		return nil
	}
	s.send = func(_ context.Context, r []record) bool {
		var p plan
		json.Unmarshal(r[0].Value, &p)
		if p.Error == "" || r[0].Topic != controlTopic {
			t.Error("a refusal needs a reason and the control topic")
		}
		refused = append(refused, p.Request)
		return true
	}
	step := func(name, a, b, wantHandled, wantRefused string) {
		t.Helper()
		set := func(d, v string) {
			f := strings.Fields(v)
			if v == "none" { // what a dashboard reports while it wipes
				state[d] = request{}
			}
			if down[d] = v == "down"; !down[d] && len(f) == 2 {
				state[d] = request{ID: f[0], State: f[1]}
			}
		}
		set("a", a)
		set("b", b)
		handled, refused = nil, nil
		s.poll(context.Background())
		if h, r := strings.Join(handled, ","), strings.Join(refused, ","); h != wantHandled || r != wantRefused {
			t.Errorf("%s: handled %q, refused %q; want %q, %q", name, h, r, wantHandled, wantRefused)
		}
	}
	step("nothing yet", "", "", "", "")
	step("a asks", "a1 preparing", "", "a1 preparing", "")
	step("b asks too", "none", "b1 preparing", "", "b1")
	step("refused once only", "a1 running", "b1 preparing", "a1 running", "")
	step("a unreachable for a moment", "down", "b2 preparing", "", "b2")
	step("a finished, b asks", "a1 done", "b3 preparing", "b3 preparing", "")
	step("a asks during b", "a2 preparing", "b3 running", "b3 running", "a2")
	step("both ask at once", "a3 preparing", "b4 preparing", "b4 preparing", "a3")
	s.alive = time.Now().Add(-ownerStuck)
	step("b stuck, a takes over", "a4 preparing", "down", "a4 preparing", "")
	s.owner = ""
	step("restarted during b's run", "a5 preparing", "b5 running", "b5 running", "a5")
	s.owner = ""
	step("one down does not block the other", "down", "b6 preparing", "b6 preparing", "")

	s.cutoff.Store(time.Now().UnixMilli())
	old, read, change := time.Now().Add(-time.Hour), []byte(`{"payload":{"op":"r"}}`), []byte(`{"payload":{"op":"u"}}`)
	if !s.stale(old, read) || s.stale(old, change) || s.stale(time.Now().Add(time.Hour), read) {
		t.Error("with two dashboards only old snapshot reads are stale")
	}
	if s.dashboards = s.dashboards[:1]; !s.stale(old, change) {
		t.Error("with one dashboard every old event is stale")
	}
}
