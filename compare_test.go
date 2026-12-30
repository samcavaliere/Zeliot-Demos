package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCompare(t *testing.T) {
	db := testDB(t)
	k, cl := source(t, 50)
	r := startReplica(t, k, db)
	r.g.asking.wait = 6 * time.Second
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	v := &vm{r: r, cl: cl, n: 50}
	post := func(body string) (int, comparison, string) {
		w := httptest.NewRecorder()
		q := httptest.NewRequest("POST", "/api/compare", strings.NewReader(body))
		q.Header.Set("Content-Type", "application/json")
		r.h.ServeHTTP(w, q)
		var c comparison
		json.Unmarshal(w.Body.Bytes(), &c)
		return w.Code, c, w.Body.String()
	}
	time.Sleep(300 * time.Millisecond)
	if code, _, _ := post(`{"question":1}`); code != 409 {
		t.Fatal("before a migration: ", code)
	}
	v.answer = [][]string{{"1", "1"}}
	go v.run(ctx)
	r.press(20, "pw")
	r.waitFor(t, "the run", finished(1))
	time.Sleep(300 * time.Millisecond)

	for _, bad := range []string{`{"question":4}`, `{"question":1,"booking":-1}`, `{"question":1,"booking":"1 OR 1"}`, `x`} {
		if code, _, _ := post(bad); code != 400 {
			t.Error(bad, code)
		}
	}
	if code, _, _ := post(`{"question":1,"booking":49}`); code != 404 { // outside the sample
		t.Error("unknown booking ", code)
	}
	code, c, s := post(`{"question":2,"booking":7}`)
	if code != 200 || !c.Same || c.Mongo == nil || c.Mongo.Rows != 1 || c.SQL.AsIs.Rows != 9 || c.Sample != 20 {
		t.Fatal(code, s)
	}
	time.Sleep(300 * time.Millisecond)
	w := httptest.NewRecorder()
	r.h.ServeHTTP(w, httptest.NewRequest("GET", "/api/request", nil))
	if strings.Contains(w.Body.String(), `"ask"`) {
		t.Error("an answered question is still handed out")
	}
	at := time.Now()
	if _, c, _ = post(`{"question":2,"booking":7}`); !c.Same || time.Since(at) > 100*time.Millisecond {
		t.Error("the second time should come from memory")
	}
	if _, c, s = post(`{"question":1,"booking":7}`); c.Same || len(c.Result) != 1 || len(c.Result[0]) != 7 || c.Mongo.Rows != 1 {
		t.Error("a different answer must be reported: ", s)
	}
	if _, c, s = post(`{"question":3}`); fmt.Sprint(c.Result) != "[[JFK 20]]" || c.Mongo.Rows != 20 {
		t.Error(s)
	}
	stop()
	time.Sleep(100 * time.Millisecond)
	if code, c, s = post(`{"question":1,"booking":8}`); code != 200 || c.Same || c.SQL.Error == "" || len(c.Result) != 1 {
		t.Error("without Postgres the MongoDB side should still show: ", s)
	}
}
