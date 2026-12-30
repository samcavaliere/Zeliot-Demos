package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// "What changes for the application": one question, asked on both databases.
// MongoDB is asked from here. Only the CDC app has access to
// Postgres: it finds the question in /api/request, runs its own fixed SQL and
// answers on the control topic. The page is public, so a visitor can only
// pick a question and give a booking number.

type ask struct {
	ID       string    `bson:"id" json:"id"`
	Question int       `bson:"question" json:"question"`
	Arg      int64     `bson:"arg" json:"arg"`
	Max      int64     `bson:"max" json:"max"`
	At       time.Time `bson:"at" json:"-"`
}

const askFor = 30 * time.Second // a question older than this is no longer handed out

type timing struct {
	Ms   float64 `json:"ms"`
	Rows float64 `json:"rows"`
}

type sqlAnswer struct {
	Ask     string     `json:"ask"`
	Error   string     `json:"error,omitempty"`
	SQL     string     `json:"sql"`
	Result  [][]string `json:"result"`
	AsIs    *timing    `json:"asIs"`
	Indexes []string   `json:"indexes,omitempty"`
	Indexed *timing    `json:"indexed,omitempty"`
}

type comparison struct {
	Question int        `json:"question"`
	Booking  int64      `json:"booking"`
	Columns  []string   `json:"columns"`
	Result   [][]string `json:"result"`
	Query    string     `json:"query"`
	Mongo    *timing    `json:"mongo"` // nil if the server gave no statistics
	SQL      *sqlAnswer `json:"sql"`
	Same     bool       `json:"same"`
	Sample   int64      `json:"sample"` // bookings up to this number were migrated; 0 = all
}

type comparer struct {
	one   sync.Mutex // one question at a time
	mu    sync.Mutex
	cache map[string]comparison // answers of the current run
	run   int64
	wait  time.Duration
}

func (g *migrator) serveCompare(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Question int   `json:"question"`
		Booking  int64 `json:"booking"` // 0 = pick one
	}
	if r.Header.Get("Content-Type") != "application/json" ||
		json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&in) != nil ||
		in.Question < 1 || in.Question > 3 || in.Booking < 0 {
		say(w, http.StatusBadRequest, m{"error": "Bad request."})
		return
	}
	g.mu.Lock()
	c := g.cur
	g.mu.Unlock()
	if c == nil || c.State != stateDone || c.Verdict == nil {
		say(w, http.StatusConflict, m{"error": "Run a migration first. The examples use the migrated bookings."})
		return
	}
	key := fmt.Sprint(in.Question, "/", in.Booking)
	if in.Question == 3 {
		key = "3"
	}
	q := &g.asking
	q.mu.Lock()
	if q.run != c.Run || q.cache == nil || len(q.cache) > 500 {
		q.run, q.cache = c.Run, map[string]comparison{}
	}
	out, ok := q.cache[key]
	q.mu.Unlock()
	if ok {
		say(w, http.StatusOK, out)
		return
	}
	if !q.one.TryLock() {
		say(w, http.StatusTooManyRequests, m{"error": "Another question is being answered. Try again in a moment."})
		return
	}
	defer q.one.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
	defer cancel()
	out, err := g.compare(ctx, c, in.Question, in.Booking)
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		say(w, http.StatusNotFound, m{"error": "That booking was not migrated. Leave the field empty to use one that was."})
	case err != nil:
		slog.Warn("cannot answer a question", "err", err)
		say(w, http.StatusServiceUnavailable, m{"error": "MongoDB is not answering."})
	default:
		if out.Same { // anything else may be different next time
			q.mu.Lock()
			if q.run == c.Run {
				q.cache[key] = out
			}
			q.mu.Unlock()
		}
		say(w, http.StatusOK, out)
	}
}

type bookingDoc struct {
	ID    int64           `bson:"_id"`
	Price bson.Decimal128 `bson:"price"`
	Pax   int64           `bson:"paxCount"`
	Legs  []struct {
		Num    int64 `bson:"legNum"`
		Flight struct {
			ID   int64     `bson:"flightId"`
			No   string    `bson:"flightNo"`
			From string    `bson:"from"`
			To   string    `bson:"to"`
			Dep  time.Time `bson:"schedDep"`
		} `bson:"flight"`
	} `bson:"legs"`
}

func (g *migrator) compare(ctx context.Context, c *control, question int, booking int64) (out comparison, err error) {
	var p plan
	if err := g.plans.FindOne(ctx, m{"_id": c.Request}).Decode(&p); err != nil {
		return out, fmt.Errorf("reading the plan: %s", err)
	}
	out = comparison{Question: question, Sample: p.MaxBooking, Result: [][]string{}}
	col := g.db.Collection("bookings")
	q := ask{ID: "ask-" + rand.Text(), Question: question, Max: p.MaxBooking, At: time.Now()}
	var doc bookingDoc
	if question < 3 {
		filter := m{"_id": booking, "legCount": m{"$gte": 1}}
		if booking == 0 { // a booking that shows the joins well
			filter = m{"legCount": m{"$gte": 3}, "paxCount": m{"$gte": 2}}
		}
		err := col.FindOne(ctx, filter, options.FindOne().SetSort(m{"_id": 1})).Decode(&doc)
		if err != nil {
			return out, err
		}
		out.Booking, q.Arg = doc.ID, doc.ID
	}
	var cmd bson.D
	switch question {
	case 1:
		out.Columns = []string{"Leg", "Flight", "From", "To", "Departure (UTC)", "Price", "Passengers"}
		out.Query = fmt.Sprintf("db.bookings.findOne(\n  { _id: %d },\n  { legs: 1, price: 1, paxCount: 1 }\n)", doc.ID)
		fields := bson.D{{Key: "legs", Value: 1}, {Key: "price", Value: 1}, {Key: "paxCount", Value: 1}}
		if err := col.FindOne(ctx, m{"_id": doc.ID}, options.FindOne().SetProjection(fields)).Decode(&doc); err != nil {
			return out, err
		}
		for _, l := range doc.Legs {
			f := l.Flight
			out.Result = append(out.Result, []string{fmt.Sprint(l.Num), f.No, f.From, f.To,
				f.Dep.UTC().Format("2006-01-02 15:04"), doc.Price.String(), fmt.Sprint(doc.Pax)})
		}
		cmd = bson.D{{Key: "find", Value: "bookings"}, {Key: "filter", Value: m{"_id": doc.ID}}, {Key: "projection", Value: fields}, {Key: "limit", Value: 1}}
	case 2:
		q.Arg = doc.Legs[0].Flight.ID
		out.Columns = []string{"Bookings", "Passengers"}
		out.Query = fmt.Sprintf("db.bookings.aggregate([\n  { $match: { \"legs.flight.flightId\": %d } },\n  { $group: { _id: null,\n      bookings: { $sum: 1 },\n      passengers: { $sum: \"$paxCount\" } } }\n])", q.Arg)
		pipe := a{m{"$match": m{"legs.flight.flightId": q.Arg}},
			m{"$group": m{"_id": nil, "bookings": m{"$sum": 1}, "passengers": m{"$sum": "$paxCount"}}}}
		if out.Result, err = aggregate(ctx, col, pipe, "bookings", "passengers"); err != nil {
			return out, err
		}
		cmd = bson.D{{Key: "aggregate", Value: "bookings"}, {Key: "pipeline", Value: pipe}, {Key: "cursor", Value: m{}}}
	case 3:
		out.Columns = []string{"Departure airport", "Booking legs"}
		out.Query = "db.bookings.aggregate([\n  { $unwind: \"$legs\" },\n  { $group: { _id: \"$legs.flight.from\", legs: { $sum: 1 } } },\n  { $sort: { legs: -1, _id: 1 } },\n  { $limit: 5 }\n])"
		pipe := a{m{"$unwind": "$legs"}, m{"$group": m{"_id": "$legs.flight.from", "legs": m{"$sum": 1}}},
			m{"$sort": bson.D{{Key: "legs", Value: -1}, {Key: "_id", Value: 1}}}, m{"$limit": 5}}
		if out.Result, err = aggregate(ctx, col, pipe, "_id", "legs"); err != nil {
			return out, err
		}
		cmd = bson.D{{Key: "aggregate", Value: "bookings"}, {Key: "pipeline", Value: pipe}, {Key: "cursor", Value: m{}}}
	}
	// The query has just run, so this measures a warm run, as on the Postgres side.
	var stats bson.M
	if err := g.db.RunCommand(ctx, bson.D{{Key: "explain", Value: cmd}, {Key: "verbosity", Value: "executionStats"}}).Decode(&stats); err != nil {
		slog.Warn("no MongoDB statistics", "err", err)
	} else {
		out.Mongo = &timing{Ms: highest(stats, "executionTimeMillis", "executionTimeMillisEstimate"), Rows: highest(stats, "totalDocsExamined")}
	}
	out.SQL = g.askPostgres(ctx, q)
	out.Same = out.SQL.Error == "" && sameRows(out.Result, out.SQL.Result)
	return out, nil
}

func aggregate(ctx context.Context, col *mongo.Collection, pipe a, fields ...string) ([][]string, error) {
	cur, err := col.Aggregate(ctx, pipe)
	if err != nil {
		return nil, err
	}
	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := [][]string{}
	for _, d := range docs {
		var line []string
		for _, f := range fields {
			line = append(line, fmt.Sprint(d[f]))
		}
		out = append(out, line)
	}
	return out, nil
}

func sameRows(x, y [][]string) bool {
	return slices.EqualFunc(x, y, func(p, q []string) bool { return slices.Equal(p, q) })
}

// highest finds the largest value under any of the names. The place of the
// statistics in the explain output depends on the server version and the query.
func highest(v any, names ...string) (top float64) {
	switch x := v.(type) {
	case bson.M:
		for k, e := range x {
			if slices.Contains(names, k) {
				switch n := e.(type) {
				case int32:
					top = max(top, float64(n))
				case int64:
					top = max(top, float64(n))
				case float64:
					top = max(top, n)
				}
			}
			top = max(top, highest(e, names...))
		}
	case bson.D:
		for _, e := range x {
			top = max(top, highest(bson.M{e.Key: e.Value}, names...))
		}
	case bson.A:
		for _, e := range x {
			top = max(top, highest(e, names...))
		}
	}
	return top
}

// askPostgres puts the question where the CDC app looks and waits for the answer.
func (g *migrator) askPostgres(ctx context.Context, q ask) *sqlAnswer {
	fail := func(err error) *sqlAnswer {
		slog.Warn("no answer from Postgres", "err", err)
		return &sqlAnswer{Error: "The Postgres side did not answer. Check the Postgres CDC app in Condense."}
	}
	ctx, cancel := context.WithTimeout(ctx, g.asking.wait)
	defer cancel()
	// Listen first, then ask, so the answer cannot be missed.
	ends, err := g.adm.ListEndOffsets(ctx, controlTopic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return fail(err)
	}
	from := map[int32]kgo.Offset{}
	ends.Each(func(o kadm.ListedOffset) { from[o.Partition] = kgo.NewOffset().At(o.Offset) })
	opts, err := g.cfg.clientOpts()
	if err != nil {
		return fail(err)
	}
	cl, err := kgo.NewClient(append(opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{controlTopic: from}))...)
	if err != nil {
		return fail(err)
	}
	defer cl.Close()
	defer func() { // withdraw it, so that nobody answers it again
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		g.ctl.UpdateOne(ctx, m{"_id": "current", "ask.id": q.ID}, m{"$unset": m{"ask": ""}})
	}()
	if _, err := g.ctl.UpdateOne(ctx, m{"_id": "current", "state": stateDone}, m{"$set": m{"ask": q}}); err != nil {
		return fail(err)
	}
	for ctx.Err() == nil {
		for _, r := range cl.PollFetches(ctx).Records() {
			var s sqlAnswer
			if json.Unmarshal(r.Value, &s) == nil && s.Ask == q.ID {
				return &s
			}
		}
	}
	return fail(ctx.Err())
}
