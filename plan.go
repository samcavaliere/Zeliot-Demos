package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// plan says what one run migrates. It is worked out from Kafka before anything
// is wiped, so a run that cannot succeed never touches the data.
type plan struct {
	Size       int              `bson:"_id"` // bookings to migrate, 0 = all
	Sig        string           `bson:"sig"` // Kafka end offsets the plan was made from
	MaxBooking int64            `bson:"maxBooking"`
	Flights    []int64          `bson:"flights"` // flights the sample needs; empty when Size is 0
	Rows       map[string]int64 `bson:"rows"`    // source rows per table
}

func tableOf(topic string) string { return topic[strings.LastIndexByte(topic, '.')+1:] }

// recordID reads the id from the Debezium key, which is much cheaper than
// parsing the whole event: booking_id for bookings, legs and passengers,
// flight_id for flights. It returns -1 if the key does not hold it.
func recordID(r *kgo.Record) int64 {
	col := "booking_id"
	if tableOf(r.Topic) == "flight" {
		col = "flight_id"
	}
	var k struct {
		Payload map[string]json.RawMessage `json:"payload"`
	}
	var flat map[string]json.RawMessage
	if json.Unmarshal(r.Key, &k) == nil && k.Payload != nil {
		flat = k.Payload
	} else if json.Unmarshal(r.Key, &flat) != nil {
		return -1
	}
	id, err := strconv.ParseInt(string(flat[col]), 10, 64)
	if err != nil {
		return -1
	}
	return id
}

// filter returns the sample test for the processor, or nil for a full run.
// Records without a readable key pass, so the processor can judge them.
func (p *plan) filter() func(string, int64) bool {
	if p == nil || p.Size == 0 {
		return nil
	}
	flights := make(map[int64]bool, len(p.Flights))
	for _, id := range p.Flights {
		flights[id] = true
	}
	return func(table string, id int64) bool {
		if id < 0 {
			return true
		}
		if table == "flight" {
			return flights[id]
		}
		return id <= p.MaxBooking
	}
}

// offsets returns start and end offsets, and refuses topics that no longer hold everything.
func (g *migrator) offsets(ctx context.Context) (start, end kadm.ListedOffsets, err error) {
	if start, err = g.adm.ListStartOffsets(ctx, g.cfg.topics()...); err == nil {
		err = start.Error()
	}
	if err == nil {
		if end, err = g.adm.ListEndOffsets(ctx, g.cfg.topics()...); err == nil {
			err = end.Error()
		}
	}
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read the Kafka topics: %w", err)
	}
	for _, t := range g.cfg.topics() {
		var gone, held int64
		for p, o := range end[t] {
			s := start[t][p].Offset
			gone += s
			held += o.Offset - s
		}
		if held == 0 {
			return nil, nil, preflight{fmt.Errorf("Kafka holds no %s events, so there is nothing to replay", tableOf(t))}
		}
		if gone > 0 {
			return nil, nil, preflight{fmt.Errorf("Kafka has already expired %d %s events; send the source data again first", gone, tableOf(t))}
		}
	}
	return start, end, nil
}

func signature(end kadm.ListedOffsets) string {
	var s []string
	end.Each(func(o kadm.ListedOffset) {
		s = append(s, fmt.Sprintf("%s/%d=%d", tableOf(o.Topic), o.Partition, o.Offset))
	})
	sort.Strings(s)
	return strings.Join(s, " ")
}

// makePlan reads the events once to count source rows and pick the sample.
// The result is stored, so later runs of the same size start at once.
func (g *migrator) makePlan(ctx context.Context, size int, start, end kadm.ListedOffsets) (*plan, error) {
	sig := signature(end)
	var old plan
	err := g.plans.FindOne(ctx, m{"_id": size, "sig": sig}).Decode(&old)
	if err == nil {
		return &old, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return nil, err
	}

	type item struct {
		lsn, booking, flight int64
		gone                 bool
	}
	state := map[string]map[int64]item{}
	for _, t := range tables {
		state[t] = map[int64]item{}
	}
	bad := 0
	see := func(r *kgo.Record) {
		if len(r.Value) == 0 {
			return
		}
		e, err := parseEvent(r.Value)
		if err != nil {
			bad++
			return // the transform rejects it too
		}
		img := e.After
		if e.Op == "d" {
			img = e.Before
		}
		c := &reader{r: img}
		it := item{lsn: e.LSN, gone: e.Op == "d"}
		var id int64
		switch e.Table {
		case "flight":
			id = c.id("flight_id")
		case "booking":
			id = c.id("booking_id")
			it.booking = id
		case "booking_leg":
			id = c.id("booking_leg_id")
			it.booking = c.id("booking_id")
			if !it.gone {
				it.flight = c.id("flight_id")
			}
		case "passenger":
			id = c.id("passenger_id")
			it.booking = c.id("booking_id")
		default:
			return
		}
		if c.err != nil {
			bad++
			return
		}
		if had, ok := state[e.Table][id]; !ok || it.lsn >= had.lsn {
			state[e.Table][id] = it
		}
	}
	topics := g.cfg.topics()
	if size > 0 { // the legs name the flights, so the big flight topic can be skipped
		topics = nil
		for _, t := range tables[:3] {
			topics = append(topics, g.cfg.prefix+t)
		}
	}
	if err := g.scan(ctx, topics, start, end, see); err != nil {
		return nil, err
	}

	p := &plan{Size: size, Sig: sig, Rows: map[string]int64{}}
	var ids []int64
	for id, it := range state["booking"] {
		if !it.gone {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, preflight{errors.New("Kafka holds no readable booking events.")}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if size > 0 && size < len(ids) {
		ids = ids[:size]
	}
	p.MaxBooking = ids[len(ids)-1]
	flights := map[int64]bool{}
	for _, t := range tables[:3] {
		for _, it := range state[t] {
			if it.gone || (size > 0 && it.booking > p.MaxBooking) {
				continue
			}
			p.Rows[t]++
			if t == "booking_leg" {
				flights[it.flight] = true
			}
		}
	}
	if size > 0 {
		for id := range flights {
			p.Flights = append(p.Flights, id)
		}
		p.Rows["flight"] = int64(len(flights))
	} else {
		for _, it := range state["flight"] {
			if !it.gone {
				p.Rows["flight"]++
			}
		}
	}
	slog.Info("plan ready", "size", size, "rows", p.Rows, "unreadable", bad)
	_, err = g.plans.ReplaceOne(ctx, m{"_id": size}, p, options.Replace().SetUpsert(true))
	return p, err
}

// scan reads the given topics from start to end without a consumer group.
// Fetch sizes are capped to keep memory low next to the running transform.
func (g *migrator) scan(ctx context.Context, topics []string, start, end kadm.ListedOffsets, see func(*kgo.Record)) error {
	from := map[string]map[int32]kgo.Offset{}
	left := map[string]map[int32]int64{}
	open := 0
	for _, t := range topics {
		from[t], left[t] = map[int32]kgo.Offset{}, map[int32]int64{}
		for p, o := range end[t] {
			if s := start[t][p].Offset; o.Offset > s {
				from[t][p], left[t][p] = kgo.NewOffset().At(s), o.Offset
				open++
			}
		}
	}
	opts, err := g.cfg.clientOpts()
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(append(opts, kgo.ConsumePartitions(from),
		kgo.FetchMaxBytes(4<<20), kgo.FetchMaxPartitionBytes(512<<10), kgo.MaxConcurrentFetches(1))...)
	if err != nil {
		return err
	}
	defer cl.Close()
	for open > 0 {
		pc, cancel := context.WithTimeout(ctx, 45*time.Second)
		fs := cl.PollRecords(pc, 5000)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		recs := fs.Records()
		if len(recs) == 0 {
			return fmt.Errorf("stopped receiving events from Kafka: %w", errors.Join(fs.Err(), pc.Err()))
		}
		for _, r := range recs {
			stop, ok := left[r.Topic][r.Partition]
			if !ok || r.Offset >= stop {
				continue
			}
			see(r)
			if r.Offset == stop-1 {
				delete(left[r.Topic], r.Partition)
				cl.PauseFetchPartitions(map[string][]int32{r.Topic: {r.Partition}})
				open--
			}
		}
	}
	return nil
}

// verdict compares MongoDB with the source row counts after a run.
type verdict struct {
	Rows    map[string]int64 `bson:"rows" json:"rows"`
	Pending int64            `bson:"pending" json:"pending"` // bookings with a leg still missing its flight
	Match   bool             `bson:"match" json:"match"`
}

func (g *migrator) verify(ctx context.Context, want map[string]int64) (*verdict, error) {
	cur, err := g.db.Collection("bookings").Aggregate(ctx, bson.A{
		m{"$match": m{"_deleted": m{"$ne": true}}},
		m{"$group": m{"_id": nil, "booking": m{"$sum": 1}, "booking_leg": m{"$sum": "$legCount"},
			"passenger": m{"$sum": "$paxCount"},
			"pending":   m{"$sum": m{"$cond": a{m{"$in": a{true, m{"$ifNull": a{"$legs.flightPending", a{}}}}}, 1, 0}}}}}})
	if err != nil {
		return nil, err
	}
	var out []struct {
		Booking   int64 `bson:"booking"`
		Leg       int64 `bson:"booking_leg"`
		Passenger int64 `bson:"passenger"`
		Pending   int64 `bson:"pending"`
	}
	if err := cur.All(ctx, &out); err != nil {
		return nil, err
	}
	v := &verdict{Rows: map[string]int64{}}
	if len(out) > 0 {
		v.Rows["booking"], v.Rows["booking_leg"], v.Rows["passenger"], v.Pending = out[0].Booking, out[0].Leg, out[0].Passenger, out[0].Pending
	}
	if v.Rows["flight"], err = g.db.Collection("flights").CountDocuments(ctx, m{}); err != nil {
		return nil, err
	}
	v.Match = v.Pending == 0
	for _, t := range tables {
		v.Match = v.Match && v.Rows[t] == want[t]
	}
	return v, nil
}
