package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// controlTopic carries the source side's answers. The bridge accepts it because
// of its "pgair." prefix.
const controlTopic = "pgair.control"

// plan is the source side's answer to a request: what Postgres holds right now.
// It arrives before anything is wiped, so a run that cannot start touches nothing.
type plan struct {
	Request    string           `bson:"_id" json:"request"`
	Error      string           `bson:"-" json:"error"`
	LSN        int64            `bson:"lsn" json:"lsn"`               // events before this log position belong to earlier runs
	MaxBooking int64            `bson:"maxBooking" json:"maxBooking"` // 0 = all bookings
	Flights    []int64          `bson:"flights" json:"flights"`       // flights a sample needs
	Rows       map[string]int64 `bson:"rows" json:"rows"`             // source rows per table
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
	if p == nil || p.MaxBooking == 0 {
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

// waitPlan waits for the source side to answer the request.
func (g *migrator) waitPlan(ctx context.Context, request string) (*plan, error) {
	opts, err := g.cfg.clientOpts()
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(append(opts, kgo.ConsumeTopics(controlTopic), kgo.AllowAutoTopicCreation(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxBytes(4<<20), kgo.MaxConcurrentFetches(1),
		kgo.MetadataMinAge(time.Second), kgo.MetadataMaxAge(3*time.Second))...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, g.planWait)
	defer cancel()
	for ctx.Err() == nil {
		for _, r := range cl.PollFetches(ctx).Records() {
			p := &plan{}
			if json.Unmarshal(r.Value, p) != nil || p.Request != request {
				continue
			}
			if p.Error != "" {
				return nil, preflight{errors.New(p.Error)}
			}
			for _, t := range tables {
				if p.Rows[t] <= 0 {
					return nil, preflight{fmt.Errorf("Postgres has no %s rows to migrate.", t)}
				}
			}
			slog.Info("source answered", "rows", p.Rows)
			return p, nil
		}
	}
	return nil, preflight{errors.New("The Postgres side did not answer. Check that pgair-vm and the bridge are running.")}
}

// skipOld makes the group start after everything that is in Kafka now.
func (g *migrator) skipOld(ctx context.Context, group string) error {
	ends, err := g.adm.ListEndOffsets(ctx, g.cfg.topics()...)
	if err != nil {
		return err
	}
	at := kadm.Offsets{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err == nil { // a missing topic has nothing to skip
			at.AddOffset(o.Topic, o.Partition, o.Offset, -1)
		}
	})
	if len(at) == 0 {
		return nil
	}
	return g.adm.CommitAllOffsets(ctx, group, at)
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
