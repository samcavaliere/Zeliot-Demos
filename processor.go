package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	maxEventBytes = 1 << 20 // larger events go to the DLQ
	maxTries      = 6       // then the process exits without committing offsets
)

type op struct {
	id    int64
	model mongo.WriteModel
	rec   *kgo.Record
}

type processor struct {
	bookings, flights *mongo.Collection
	cache             *lru.Cache[int64, bson.D] // flightId -> summary
	dlq               func(context.Context, *kgo.Record, error) error
	written, rejected *atomic.Int64
	rows              map[string]*atomic.Int64          // events handled per table
	minLSN            int64                             // older events belong to earlier runs
	keep              func(table string, id int64) bool // nil keeps everything
	idle              func() bool                       // true once a run is finished and correct
}

func newProcessor(db *mongo.Database, dlq func(context.Context, *kgo.Record, error) error) *processor {
	cache, _ := lru.New[int64, bson.D](100_000)
	o := options.Collection().SetWriteConcern(writeconcern.Majority())
	p := &processor{bookings: db.Collection("bookings", o), flights: db.Collection("flights", o), cache: cache, dlq: dlq,
		rows: map[string]*atomic.Int64{}, written: new(atomic.Int64), rejected: new(atomic.Int64)}
	for _, t := range tables {
		p.rows[t] = new(atomic.Int64)
	}
	return p
}

func (p *processor) ensureIndexes(ctx context.Context) error {
	ix := func(keys bson.D, o *options.IndexOptionsBuilder) mongo.IndexModel {
		return mongo.IndexModel{Keys: keys, Options: o}
	}
	_, err := p.bookings.Indexes().CreateMany(ctx, []mongo.IndexModel{
		// Partial, because stubs created by early child events have no bookingRef yet.
		ix(bson.D{{Key: "bookingRef", Value: 1}}, options.Index().SetUnique(true).
			SetPartialFilterExpression(m{"bookingRef": m{"$type": "string"}})),
		ix(bson.D{{Key: "accountId", Value: 1}, {Key: "updatedAt", Value: -1}}, nil),
		ix(bson.D{{Key: "legs.flight.flightId", Value: 1}}, nil),
		ix(bson.D{{Key: "deletedAt", Value: 1}}, options.Index().SetExpireAfterSeconds(7*24*3600).
			SetPartialFilterExpression(m{"_deleted": true})),
	})
	if err != nil {
		return err
	}
	_, err = p.flights.Indexes().CreateOne(ctx, ix(bson.D{{Key: "from", Value: 1}, {Key: "schedDep", Value: 1}}, nil))
	return err
}

type pendingLeg struct {
	legRow
	lsn int64
	rec *kgo.Record
	del bool
}

// process writes one polled batch. A nil return means every record is either
// in MongoDB or in the DLQ, so the caller may commit the offsets.
func (p *processor) process(ctx context.Context, recs []*kgo.Record) error {
	var flights, bookings, pax []op
	var legs []pendingLeg
	latest := map[int64]bson.D{} // flightId -> summary, nil if deleted
	handled := map[string]int64{}

	for _, r := range recs {
		if len(r.Value) == 0 {
			continue // tombstone
		}
		if p.keep != nil && !p.keep(tableOf(r.Topic), recordID(r)) {
			continue // outside the demo sample
		}
		stale := false
		err := func() error {
			if len(r.Value) > maxEventBytes {
				return fmt.Errorf("event is %d bytes, limit is %d", len(r.Value), maxEventBytes)
			}
			e, err := parseEvent(r.Value)
			if err != nil {
				return err
			}
			// Snapshot rows after a finished run were asked for by another target
			// that reads the same topics. Live changes still count.
			if e.LSN < p.minLSN || e.Op == "r" && p.idle != nil && p.idle() {
				stale = true
				return nil
			}
			switch e.Table {
			case "flight":
				if e.Op == "d" {
					c := &reader{r: e.Before}
					id := c.id("flight_id")
					if c.err != nil {
						return c.err
					}
					flights = append(flights, op{id, flightDelete(id, e.LSN), r})
					latest[id] = nil
					return nil
				}
				id, full, sum, err := readFlight(e.After, e.LSN)
				if err != nil {
					return err
				}
				flights = append(flights, op{id, flightUpsert(id, e.LSN, full), r})
				latest[id] = sum
			case "booking":
				id, model, err := bookingModel(e)
				if err != nil {
					return err
				}
				bookings = append(bookings, op{id, model, r})
			case "booking_leg":
				if e.Op == "d" {
					b, id, err := childIDs(e.Before, "booking_leg_id")
					if err != nil {
						return err
					}
					legs = append(legs, pendingLeg{legRow{bookingID: b, legID: id}, e.LSN, r, true})
					return nil
				}
				l, err := readLeg(e.After, e.LSN)
				if err != nil {
					return err
				}
				if b, id, err := childIDs(e.Before, "booking_leg_id"); err == nil && b != l.bookingID {
					legs = append(legs, pendingLeg{legRow{bookingID: b, legID: id}, e.LSN, r, true})
				}
				legs = append(legs, pendingLeg{l, e.LSN, r, false})
			case "passenger":
				if e.Op == "d" {
					b, id, err := childIDs(e.Before, "passenger_id")
					if err != nil {
						return err
					}
					pax = append(pax, op{b, paxChild.remove(b, id, e.LSN), r})
					return nil
				}
				b, id, elem, err := readPassenger(e.After, e.LSN)
				if err != nil {
					return err
				}
				if old, _, err := childIDs(e.Before, "passenger_id"); err == nil && old != b {
					pax = append(pax, op{old, paxChild.remove(old, id, e.LSN), r})
				}
				pax = append(pax, op{b, paxChild.upsert(b, id, e.LSN, elem), r})
			default:
				return fmt.Errorf("unexpected table %q", e.Table)
			}
			return nil
		}()
		if !stale {
			handled[tableOf(r.Topic)]++
		}
		if err != nil {
			if err := p.reject(ctx, r, err); err != nil {
				return err
			}
		}
	}

	// Flights first, so that legs in the same batch find them.
	if err := p.write(ctx, p.flights, flights); err != nil {
		return err
	}
	var fill []op
	for id, sum := range latest {
		if sum == nil {
			p.cache.Remove(id)
			continue
		}
		p.cache.Add(id, sum)
	}
	// One query finds the flights that legs are waiting for, instead of one
	// update per flight. The free Atlas tier allows about 100 operations a second.
	waiting, err := p.waitingFlights(ctx, latest)
	if err != nil {
		return err
	}
	for _, id := range waiting {
		fill = append(fill, op{id, backfill(id, latest[id]), nil})
	}
	if err := p.write(ctx, p.bookings, fill); err != nil {
		return err
	}
	if err := p.write(ctx, p.bookings, bookings); err != nil {
		return err
	}
	if err := p.writeLegs(ctx, legs); err != nil {
		return err
	}
	if err := p.write(ctx, p.bookings, pax); err != nil {
		return err
	}
	for t, n := range handled {
		if c := p.rows[t]; c != nil {
			c.Add(n)
		}
	}
	return nil
}

// waitingFlights returns which of the given flights have legs marked flightPending.
func (p *processor) waitingFlights(ctx context.Context, flights map[int64]bson.D) ([]int64, error) {
	var ids, out []int64
	for id, sum := range flights {
		if sum != nil {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	err := retry(ctx, func() error {
		out = nil
		cur, err := p.bookings.Find(ctx,
			m{"legs": m{"$elemMatch": m{"flight.flightId": m{"$in": ids}, "flightPending": true}}},
			options.Find().SetProjection(m{"legs.flight.flightId": 1, "legs.flightPending": 1}))
		if err != nil {
			return err
		}
		var docs []struct {
			Legs []struct {
				Flight struct {
					FlightID int64 `bson:"flightId"`
				}
				FlightPending bool `bson:"flightPending"`
			}
		}
		if err := cur.All(ctx, &docs); err != nil {
			return err
		}
		seen := map[int64]bool{}
		for _, d := range docs {
			for _, l := range d.Legs {
				if id := l.Flight.FlightID; l.FlightPending && flights[id] != nil && !seen[id] {
					seen[id] = true
					out = append(out, id)
				}
			}
		}
		return nil
	})
	return out, err
}

func (p *processor) writeLegs(ctx context.Context, legs []pendingLeg) error {
	want := map[int64]bool{}
	for _, l := range legs {
		if !l.del {
			want[l.flightID] = true
		}
	}
	found, err := p.lookup(ctx, want)
	if err != nil {
		return err
	}
	var ops []op
	missing := map[int64]bool{}
	for _, l := range legs {
		if l.del {
			ops = append(ops, op{l.bookingID, legChild.remove(l.bookingID, l.legID, l.lsn), l.rec})
			continue
		}
		if sum, ok := found[l.flightID]; ok {
			l.elem = append(l.elem, bson.E{Key: "flight", Value: sum})
		} else {
			missing[l.flightID] = true
			l.elem = append(l.elem, bson.E{Key: "flight", Value: doc("flightId", l.flightID)},
				bson.E{Key: "flightPending", Value: true})
		}
		ops = append(ops, op{l.bookingID, legChild.upsert(l.bookingID, l.legID, l.lsn, l.elem), l.rec})
	}
	if err := p.write(ctx, p.bookings, ops); err != nil {
		return err
	}
	// Another pod may have stored the flight between our lookup and our write,
	// too early for its backfill to see these legs. Look once more.
	late, err := p.lookup(ctx, missing)
	if err != nil {
		return err
	}
	var fill []op
	for id, sum := range late {
		fill = append(fill, op{id, backfill(id, sum), nil})
	}
	return p.write(ctx, p.bookings, fill)
}

// lookup returns flight summaries from the cache, then from MongoDB in one query.
func (p *processor) lookup(ctx context.Context, ids map[int64]bool) (map[int64]bson.D, error) {
	out := map[int64]bson.D{}
	var miss []int64
	for id := range ids {
		if s, ok := p.cache.Get(id); ok {
			out[id] = s
		} else {
			miss = append(miss, id)
		}
	}
	if len(miss) == 0 {
		return out, nil
	}
	return out, retry(ctx, func() error {
		cur, err := p.flights.Find(ctx, m{"_id": m{"$in": miss}},
			options.Find().SetProjection(m{"flightNo": 1, "from": 1, "to": 1, "schedDep": 1}))
		if err != nil {
			return err
		}
		var docs []bson.D
		if err := cur.All(ctx, &docs); err != nil {
			return err
		}
		for _, d := range docs {
			sum, id := bson.D{}, int64(0)
			for _, f := range d {
				if f.Key == "_id" {
					id = f.Value.(int64)
					f.Key = "flightId"
				}
				sum = append(sum, f)
			}
			p.cache.Add(id, sum)
			out[id] = sum
		}
		return nil
	})
}

// write runs ops as unordered bulks. Ops for the same document go into
// successive bulks, so they are applied in order.
func (p *processor) write(ctx context.Context, coll *mongo.Collection, ops []op) error {
	for len(ops) > 0 {
		var now, later []op
		seen := map[int64]bool{}
		for _, o := range ops {
			if seen[o.id] {
				later = append(later, o)
			} else {
				seen[o.id] = true
				now = append(now, o)
			}
		}
		if err := p.bulk(ctx, coll, now); err != nil {
			return err
		}
		ops = later
	}
	return nil
}

// Server errors that say nothing about the event itself. 8000 is Atlas's own
// code, for example when the free tier's storage quota is used up.
var transient = map[int]bool{91: true, 112: true, 189: true, 8000: true, 10107: true, 11600: true, 11602: true, 13435: true, 13436: true}

func (p *processor) bulk(ctx context.Context, coll *mongo.Collection, ops []op) error {
	total := len(ops)
	var dup map[*kgo.Record]error
	err := retry(ctx, func() error {
		models := make([]mongo.WriteModel, len(ops))
		for i, o := range ops {
			models[i] = o.model
		}
		_, err := coll.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
		var be mongo.BulkWriteException
		if !errors.As(err, &be) || be.WriteConcernError != nil || len(be.WriteErrors) == 0 {
			return err // success, or the whole call failed; all ops are safe to repeat
		}
		dup = map[*kgo.Record]error{}
		var again []op
		var last error
		for _, we := range be.WriteErrors {
			o := ops[we.Index]
			switch {
			case transient[we.Code]:
				again, last = append(again, o), we
			case we.Code == 11000 && strings.Contains(we.Message, "index: _id_"):
				// Either two pods created the same booking at once, or an array is full.
				again = append(again, o)
				dup[o.rec] = fmt.Errorf("array limit of %d reached: %s", maxArray, we.Message)
			case o.rec == nil:
				return we
			default:
				if err := p.reject(ctx, o.rec, we); err != nil {
					return err
				}
				total--
			}
		}
		ops = again
		if last != nil {
			return last
		}
		if len(again) > 0 {
			return errDuplicate
		}
		return nil
	})
	if errors.Is(err, errDuplicate) {
		for _, o := range ops {
			if err := p.reject(ctx, o.rec, dup[o.rec]); err != nil {
				return err
			}
			total--
		}
		err = nil
	}
	if err == nil {
		p.written.Add(int64(total))
	}
	return err
}

var errDuplicate = errors.New("duplicate _id")

func retry(ctx context.Context, f func() error) error {
	wait := 50 * time.Millisecond
	for try := 1; ; try++ {
		err := f()
		if err == nil || ctx.Err() != nil {
			return err
		}
		// A creation race is settled by the first retry or two.
		if try == maxTries || (errors.Is(err, errDuplicate) && try == 3) {
			return err
		}
		if !errors.Is(err, errDuplicate) {
			slog.Warn("mongo call failed, retrying", "try", try, "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait *= 4
	}
}

func (p *processor) reject(ctx context.Context, r *kgo.Record, cause error) error {
	slog.Error("event sent to DLQ", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", cause)
	p.rejected.Add(1)
	if err := p.dlq(ctx, r, cause); err != nil {
		return fmt.Errorf("DLQ write failed: %w", err)
	}
	return nil
}

// dlqRecord wraps a rejected event with where it came from and why it failed.
func dlqRecord(topic string, r *kgo.Record, cause error) *kgo.Record {
	text := func(b []byte) (string, string) {
		if utf8.Valid(b) {
			return string(b), "utf8"
		}
		return base64.StdEncoding.EncodeToString(b), "base64"
	}
	raw := r.Value
	truncated := len(raw) > maxEventBytes/2
	if truncated {
		raw = raw[:maxEventBytes/2] // keeps the DLQ message under the broker's size limit
	}
	val, enc := text(raw)
	key, _ := text(r.Key)
	body, _ := json.Marshal(map[string]any{
		"sourceTopic": r.Topic, "partition": r.Partition, "offset": r.Offset, "error": cause.Error(),
		"failedAt": time.Now().UTC().Format(time.RFC3339), "key": key,
		"payload": val, "payloadEncoding": enc, "payloadTruncated": truncated,
	})
	return &kgo.Record{Topic: topic, Key: r.Key, Value: body,
		Headers: []kgo.RecordHeader{{Key: "error", Value: []byte(cause.Error())}}}
}
