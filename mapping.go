package main

import (
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Every write is a single atomic update whose pipeline compares source LSNs on
// the server. Replays and late events therefore change nothing, and the
// computed fields always match the arrays they are computed from.

const maxArray = 100 // legs or passengers per booking before events go to the DLQ

type m = bson.M
type a = bson.A

func lit(v any) m { return m{"$literal": v} }

func orEmpty(field string) m { return m{"$ifNull": a{"$" + field, a{}}} }

// --- booking -> bookings (root fields) ---

func bookingModel(e *event) (int64, mongo.WriteModel, error) {
	img := e.After
	if e.Op == "d" {
		img = e.Before
	}
	c := &reader{r: img, scales: e.scales}
	id := c.id("booking_id")
	set := m{}
	stale := m{"$gte": a{"$lsn", e.LSN}}
	put := func(field string, v any) {
		val := any("$$REMOVE")
		if v != nil {
			val = lit(v)
		}
		set[field] = m{"$cond": a{stale, "$" + field, val}}
	}
	if e.Op == "d" {
		// Soft delete. The marker stops late child events from reviving the
		// booking; a TTL index removes the document after 7 days.
		put("_deleted", true)
		put("deletedAt", bson.NewDateTimeFromTime(time.Now()))
	} else {
		put("bookingRef", c.str("booking_ref"))
		put("accountId", c.int("account_id"))
		put("contact", doc("email", c.str("email"), "phone", c.str("phone")))
		put("price", c.decimal("price"))
		put("updatedAt", c.time("update_ts"))
		put("_deleted", nil)
		put("deletedAt", nil)
	}
	put("lsn", e.LSN)
	set["legs"], set["passengers"] = orEmpty("legs"), orEmpty("passengers")
	return id, mongo.NewUpdateOneModel().SetFilter(m{"_id": id}).SetUpsert(true).
		SetUpdate(a{m{"$set": set}, computed()}), c.err
}

// --- booking_leg / passenger -> arrays inside bookings ---

type child struct{ array, key, sort string }

var (
	legChild = child{"legs", "legId", "legNum"}
	paxChild = child{"passengers", "passengerId", "passengerId"}
)

func (ch child) upsert(bookingID, id, lsn int64, elem bson.D) mongo.WriteModel {
	same := m{"$eq": a{"$$x." + ch.key, id}}
	skip := m{"$or": a{
		// The booking was deleted after this child event happened.
		m{"$and": a{m{"$eq": a{"$_deleted", true}}, m{"$gte": a{"$lsn", lsn}}}},
		// The array already holds this or a newer version of the element.
		m{"$anyElementTrue": a{m{"$map": m{"input": orEmpty(ch.array), "as": "x",
			"in": m{"$and": a{same, m{"$gte": a{"$$x.lsn", lsn}}}}}}}},
	}}
	others := m{"$filter": m{"input": orEmpty(ch.array), "as": "x", "cond": m{"$not": a{same}}}}
	merged := m{"$sortArray": m{
		"input":  m{"$concatArrays": a{others, a{lit(elem)}}},
		"sortBy": m{ch.sort: 1}}}
	return mongo.NewUpdateOneModel().SetUpsert(true).
		// Over the limit nothing matches, so the upsert fails on _id and the
		// event ends up in the DLQ.
		SetFilter(m{"_id": bookingID, "$or": a{
			m{fmt.Sprintf("%s.%d", ch.array, maxArray-1): m{"$exists": false}},
			m{ch.array + "." + ch.key: id}}}).
		SetUpdate(a{m{"$set": m{ch.array: m{"$cond": a{skip, orEmpty(ch.array), merged}}}}, computed()})
}

func (ch child) remove(bookingID, id, lsn int64) mongo.WriteModel {
	drop := m{"$and": a{m{"$eq": a{"$$x." + ch.key, id}}, m{"$lt": a{"$$x.lsn", lsn}}}}
	return mongo.NewUpdateOneModel().SetFilter(m{"_id": bookingID}).
		SetUpdate(a{m{"$set": m{ch.array: m{"$filter": m{
			"input": orEmpty(ch.array), "as": "x", "cond": m{"$not": a{drop}}}}}}, computed()})
}

// computed refreshes counts, origin (first leg) and destination (last outbound leg).
func computed() m {
	outbound := m{"$filter": m{"input": orEmpty("legs"), "as": "x",
		"cond": m{"$ne": a{"$$x.isReturning", true}}}}
	return m{"$set": m{
		"legCount":    m{"$size": orEmpty("legs")},
		"paxCount":    m{"$size": orEmpty("passengers")},
		"origin":      m{"$let": m{"vars": m{"l": m{"$first": orEmpty("legs")}}, "in": "$$l.flight.from"}},
		"destination": m{"$let": m{"vars": m{"l": m{"$last": outbound}}, "in": "$$l.flight.to"}},
	}}
}

type legRow struct {
	bookingID, legID, flightID int64
	elem                       bson.D // without flight; added after the lookup
}

func readLeg(r row, lsn int64) (legRow, error) {
	c := &reader{r: r}
	l := legRow{bookingID: c.id("booking_id"), legID: c.id("booking_leg_id"), flightID: c.id("flight_id")}
	l.elem = doc("legId", l.legID, "legNum", c.int("leg_num"), "isReturning", c.bool("is_returning"),
		"updatedAt", c.time("update_ts"), "lsn", lsn)
	return l, c.err
}

func readPassenger(r row, lsn int64) (bookingID, id int64, elem bson.D, err error) {
	c := &reader{r: r}
	bookingID, id = c.id("booking_id"), c.id("passenger_id")
	// passenger.booking_ref only repeats booking.booking_ref, so it is dropped.
	elem = doc("passengerId", id, "no", c.int("passenger_no"), "firstName", c.str("first_name"),
		"lastName", c.str("last_name"), "age", c.int("age"), "accountId", c.int("account_id"),
		"updatedAt", c.time("update_ts"), "lsn", lsn)
	return bookingID, id, elem, c.err
}

// childIDs reads just the ids, which is all a delete needs.
func childIDs(r row, idCol string) (bookingID, id int64, err error) {
	c := &reader{r: r}
	bookingID, id = c.id("booking_id"), c.id(idCol)
	return bookingID, id, c.err
}

// --- flight -> flights, plus the summary copied into legs ---

func readFlight(r row, lsn int64) (id int64, full, summary bson.D, err error) {
	c := &reader{r: r}
	id = c.id("flight_id")
	no, from, to := c.str("flight_no"), c.char("departure_airport"), c.char("arrival_airport")
	dep := c.time("scheduled_departure")
	summary = doc("flightId", id, "flightNo", no, "from", from, "to", to, "schedDep", dep)
	full = doc("_id", id, "flightNo", no, "from", from, "to", to, "schedDep", dep,
		"schedArr", c.time("scheduled_arrival"), "status", c.str("status"),
		"aircraft", c.char("aircraft_code"), "actualDep", c.time("actual_departure"),
		"actualArr", c.time("actual_arrival"), "updatedAt", c.time("update_ts"), "lsn", lsn)
	return id, full, summary, c.err
}

func flightUpsert(id, lsn int64, full bson.D) mongo.WriteModel {
	return mongo.NewUpdateOneModel().SetFilter(m{"_id": id}).SetUpsert(true).
		SetUpdate(a{m{"$replaceWith": m{"$cond": a{m{"$gte": a{"$lsn", lsn}}, "$$ROOT", lit(full)}}}})
}

func flightDelete(id, lsn int64) mongo.WriteModel {
	return mongo.NewDeleteOneModel().SetFilter(m{"_id": id, "lsn": m{"$lt": lsn}})
}

// backfill completes legs that arrived before their flight.
func backfill(flightID int64, summary bson.D) mongo.WriteModel {
	waiting := m{"$and": a{m{"$eq": a{"$$x.flight.flightId", flightID}}, m{"$eq": a{"$$x.flightPending", true}}}}
	done := m{"$mergeObjects": a{
		m{"$unsetField": m{"field": "flightPending", "input": "$$x"}}, m{"flight": lit(summary)}}}
	return mongo.NewUpdateManyModel().
		SetFilter(m{"legs": m{"$elemMatch": m{"flight.flightId": flightID, "flightPending": true}}}).
		SetUpdate(a{m{"$set": m{"legs": m{"$map": m{"input": "$legs", "as": "x",
			"in": m{"$cond": a{waiting, done, "$$x"}}}}}}, computed()})
}
