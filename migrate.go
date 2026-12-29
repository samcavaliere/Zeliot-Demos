package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Every replica of this app runs the same code. They coordinate through one
// record in MongoDB: the replica that gets the Migrate click plans the run,
// waits until all replicas have stopped writing, wipes the two collections, and
// starts the run. Each run reads Kafka in a new consumer group, because Kafka
// does not reset the offsets of a group that is in use.

const (
	statePreparing = "preparing" // planning; the previous data is still there
	stateWiping    = "wiping"
	stateRunning   = "running"
	stateDone      = "done" // still following live changes
	staleAfter     = 2 * time.Minute
)

type control struct {
	ID         string           `bson:"_id"`
	State      string           `bson:"state"`
	Prev       string           `bson:"prev"` // state to return to if planning fails
	Claim      string           `bson:"claim"`
	Run        int64            `bson:"run"`
	Group      string           `bson:"group"`
	Size       int              `bson:"size"`
	Rows       map[string]int64 `bson:"rows"`
	Ends       []endOffset      `bson:"ends"`
	StartedAt  *time.Time       `bson:"startedAt"`
	FinishedAt *time.Time       `bson:"finishedAt"`
	UpdatedAt  time.Time        `bson:"updatedAt"`
	Verdict    *verdict         `bson:"verdict"`
	Error      string           `bson:"error"`
}

type endOffset struct {
	Topic     string `bson:"t"`
	Partition int32  `bson:"p"`
	Offset    int64  `bson:"o"`
}

func (c *control) busy() bool {
	return (c.State == statePreparing || c.State == stateWiping) && time.Since(c.UpdatedAt) < staleAfter
}

// podDoc is what each replica reports every two seconds.
type podDoc struct {
	ID       string           `bson:"_id"`
	Run      int64            `bson:"run"`
	Stopped  bool             `bson:"stopped"` // has no consumer running
	Seen     time.Time        `bson:"seen"`
	Rows     map[string]int64 `bson:"rows"`
	Rejected int64            `bson:"rejected"`
	Error    string           `bson:"error"`
}

type migrator struct {
	cfg                   config
	db                    *mongo.Database
	ctl, pods, plans      *mongo.Collection
	adm                   *kadm.Client
	pod                   string
	onRun                 func(group string, startedAt time.Time)
	mu                    sync.Mutex
	cur                   *control   // last control record read; nil until the first read
	proc                  *processor // counters of the current run
	run                   int64
	stopped               bool
	lastErr               string
	view                  viewCache
	kafka                 kafkaInfo
	login                 sync.Mutex
	work                  sync.WaitGroup
	pollEvery, watchEvery time.Duration
}

func newMigrator(c config, db *mongo.Database, kc *kgo.Client) *migrator {
	host, _ := os.Hostname()
	return &migrator{cfg: c, db: db, ctl: db.Collection("migration_control"), pods: db.Collection("migration_pods"),
		plans: db.Collection("migration_plans"), adm: kadm.NewClient(kc), pod: host + "-" + rand.Text()[:6],
		stopped: true, onRun: func(string, time.Time) {}, pollEvery: time.Second, watchEvery: 2 * time.Second}
}

func (g *migrator) read(ctx context.Context) (*control, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c := &control{ID: "current"}
	err := g.ctl.FindOne(ctx, m{"_id": "current"}).Decode(c)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return c, nil // never migrated from the dashboard: run 0, the configured group
	}
	return c, err
}

// supervise keeps the right consumer running until ctx ends.
func (g *migrator) supervise(ctx context.Context) {
	defer g.work.Wait()
	g.work.Add(2)
	go func() { defer g.work.Done(); g.every(ctx, 2*time.Second, g.report) }()
	go func() { defer g.work.Done(); g.every(ctx, g.watchEvery, g.checkDone) }()

	stop := func() {}
	defer func() { stop() }()
	active := int64(-1)
	g.every(ctx, g.pollEvery, func(ctx context.Context) error {
		c, err := g.read(ctx)
		if err != nil {
			g.setErr("cannot read the control record from MongoDB")
			return err
		}
		g.mu.Lock()
		g.cur = c
		g.mu.Unlock()
		if c.State == stateWiping {
			stop()
			stop, active = func() {}, -1
			g.mu.Lock()
			g.run, g.stopped, g.proc = c.Run, true, nil
			g.mu.Unlock()
			return nil
		}
		if active == c.Run {
			return nil
		}
		if c.Run > 0 && c.StartedAt == nil {
			return nil // a wipe was cut off; Migrate has to be pressed again
		}
		keep, group := (*plan)(nil), g.cfg.group
		if c.Run > 0 {
			group = c.Group
			if c.Size > 0 {
				keep = new(plan)
				if err := g.plans.FindOne(ctx, m{"_id": c.Size}).Decode(keep); err != nil {
					return fmt.Errorf("reading the plan: %w", err)
				}
			}
			g.onRun(group, *c.StartedAt)
		}
		stop()
		stop, active = g.start(ctx, c.Run, group, keep), c.Run
		return nil
	})
}

// start runs the consumer and restarts it after errors, so the page stays up.
func (g *migrator) start(ctx context.Context, run int64, group string, p *plan) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	first := newProcessor(g.db, nil) // holds the counters across consumer restarts
	g.mu.Lock()
	g.run, g.stopped, g.proc, g.lastErr = run, false, first, ""
	g.mu.Unlock()
	keep := p.filter()
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			err := consume(ctx, g.cfg, group, g.db, func(q *processor) {
				q.keep, q.rows, q.rejected = keep, first.rows, first.rejected
			})
			if err == nil || ctx.Err() != nil {
				return
			}
			slog.Error("transform stopped, restarting in 5 s", "err", err)
			g.setErr("the transform stopped and is restarting; the Condense log has the reason")
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (g *migrator) setErr(s string) { g.mu.Lock(); g.lastErr = s; g.mu.Unlock() }

func (g *migrator) every(ctx context.Context, d time.Duration, f func(context.Context) error) {
	t := time.NewTicker(d)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := f(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("dashboard task failed, trying again", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
}

func (g *migrator) report(ctx context.Context) error {
	g.mu.Lock()
	d := podDoc{ID: g.pod, Run: g.run, Stopped: g.stopped, Seen: time.Now(), Rows: map[string]int64{}, Error: g.lastErr}
	if g.proc != nil {
		for t, n := range g.proc.rows {
			d.Rows[t] = n.Load()
		}
		d.Rejected = g.proc.rejected.Load()
	}
	g.mu.Unlock()
	_, err := g.pods.ReplaceOne(ctx, m{"_id": g.pod}, d, options.Replace().SetUpsert(true))
	return err
}

// checkDone ends the run once the group has committed everything that was in
// Kafka when the run started, then compares MongoDB with the source.
func (g *migrator) checkDone(ctx context.Context) error {
	g.mu.Lock()
	c := g.cur
	g.mu.Unlock()
	if c == nil || c.State != stateRunning || c.Group == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	got, err := g.adm.FetchOffsets(ctx, c.Group)
	if err != nil {
		return err
	}
	for _, e := range c.Ends {
		if o, ok := got.Lookup(e.Topic, e.Partition); !ok || o.Err != nil || o.At < e.Offset {
			return nil
		}
	}
	now := time.Now()
	v, err := g.verify(ctx, c.Rows)
	if err != nil {
		return err
	}
	_, err = g.ctl.UpdateOne(ctx, m{"_id": "current", "run": c.Run, "state": stateRunning},
		m{"$set": m{"state": stateDone, "finishedAt": now, "verdict": v, "updatedAt": now}})
	return err
}

var errBusy = errors.New("a migration is already being prepared")

// migrate claims the control record and carries on in the background.
func (g *migrator) migrate(ctx context.Context, size int) error {
	claim, now := rand.Text(), time.Now()
	c, err := g.read(ctx)
	if err != nil {
		return err
	}
	if c.busy() {
		return errBusy
	}
	prev := c.State
	if prev == statePreparing || prev == "" {
		prev = c.Prev
	}
	// The old claim in the filter makes two clicks at the same moment safe.
	res, err := g.ctl.UpdateOne(ctx, m{"_id": "current", "claim": orNil(c.Claim)},
		m{"$set": m{"state": statePreparing, "prev": prev, "claim": claim, "error": "", "updatedAt": now}},
		options.UpdateOne().SetUpsert(c.Claim == ""))
	if mongo.IsDuplicateKeyError(err) || (err == nil && res.MatchedCount+res.UpsertedCount == 0) {
		return errBusy
	}
	if err != nil {
		return err
	}
	g.work.Add(1)
	go func() {
		defer g.work.Done()
		if err := g.orchestrate(claim, size, c.Run+1); err != nil {
			slog.Error("migration not started", "err", err)
			// Only a failure before the wipe can go back to the previous state.
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			g.ctl.UpdateOne(ctx, m{"_id": "current", "claim": claim, "state": statePreparing},
				m{"$set": m{"state": prev, "error": "Nothing was wiped. " + publicReason(err)}})
			g.ctl.UpdateOne(ctx, m{"_id": "current", "claim": claim, "state": stateWiping},
				m{"$set": m{"error": "The restart was interrupted. Press Migrate again.", "updatedAt": time.Time{}}})
		}
	}()
	return nil
}

func orNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// preflight errors are written for the page; anything else may name a host.
type preflight struct{ error }

func publicReason(err error) string {
	var p preflight
	if errors.As(err, &p) {
		return p.Error()
	}
	return "Preparing failed; the Condense log has the reason."
}

func (g *migrator) orchestrate(claim string, size int, run int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	set := func(from string, v m) error {
		v["updatedAt"] = time.Now()
		res, err := g.ctl.UpdateOne(ctx, m{"_id": "current", "claim": claim, "state": from}, m{"$set": v})
		if err == nil && res.MatchedCount == 0 {
			err = errors.New("another migration took over")
		}
		return err
	}
	alive, quit := context.WithCancel(ctx) // tells the others that this replica is still at it
	defer quit()
	go g.every(alive, 15*time.Second, func(ctx context.Context) error {
		_, err := g.ctl.UpdateOne(ctx, m{"_id": "current", "claim": claim, "state": m{"$in": a{statePreparing, stateWiping}}},
			m{"$set": m{"updatedAt": time.Now()}})
		return err
	})

	start, end, err := g.offsets(ctx)
	if err != nil {
		return err
	}
	p, err := g.makePlan(ctx, size, start, end)
	if err != nil {
		return err
	}
	var ends []endOffset
	end.Each(func(o kadm.ListedOffset) {
		if o.Offset > start[o.Topic][o.Partition].Offset {
			ends = append(ends, endOffset{o.Topic, o.Partition, o.Offset})
		}
	})
	began := time.Now()
	if err := set(statePreparing, m{"state": stateWiping, "run": run, "size": size, "rows": p.Rows, "ends": ends,
		"group":     fmt.Sprintf("%s-run-%d-%d", g.cfg.group, run, began.Unix()),
		"startedAt": nil, "finishedAt": nil, "verdict": nil}); err != nil {
		return err
	}
	if err := g.waitStopped(ctx, run); err != nil {
		return err
	}
	if err := set(stateWiping, m{}); err != nil { // still ours?
		return err
	}
	for _, name := range []string{"bookings", "flights"} {
		if err := g.db.Collection(name).Drop(ctx); err != nil {
			return err
		}
	}
	if err := newProcessor(g.db, nil).ensureIndexes(ctx); err != nil {
		return err
	}
	slog.Info("collections wiped, starting run", "run", run, "size", size)
	return set(stateWiping, m{"state": stateRunning, "startedAt": time.Now()})
}

// waitStopped waits until every live replica has stopped writing. One that does
// not answer in 40 s is left behind: its last batch comes from the same source,
// so it cannot corrupt the data, and the final comparison shows any extra row.
func (g *migrator) waitStopped(ctx context.Context, run int64) error {
	for until := time.Now().Add(40 * time.Second); time.Now().Before(until); {
		n, err := g.pods.CountDocuments(ctx, m{"seen": m{"$gt": time.Now().Add(-15 * time.Second)},
			"$or": a{m{"run": m{"$ne": run}}, m{"stopped": false}}})
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	slog.Warn("a replica did not confirm that it stopped; going on")
	return nil
}
