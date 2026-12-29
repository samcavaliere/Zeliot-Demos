package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

//go:embed web/page.html
var pageHTML []byte

//go:embed web/status.html
var statusHTML []byte

//go:embed web/complexity.html
var complexityHTML []byte

//go:embed web/complexity.json
var complexityJSON []byte

type viewCache struct {
	sync.Mutex
	at   time.Time
	body []byte
}

type kafkaInfo struct {
	expires *time.Time // when the oldest source event leaves Kafka
	at      time.Time
}

type tableView struct {
	Name   string `json:"name"`
	Source int64  `json:"source"`
	Done   int64  `json:"done"`
}

type migrationView struct {
	State      string      `json:"state"`
	Run        int64       `json:"run"`
	Size       int         `json:"size"`
	Now        time.Time   `json:"now"`
	StartedAt  *time.Time  `json:"startedAt"`
	FinishedAt *time.Time  `json:"finishedAt"`
	Tables     []tableView `json:"tables"`
	Rejected   int64       `json:"rejected"`
	Bookings   int64       `json:"bookings"`
	Flights    int64       `json:"flights"`
	Replicas   int         `json:"replicas"`
	Verdict    *verdict    `json:"verdict"`
	Error      string      `json:"error"`
	Expires    *time.Time  `json:"kafkaExpires"`
	Locked     bool        `json:"locked"` // no password set, so Migrate is off
	Busy       bool        `json:"busy"`
}

func (g *migrator) look(ctx context.Context) (*migrationView, error) {
	c, err := g.read(ctx)
	if err != nil {
		return nil, err
	}
	v := &migrationView{State: c.State, Run: c.Run, Size: c.Size, Now: time.Now(), StartedAt: c.StartedAt,
		FinishedAt: c.FinishedAt, Verdict: c.Verdict, Error: c.Error, Locked: g.cfg.password == "", Busy: c.busy()}
	if (c.State == statePreparing || c.State == stateWiping) && !v.Busy && v.Error == "" {
		v.Error = "The restart was interrupted. Press Migrate again."
	}
	cur, err := g.pods.Find(ctx, m{"$or": a{m{"run": c.Run}, m{"seen": m{"$gt": time.Now().Add(-15 * time.Second)}}}})
	if err != nil {
		return nil, err
	}
	var pods []podDoc
	if err := cur.All(ctx, &pods); err != nil {
		return nil, err
	}
	rows := map[string]int64{}
	for _, p := range pods {
		live := time.Since(p.Seen) < 15*time.Second
		if live {
			v.Replicas++
			if p.Error != "" && v.Error == "" {
				v.Error = "A replica reports: " + p.Error + "."
			}
		}
		if p.Run == c.Run {
			for t, n := range p.Rows {
				rows[t] += n
			}
			v.Rejected += p.Rejected
		}
	}
	for _, t := range tables {
		n := rows[t]
		if c.State == stateDone && c.Verdict != nil {
			n = c.Verdict.Rows[t] // what MongoDB really holds
		} else if c.Run > 0 && n > c.Rows[t] {
			n = c.Rows[t] // updates and redeliveries count more than once
		}
		v.Tables = append(v.Tables, tableView{t, c.Rows[t], n})
	}
	if v.Bookings, err = g.db.Collection("bookings").EstimatedDocumentCount(ctx); err != nil {
		return nil, err
	}
	if v.Flights, err = g.db.Collection("flights").EstimatedDocumentCount(ctx); err != nil {
		return nil, err
	}
	v.Expires = g.expiry(ctx)
	return v, nil
}

// expiry works out when Kafka starts deleting the source events. It is only a
// hint on the page, so failures are ignored. Called with the view lock held.
func (g *migrator) expiry(ctx context.Context) *time.Time {
	if time.Since(g.kafka.at) < 5*time.Minute {
		return g.kafka.expires
	}
	g.kafka.at, g.kafka.expires = time.Now(), nil
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cfgs, err := g.adm.DescribeTopicConfigs(ctx, g.cfg.topics()...)
	if err != nil {
		return nil
	}
	first, err := g.adm.ListOffsetsAfterMilli(ctx, 0, g.cfg.topics()...)
	if err != nil {
		return nil
	}
	for _, c := range cfgs {
		for _, kv := range c.Configs {
			if kv.Key != "retention.ms" || kv.Value == nil {
				continue
			}
			ms, err := strconv.ParseInt(*kv.Value, 10, 64)
			if err != nil || ms < 0 {
				continue
			}
			for _, o := range first[c.Name] {
				if o.Err != nil || o.Timestamp <= 0 {
					continue
				}
				if at := time.UnixMilli(o.Timestamp + ms); g.kafka.expires == nil || at.Before(*g.kafka.expires) {
					g.kafka.expires = &at
				}
			}
		}
	}
	return g.kafka.expires
}

func (g *migrator) serve(ctx context.Context) (stop func(), err error) {
	opts, err := g.cfg.clientOpts()
	if err != nil {
		return nil, err
	}
	st, err := newStatus(opts, g.cfg.group, g.cfg.prefix, g.cfg.dlq, g.cfg.bridgeURL)
	if err != nil {
		return nil, err
	}
	go st.run(ctx)
	g.onRun = st.setRun
	ln, err := net.Listen("tcp", ":"+g.cfg.port)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: g.routes(st), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 40 * time.Second}
	go srv.Serve(ln)
	slog.Info("dashboard listening", "port", g.cfg.port, "migrate", g.cfg.password != "")
	return func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(c)
	}, nil
}

func (g *migrator) routes(status http.Handler) http.Handler {
	page := bytes.Replace(pageHTML, []byte("<!--STATUS-->"), statusHTML, 1)
	page = bytes.Replace(page, []byte("<!--COMPLEXITY-->"), complexityHTML, 1)
	static := func(kind string, body []byte) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", kind)
			w.Write(body)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", static("text/html; charset=utf-8", page))
	mux.HandleFunc("GET /healthz", static("application/json", []byte(`{"ok":true}`)))
	mux.HandleFunc("GET /api/complexity", static("application/json", complexityJSON))
	mux.Handle("GET /api/status", status)
	mux.HandleFunc("GET /api/migration", g.serveView)
	mux.HandleFunc("POST /api/migrate", g.serveMigrate)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		mux.ServeHTTP(w, r)
	})
}

func say(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// serveView answers all viewers from one query every 2 s, to spare the free
// Atlas tier's operation limit.
func (g *migrator) serveView(w http.ResponseWriter, _ *http.Request) {
	g.view.Lock()
	defer g.view.Unlock()
	if time.Since(g.view.at) > 2*time.Second {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		v, err := g.look(ctx)
		if err != nil {
			slog.Warn("cannot build the dashboard view", "err", err)
			say(w, http.StatusServiceUnavailable, m{"error": "MongoDB is not answering."})
			return
		}
		g.view.body, _ = json.Marshal(v)
		g.view.at = time.Now()
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(g.view.body)
}

func (g *migrator) serveMigrate(w http.ResponseWriter, r *http.Request) {
	if g.cfg.password == "" {
		say(w, http.StatusForbidden, m{"error": "Set DASHBOARD_PASSWORD in Condense to turn on Migrate."})
		return
	}
	var in struct {
		Password string `json:"password"`
		Size     *int   `json:"size"`
	}
	// A cross-site form cannot send this content type.
	if r.Header.Get("Content-Type") != "application/json" ||
		json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in) != nil || in.Size == nil || *in.Size < 0 {
		say(w, http.StatusBadRequest, m{"error": "Bad request."})
		return
	}
	g.login.Lock() // one attempt at a time, and a second's wait after a wrong one
	ok := subtle.ConstantTimeCompare([]byte(in.Password), []byte(g.cfg.password)) == 1
	if !ok {
		time.Sleep(time.Second)
	}
	g.login.Unlock()
	if !ok {
		say(w, http.StatusUnauthorized, m{"error": "Wrong password."})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	switch err := g.migrate(ctx, *in.Size); {
	case errors.Is(err, errBusy):
		say(w, http.StatusConflict, m{"error": "A migration is already being prepared."})
	case err != nil:
		slog.Error("migrate request failed", "err", err)
		say(w, http.StatusServiceUnavailable, m{"error": "MongoDB is not answering."})
	default:
		g.view.Lock()
		g.view.at = time.Time{}
		g.view.Unlock()
		say(w, http.StatusAccepted, m{"ok": true})
	}
}
