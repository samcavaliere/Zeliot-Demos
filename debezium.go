package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// debezium runs Debezium Server as a child process and starts it again when it
// stops. Nothing is stored between starts: the replication slot in Postgres
// keeps the position.
type debezium struct {
	args []string
	env  []string
	file string // signals are written here, one JSON object per line

	mu    sync.Mutex
	child *os.Process
}

func (d *debezium) run(ctx context.Context) {
	for ctx.Err() == nil {
		os.WriteFile(d.file, nil, 0o600) // no signal from before a restart
		cmd := exec.CommandContext(ctx, d.args[0], d.args[1:]...)
		cmd.Env, cmd.Stdout, cmd.Stderr = append(os.Environ(), d.env...), os.Stdout, os.Stderr
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		cmd.WaitDelay = 20 * time.Second
		err := cmd.Start()
		if err == nil {
			d.mu.Lock()
			d.child = cmd.Process
			d.mu.Unlock()
			err = cmd.Wait()
			d.mu.Lock()
			d.child = nil
			d.mu.Unlock()
		}
		if ctx.Err() != nil {
			return
		}
		slog.Error("Debezium stopped, starting it again in 5 s", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

func (d *debezium) restart(why string) {
	slog.Warn("restarting Debezium", "why", why)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.child != nil {
		d.child.Kill()
	}
}

func (d *debezium) up(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:8081/q/health", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// wait returns once Debezium runs.
func (d *debezium) wait(ctx context.Context, max time.Duration) error {
	for until := time.Now().Add(max); time.Now().Before(until) && ctx.Err() == nil; {
		if d.up(ctx) {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
	return errors.New("Debezium is not running")
}

func (d *debezium) signal(body []byte) error {
	f, err := os.OpenFile(d.file, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(body, '\n')); err == nil {
		err = f.Close()
	}
	return err
}
