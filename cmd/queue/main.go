// Command queue runs a single SQLite-backed scheduler and authenticated work broker.
package main

import (
	"blustone-queue/internal/queue"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

type Grants struct {
	Publish []string `json:"publish"`
	Consume []string `json:"consume"`
	Manage  []string `json:"manage"`
	Metrics bool     `json:"metrics"`
}
type Config struct {
	Contracts      map[string]Contract `json:"contracts,omitempty"`
	Principals     map[string]Grants   `json:"principals"`
	RetentionHours int                 `json:"retention_hours"`
}

func decode(r io.Reader, v any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return queue.Invalid
	}
	return nil
}
func config(path string) (cfg Config, err error) {
	f, e := os.Open(path)
	if e != nil {
		return cfg, e
	}
	defer f.Close()
	if decode(f, &cfg) != nil || len(cfg.Principals) == 0 || cfg.RetentionHours < 1 || cfg.RetentionHours > 8760 {
		return cfg, queue.Invalid
	}
	for q, p := range cfg.Contracts {
		if !queue.Name.MatchString(q) || p.compile() != nil {
			return cfg, queue.Invalid
		}
		for _, sub := range p.Subscribers {
			dst, ok := cfg.Contracts[sub.Queue]
			if !ok || q == sub.Queue || len(dst.Subscribers) > 0 || dst.CompletionOnly {
				return cfg, queue.Invalid
			}
		}
		cfg.Contracts[q] = p
	}
	for id, g := range cfg.Principals {
		u, e := url.Parse(id)
		if e != nil || u.Scheme != "spiffe" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path == "" {
			return cfg, queue.Invalid
		}
		for _, list := range [][]string{g.Publish, g.Consume, g.Manage} {
			for _, q := range list {
				if _, ok := cfg.Contracts[q]; !queue.Name.MatchString(q) || (cfg.Contracts != nil && !ok) {
					return cfg, queue.Invalid
				}
			}
		}
	}
	return
}
func transport(dir string) (*tls.Config, error) {
	ca, e := os.ReadFile(dir + "/ca.crt")
	if e != nil {
		return nil, e
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, queue.Invalid
	}
	cert, e := tls.LoadX509KeyPair(dir+"/server.crt", dir+"/server.key")
	if e != nil {
		return nil, e
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, Certificates: []tls.Certificate{cert}}, nil
}
func main() {
	logging()
	if len(os.Args) == 2 && os.Args[1] == "health" {
		c := http.Client{Timeout: 2 * time.Second}
		r, e := c.Get("http://127.0.0.1:9081/readyz")
		if e != nil || r.StatusCode != 200 {
			os.Exit(1)
		}
		r.Body.Close()
		return
	}
	mode, ok := parseMode(os.Args[1:])
	if !ok {
		slog.Error("usage: queue [serve [--with-workers] | worker]")
		os.Exit(2)
	}
	if e := run(mode); e != nil {
		slog.Error("queue stopped", "error", e)
		os.Exit(1)
	}
}
func env(k, f string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return f
}
func run(mode executionMode) error {
	dir := env("QUEUE_CONFIG", "/config")
	cfg, e := config(dir + "/access.json")
	if e != nil {
		return fmt.Errorf("access configuration: %w", e)
	}
	var tc *tls.Config
	if mode.api {
		tc, e = transport(dir)
		if e != nil {
			return e
		}
	}
	key, e := os.ReadFile(dir + "/data.key")
	if e != nil {
		return e
	}
	store, e := queue.Open(env("QUEUE_DB", "/data/queue.db"), key, time.Duration(cfg.RetentionHours)*time.Hour)
	if e != nil {
		return e
	}
	defer store.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var tick atomic.Int64
	a := &api{store: store, principals: cfg.Principals, tick: &tick, contracts: cfg.Contracts}
	// A split API reads the scheduler's durable heartbeat. Combined mode
	// keeps this in memory so idle databases do not need heartbeat writes.
	var lastBeat time.Time
	advance := func() error {
		if err := store.Tick(ctx); err != nil {
			return err
		}
		if !mode.api && time.Since(lastBeat) >= 2*time.Second {
			if err := store.Heartbeat(ctx); err != nil {
				return err
			}
			lastBeat = time.Now()
		}
		tick.Store(time.Now().Unix())
		return nil
	}
	if mode.workers {
		if e = advance(); e != nil {
			return e
		}
	} else {
		a.tick = nil
	}
	health := http.NewServeMux()
	health.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !a.ready(r.Context()) {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	local := &http.Server{Addr: "127.0.0.1:9081", Handler: health, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second}
	server := &http.Server{Addr: env("QUEUE_ADDR", ":9443"), Handler: a.routes(), TLSConfig: tc, ReadTimeout: 10 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16384}
	errs := make(chan error, 2)
	go func() { errs <- local.ListenAndServe() }()
	if mode.api {
		go func() { errs <- server.ListenAndServeTLS("", "") }()
	}
	slog.Info("queue started", "api", mode.api, "workers", mode.workers)
	if mode.api && os.Getenv("QUEUE_LOG_METRICS") == "1" {
		done := make(chan struct{})
		go func() {
			defer close(done)
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				sample, cancel := context.WithTimeout(ctx, 3*time.Second)
				logSnapshot(sample, store, a)
				cancel()
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
		defer func() { stop(); <-done }()
	}
	timer := time.NewTicker(500 * time.Millisecond)
	if !mode.workers {
		timer.Stop()
	}
	defer timer.Stop()
	var failed bool
	for {
		select {
		case <-timer.C:
			if err := advance(); err != nil {
				if !failed {
					slog.Error("scheduler tick failed")
				}
				failed = true
			} else {
				if failed {
					slog.Info("scheduler recovered")
				}
				failed = false
			}
		case e = <-errs:
			stop()
		case <-ctx.Done():
			end, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()
			local.Close()
			if err := server.Shutdown(end); err != nil {
				return err
			}
			return e
		}
	}
}
func status(e error) int {
	switch {
	case e == nil:
		return 200
	case errors.Is(e, queue.Invalid):
		return 400
	case errors.Is(e, queue.Conflict):
		return 409
	case errors.Is(e, queue.Missing):
		return 404
	default:
		return 503
	}
}

// Sample independently of scheduler ticks, including when the broker is idle.
// A failed query leaves a gap instead of reporting a misleading empty queue.
func logSnapshot(ctx context.Context, store *queue.Store, a *api) {
	snapshot, err := store.Snapshot(ctx)
	if err != nil {
		slog.Warn("queue metrics unavailable")
		return
	}
	totals := map[string]int{}
	for name, v := range snapshot {
		for key, n := range v.Jobs {
			totals[key] += n
		}
		slog.Info("queue counters", "queue", name, "waiting", v.Jobs["waiting"], "leased", v.Jobs["leased"], "dead", v.Jobs["dead"], "scheduled", v.Jobs["scheduled"], "done", v.Events["done"], "retries", v.Events["waiting"], "expired", v.Events["expired"], "failed", v.Events["dead"])
	}
	ready := 0
	if a.ready(ctx) {
		ready = 1
	}
	slog.Info("queue summary", "ready", ready, "waiting", totals["waiting"], "leased", totals["leased"], "dead", totals["dead"], "scheduled", totals["scheduled"])
}
