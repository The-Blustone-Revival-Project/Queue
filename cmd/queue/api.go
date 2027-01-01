package main

import (
	"blustone-queue/internal/queue"
	"context"
	"encoding/json"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"sync/atomic"
	"time"
)

// Keep the HTTP contract independent of SQLite, including polling and authorization.
type broker interface {
	Ready(context.Context) error
	SchedulerReady(context.Context) bool
	Lookup(context.Context, string, string, string) (queue.Entry, error)
	Submit(context.Context, string, string, string, queue.Request) (queue.Receipt, error)
	Claim(context.Context, string, string, int) (*queue.Delivery, error)
	Settle(context.Context, string, string, string, string, string) error
	List(context.Context, string, string, string) ([]queue.Entry, error)
	Manage(context.Context, string, string, string) error
	Metrics(context.Context) (string, error)
}
type api struct {
	contracts  map[string]Contract
	store      broker
	principals map[string]Grants
	tick       *atomic.Int64
}

func (a *api) ready(c context.Context) bool {
	if a.tick == nil {
		return a.store.SchedulerReady(c)
	}
	return time.Now().Unix()-a.tick.Load() < 10 && a.store.Ready(c) == nil
}
func (a *api) routes() http.Handler {
	mux := http.NewServeMux()
	for _, route := range []struct{ path, role string }{
		{"POST /v1/{queue}/submit", "publish"},
		{"GET /v1/{queue}/receipts/{id}", "publish"},
		{"POST /v1/{queue}/claim", "consume"},
		{"POST /v1/{queue}/jobs/{id}/{action}", "consume"},
		{"GET /v1/{queue}/admin/{kind}", "manage"},
		{"POST /v1/{queue}/admin/{id}/{action}", "manage"},
		{"GET /metrics", "metrics"},
	} {
		mux.HandleFunc(route.path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			// Subject names and caller-provided identity headers never confer permissions.
			if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 || len(r.TLS.PeerCertificates[0].URIs) != 1 {
				w.WriteHeader(403)
				return
			}
			actor := r.TLS.PeerCertificates[0].URIs[0].String()
			g, ok := a.principals[actor]
			q := r.PathValue("queue")
			if !ok || !allowed(g, route.role, q) {
				w.WriteHeader(403)
				return
			}
			if route.role == "metrics" {
				b, e := a.store.Metrics(r.Context())
				if e != nil {
					w.WriteHeader(503)
					return
				}
				w.Header().Set("Content-Type", "text/plain; version=0.0.4")
				if a.ready(r.Context()) {
					b += "queue_ready 1\n"
				} else {
					b += "queue_ready 0\n"
				}
				w.Write([]byte(b))
				return
			}
			if r.Method == "POST" {
				media, _, e := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if e != nil || media != "application/json" || r.URL.RawQuery != "" {
					w.WriteHeader(400)
					return
				}
				r.Body = http.MaxBytesReader(w, r.Body, 96<<10)
			}
			start := time.Now()
			v, e := a.execute(r, actor, q, route.role)
			if e != nil || v != nil || route.role != "consume" || r.PathValue("action") != "" {
				result := status(e)
				if e == nil && v == nil {
					result = 204
				}
				slog.Info("queue operation", "route", route.path, "queue", q, "result", result, "elapsed_ms", time.Since(start).Milliseconds())
			}
			if e != nil {
				code := status(e)
				if code == 503 {
					v = map[string]string{"error": "unavailable"}
				} else {
					v = map[string]string{"error": e.Error()}
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
			} else if v == nil {
				w.WriteHeader(204)
				return
			} else {
				w.Header().Set("Content-Type", "application/json")
			}
			json.NewEncoder(w).Encode(v)
		})
	}
	return mux
}
func allowed(g Grants, role, q string) bool {
	switch role {
	case "publish":
		return slices.Contains(g.Publish, q)
	case "consume":
		return slices.Contains(g.Consume, q)
	case "manage":
		return slices.Contains(g.Manage, q)
	case "metrics":
		return g.Metrics
	}
	return false
}
func (a *api) execute(r *http.Request, actor, q, role string) (any, error) {
	c := r.Context()
	id := r.PathValue("id")
	action := r.PathValue("action")
	switch role {
	case "publish":
		if id != "" {
			return a.store.Lookup(c, actor, q, id)
		}
		var v queue.Request
		if len(r.Header.Values("Idempotency-Key")) != 1 || decode(r.Body, &v) != nil {
			return nil, queue.Invalid
		}
		// Completion destinations are dedicated broker-only queues. A
		// publisher may receive outcomes only on its own consumer grant.
		if v.Completion != "" && (!a.contracts[v.Completion].CompletionOnly || !slices.Contains(a.principals[actor].Consume, v.Completion)) {
			return nil, queue.Invalid
		}
		if a.contracts != nil && (!a.contracts[q].accepts(v) || a.contracts[q].route(a.contracts, &v) != nil) {
			return nil, queue.Invalid
		}
		return a.store.Submit(c, actor, q, r.Header.Get("Idempotency-Key"), v)
	case "manage":
		if r.Method == "GET" {
			return a.store.List(c, q, r.PathValue("kind"), r.URL.Query().Get("after"))
		}
		var empty *struct{}
		if decode(r.Body, &empty) != nil || empty == nil {
			return nil, queue.Invalid
		}
		return nil, a.store.Manage(c, q, id, action)
	}
	if id != "" {
		var v struct {
			Lease string `json:"lease"`
		}
		if decode(r.Body, &v) != nil || v.Lease == "" {
			return nil, queue.Invalid
		}
		return nil, a.store.Settle(c, actor, q, id, v.Lease, action)
	}
	var v *struct {
		Wait    int `json:"wait_seconds"`
		Seconds int `json:"lease_seconds"`
	}
	if decode(r.Body, &v) != nil || v == nil || v.Wait < 0 || v.Wait > 30 {
		return nil, queue.Invalid
	}
	if v.Seconds == 0 {
		v.Seconds = 120
	}
	end := time.Now().Add(time.Duration(v.Wait) * time.Second)
	for {
		d, e := a.store.Claim(c, actor, q, v.Seconds)
		if e != nil {
			return nil, e
		}
		if d != nil {
			return d, nil
		}
		left := time.Until(end)
		if left <= 0 {
			return nil, nil
		}
		select {
		case <-c.Done():
			return nil, c.Err()
		case <-time.After(min(left, 500*time.Millisecond)):
		}
	}
}
