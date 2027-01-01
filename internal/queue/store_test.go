package queue

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var ctx = context.Background()

func check(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func fixture(t *testing.T) (*Store, *time.Time, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	s, e := Open(path, make([]byte, 32), time.Hour)
	check(t, e)
	t.Cleanup(func() { s.Close() })
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return clock }
	return s, &clock, path
}
func req() Request { return Request{Payload: json.RawMessage(`{"test":"secret"}`)} }
func put(t *testing.T, s *Store, k string, r Request) Receipt {
	t.Helper()
	v, e := s.Submit(ctx, "p", "q", k, r)
	check(t, e)
	return v
}
func claim(t *testing.T, s *Store) *Delivery {
	t.Helper()
	d, e := s.Claim(ctx, "w", "q", 5)
	check(t, e)
	return d
}
func TestRecovery(t *testing.T) {
	s, clock, path := fixture(t)
	r := req()
	r.Attempts = 2
	id := put(t, s, "key", r).ID
	if got := put(t, s, "key", r); !got.Replay || got.ID != id {
		t.Fatal(got)
	}
	r.Priority = 1
	if _, e := s.Submit(ctx, "p", "q", "key", r); !errors.Is(e, Conflict) {
		t.Fatal(e)
	}
	first := claim(t, s)
	if first == nil || claim(t, s) != nil {
		t.Fatal("lease")
	}
	var b []byte
	check(t, s.db.QueryRow("SELECT body FROM jobs").Scan(&b))
	if string(b) == string(r.Payload) {
		t.Fatal("cleartext")
	}
	check(t, s.Close())
	bad := make([]byte, 32)
	bad[1] = 1
	if _, e := Open(path, bad, time.Hour); e == nil {
		t.Fatal("wrong key")
	}
	s, e := Open(path, make([]byte, 32), time.Hour)
	check(t, e)
	defer s.Close()
	s.now = func() time.Time { return *clock }
	if claim(t, s) != nil {
		t.Fatal("lost lease")
	}
	*clock = clock.Add(5 * time.Second)
	check(t, s.Tick(ctx))
	if claim(t, s) != nil {
		t.Fatal("no backoff")
	}
	*clock = clock.Add(time.Second)
	d := claim(t, s)
	if d.ID != id || d.Attempt != 2 || d.Token == first.Token || string(d.Payload) != string(r.Payload) {
		t.Fatal("redelivery")
	}
	if s.Settle(ctx, "w", "q", id, first.Token, "ack") != Conflict || s.Settle(ctx, "x", "q", id, d.Token, "ack") != Conflict {
		t.Fatal("stale or wrong actor")
	}
	check(t, s.Settle(ctx, "w", "q", id, d.Token, "retry"))
	dead, e := s.List(ctx, "q", "dead", "")
	check(t, e)
	if len(dead) != 1 || dead[0].ID != id {
		t.Fatal(dead)
	}
	check(t, s.Manage(ctx, "q", id, "redrive"))
	d = claim(t, s)
	check(t, s.Settle(ctx, "w", "q", id, d.Token, "renew"))
	*clock = clock.Add(time.Minute)
	check(t, s.Settle(ctx, "w", "q", id, d.Token, "ack"))
	check(t, s.db.QueryRow("SELECT body FROM jobs").Scan(&b))
	if b != nil {
		t.Fatal("content retained")
	}
	*clock = clock.Add(time.Hour)
	check(t, s.Tick(ctx))
	if put(t, s, "key", r).Replay {
		t.Fatal("retention")
	}
}
func TestSchedules(t *testing.T) {
	for policy, want := range map[string]int{"coalesce": 1, "catch_up": 4, "skip": 0, "expire": 2} {
		t.Run(policy, func(t *testing.T) {
			s, now, _ := fixture(t)
			at := *now
			r := req()
			r.At = &at
			r.Policy = policy
			r.Every = 60
			if policy == "expire" {
				r.TTL = 90
			}
			id := put(t, s, "schedule", r).ID
			*now = now.Add(190 * time.Second)
			check(t, s.Tick(ctx))
			check(t, s.Tick(ctx))
			for i := 0; i < want; i++ {
				d := claim(t, s)
				if d == nil || d.Schedule != id || d.Occurrence != at.Add(time.Duration(4-want+i)*time.Minute).UnixMilli() {
					t.Fatal(i, d)
				}
				check(t, s.Settle(ctx, "w", "q", d.ID, d.Token, "ack"))
			}
			if claim(t, s) != nil {
				t.Fatal("extra occurrence")
			}
			*now = at.Add(4 * time.Minute)
			check(t, s.Tick(ctx))
			if claim(t, s) == nil {
				t.Fatal("missed normal tick")
			}
			check(t, s.Manage(ctx, "q", id, "stop"))
			if !put(t, s, "schedule", r).Replay {
				t.Fatal("recreated timer")
			}
			list, e := s.List(ctx, "q", "schedules", "")
			check(t, e)
			if len(list) != 0 {
				t.Fatal(list)
			}
		})
	}
}
func TestConcurrency(t *testing.T) {
	s, _, _ := fixture(t)
	var wg sync.WaitGroup
	ids := make(chan string, 20)
	for range 20 {
		wg.Go(func() {
			_, e := s.Submit(ctx, "p", "q", "same", req())
			if e != nil {
				t.Error(e)
				return
			}
			d, e := s.Claim(ctx, "w", "q", 5)
			if e != nil {
				t.Error(e)
			}
			if d != nil {
				ids <- d.ID
			}
		})
	}
	wg.Wait()
	if len(ids) != 1 {
		t.Fatal(len(ids))
	}
}
func TestExpiryPriorityAndDelay(t *testing.T) {
	s, now, _ := fixture(t)
	put(t, s, "normal", req())
	r := req()
	r.Priority = 9
	r.TTL = 2
	high := put(t, s, "urgent", r)
	at := now.Add(time.Minute)
	r.At = &at
	later := put(t, s, "later", r)
	d := claim(t, s)
	if d.ID != high.ID || d.Until != now.Add(2*time.Second).UnixMilli() {
		t.Fatal(d)
	}
	*now = now.Add(3 * time.Second)
	check(t, s.Tick(ctx))
	if s.Settle(ctx, "w", "q", d.ID, d.Token, "ack") != Conflict {
		t.Fatal("expired")
	}
	n := claim(t, s)
	check(t, s.Settle(ctx, "w", "q", n.ID, n.Token, "ack"))
	if claim(t, s) != nil {
		t.Fatal("early")
	}
	*now = at
	if claim(t, s).ID != later.ID {
		t.Fatal("late")
	}
}

func TestSplitHeartbeat(t *testing.T) {
	scheduler, now, path := fixture(t)
	api, e := Open(path, make([]byte, 32), time.Hour)
	check(t, e)
	defer api.Close()
	api.now = scheduler.now
	if api.SchedulerReady(ctx) {
		t.Fatal("fresh API reported a live scheduler")
	}
	check(t, scheduler.Heartbeat(ctx))
	if !api.SchedulerReady(ctx) {
		t.Fatal("did not see heartbeat")
	}
	*now = now.Add(10 * time.Second)
	if api.SchedulerReady(ctx) {
		t.Fatal("stale scheduler")
	}
}

func TestSnapshotSeparatesEventsFromJobs(t *testing.T) {
	s, clock, _ := fixture(t)
	r := req()
	r.Attempts = 3
	put(t, s, "key", r)
	claim(t, s)
	*clock = clock.Add(time.Minute)
	check(t, s.Tick(ctx))
	snapshot, err := s.Snapshot(ctx)
	check(t, err)
	v := snapshot["q"]
	if len(snapshot) != 1 || v.Jobs["waiting"] != 1 || v.Events["claimed"] != 1 || v.Events["waiting"] != 1 || v.Jobs["leased"] != 0 {
		t.Fatal(snapshot)
	}
}

func TestSubscriptions(t *testing.T) {
	s, _, _ := fixture(t)
	r := req()
	r.Destinations = []Destination{{"first", r.Payload}, {"other", json.RawMessage("bad")}}
	if _, e := s.Submit(ctx, "p", "q", "test", r); e == nil {
		t.Fatal("partial publish")
	}
	r.Destinations[1].Payload = json.RawMessage(`{"battle":"4"}`)
	for i := 0; i < 2; i++ {
		v, e := s.Submit(ctx, "p", "q", "test", r)
		check(t, e)
		if v.Replay != (i == 1) {
			t.Fatal(v)
		}
	}
	for _, dst := range r.Destinations {
		d, e := s.Claim(ctx, "worker", dst.Queue, 10)
		check(t, e)
		if d == nil || string(d.Payload) != string(dst.Payload) {
			t.Fatal(d)
		}
		check(t, s.Settle(ctx, "worker", dst.Queue, d.ID, d.Token, "ack"))
		next, e := s.Claim(ctx, "worker", dst.Queue, 10)
		check(t, e)
		if next != nil {
			t.Fatal("duplicate")
		}
	}
}
