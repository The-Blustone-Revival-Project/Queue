// Package queue provides an at-least-once broker. All timestamps on disk are UTC Unix milliseconds.
package queue

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	_ "modernc.org/sqlite"
	"regexp"
	"time"
)

var (
	Invalid    = errors.New("invalid_request")
	Conflict   = errors.New("conflict")
	Missing    = errors.New("not_found")
	Name       = regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$")
	keyPattern = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,128}$")
)

type Store struct {
	db        *sql.DB
	box       cipher.AEAD
	indexKey  []byte
	now       func() time.Time
	retention int64
}

const schema = `
CREATE TABLE IF NOT EXISTS jobs(
 id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BLOB, priority INTEGER NOT NULL,
 due INTEGER NOT NULL, expires INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 maximum INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'waiting',
 worker TEXT, token TEXT, until_ms INTEGER, finished INTEGER,
 schedule TEXT, occurrence INTEGER);
CREATE INDEX IF NOT EXISTS dispatch ON jobs(queue,state,priority DESC,due);
CREATE INDEX IF NOT EXISTS leases ON jobs(state,until_ms);
CREATE INDEX IF NOT EXISTS expiry ON jobs(expires) WHERE expires>0 AND finished IS NULL;
CREATE INDEX IF NOT EXISTS cleanup ON jobs(finished);
CREATE TABLE IF NOT EXISTS schedules(
 id TEXT PRIMARY KEY,queue TEXT NOT NULL,body BLOB NOT NULL, priority INTEGER NOT NULL,
 next INTEGER NOT NULL, interval_ms INTEGER NOT NULL, policy TEXT NOT NULL,
 ttl INTEGER NOT NULL,maximum INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS timers ON schedules(next);
CREATE TABLE IF NOT EXISTS submissions(
 actor TEXT,queue TEXT,k TEXT,digest BLOB NOT NULL,id TEXT NOT NULL UNIQUE,
 PRIMARY KEY(actor,queue,k));
CREATE TRIGGER IF NOT EXISTS forget_submission AFTER DELETE ON jobs
BEGIN DELETE FROM submissions WHERE id=OLD.id; END;
CREATE TABLE IF NOT EXISTS callbacks(id TEXT PRIMARY KEY,target TEXT NOT NULL,correlation TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS counters(queue TEXT,event TEXT,n INTEGER NOT NULL,PRIMARY KEY(queue,event));
CREATE TABLE IF NOT EXISTS heartbeat(id INTEGER PRIMARY KEY CHECK(id=1),tick INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS metadata(check_key BLOB NOT NULL);
`

func Open(path string, key []byte, retention time.Duration) (*Store, error) {
	if len(key) != 32 || retention < time.Hour {
		return nil, Invalid
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	box, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// Serialize writers including read-modify-write transactions. Never hold a connection while polling.
	db.SetMaxOpenConns(1)
	s := &Store{db, box, mac(key, []byte("submission index")), time.Now, retention.Milliseconds()}
	_, err = db.Exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA secure_delete=ON; PRAGMA busy_timeout=5000;" + schema)
	if err == nil {
		check := mac(key, []byte("queue key check"))
		_, err = db.Exec("INSERT INTO metadata SELECT ? WHERE NOT EXISTS(SELECT 1 FROM metadata)", check)
		if err == nil {
			var got []byte
			err = db.QueryRow("SELECT check_key FROM metadata").Scan(&got)
			if err == nil && !hmac.Equal(check, got) {
				err = errors.New("queue key mismatch")
			}
		}
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}
func mac(key, data []byte) []byte { h := hmac.New(sha256.New, key); h.Write(data); return h.Sum(nil) }
func (s *Store) Close() error     { return s.db.Close() }
func (s *Store) Ready(c context.Context) error {
	var i int
	return s.db.QueryRowContext(c, "SELECT 1 FROM metadata").Scan(&i)
}
func (s *Store) transaction(c context.Context, f func(*sql.Tx, int64) error) error {
	t, e := s.db.BeginTx(c, nil)
	if e != nil {
		return e
	}
	defer t.Rollback()
	if e = f(t, s.now().UnixMilli()); e != nil {
		return e
	}
	return t.Commit()
}
func count(t *sql.Tx, q, event string) error {
	_, e := t.Exec("INSERT INTO counters VALUES(?,?,1) ON CONFLICT(queue,event) DO UPDATE SET n=n+1", q, event)
	return e
}
func (s *Store) seal(q, id string, b []byte) []byte { return s.box.Seal(nil, nil, b, []byte(q+":"+id)) }
func (s *Store) open(q, id string, b []byte) ([]byte, error) {
	return s.box.Open(nil, nil, b, []byte(q+":"+id))
}

type Destination struct {
	Queue   string
	Payload json.RawMessage
}
type Request struct {
	Destinations []Destination   `json:"-"`
	ExpiresAt    *time.Time      `json:"expires_at,omitempty"`
	Completion   string          `json:"completion_queue,omitempty"`
	Correlation  string          `json:"correlation_id,omitempty"`
	Payload      json.RawMessage `json:"payload"`
	At           *time.Time      `json:"at,omitempty"`
	Priority     int             `json:"priority,omitempty"`
	Attempts     int             `json:"max_attempts,omitempty"`
	TTL          int64           `json:"ttl_seconds,omitempty"`
	Every        int64           `json:"every_seconds,omitempty"`
	Policy       string          `json:"misfire,omitempty"`
}
type Receipt struct {
	ID     string `json:"id"`
	Replay bool   `json:"replayed"`
}

const year = 366 * 86400

func (s *Store) Submit(c context.Context, actor, q, key string, r Request) (out Receipt, err error) {
	if !Name.MatchString(q) || !keyPattern.MatchString(key) || !json.Valid(r.Payload) || len(r.Payload) > 65536 || r.Priority < 0 || r.Priority > 9 || r.Attempts < 0 || r.Attempts > 30 || r.TTL < 0 || r.TTL > year || r.Every < 0 || r.Every > year {
		return out, Invalid
	}
	if (r.Completion == "") != (r.Correlation == "") || (r.Completion != "" && (!Name.MatchString(r.Completion) || r.Completion == q || !keyPattern.MatchString(r.Correlation) || r.Every != 0)) || (r.ExpiresAt != nil && (r.TTL != 0 || r.Every != 0)) {
		return out, Invalid
	}
	if r.Every == 0 {
		if r.Policy != "" {
			return out, Invalid
		}
	} else {
		if r.At == nil || r.Every < 5 {
			return out, Invalid
		}
		switch r.Policy {
		case "catch_up", "skip", "coalesce":
		case "expire":
			if r.TTL == 0 {
				return out, Invalid
			}
		default:
			return out, Invalid
		}
	}
	if r.Attempts == 0 {
		r.Attempts = 5
	}
	raw, e := json.Marshal(r)
	if e != nil {
		return out, Invalid
	}
	digest := mac(s.indexKey, raw)
	err = s.transaction(c, func(t *sql.Tx, now int64) error {
		var old []byte
		e := t.QueryRow("SELECT digest,id FROM submissions WHERE actor=? AND queue=? AND k=?", actor, q, key).Scan(&old, &out.ID)
		if e == nil {
			if !hmac.Equal(digest, old) {
				return Conflict
			}
			out.Replay = true
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		due := now
		if r.At != nil {
			due = r.At.UnixMilli()
			if due < 0 {
				return Invalid
			}
		}
		out.ID = rand.Text()
		if _, e = t.Exec("INSERT INTO submissions VALUES(?,?,?,?,?)", actor, q, key, digest, out.ID); e != nil {
			return e
		}
		// Subscriptions are deployment policy, never supplied by publishers.
		// Commit all deliveries with the submission. The first owns its retention key.
		if len(r.Destinations) > 0 {
			if r.Every != 0 || r.Completion != "" || r.ExpiresAt != nil || r.TTL != 0 {
				return Invalid
			}
			for i, d := range r.Destinations {
				id := out.ID
				if i > 0 {
					id = rand.Text()
				}
				if !Name.MatchString(d.Queue) || !json.Valid(d.Payload) || len(d.Payload) > 65536 {
					return Invalid
				}
				if e := insert(t, id, d.Queue, s.seal(d.Queue, id, d.Payload), r.Priority, due, 0, r.Attempts, ""); e != nil {
					return e
				}
			}
			return nil
		}
		b := s.seal(q, out.ID, r.Payload)
		if r.Every > 0 {
			_, e = t.Exec("INSERT INTO schedules VALUES(?,?,?,?,?,?,?,?,?)", out.ID, q, b, r.Priority, due, r.Every*1000, r.Policy, r.TTL*1000, r.Attempts)
		} else {
			ttl := r.TTL * 1000
			if r.ExpiresAt != nil {
				end := r.ExpiresAt.UnixMilli()
				if end <= due || end <= now || end > now+year*1000 {
					return Invalid
				}
				ttl = end - due
			}
			if r.Completion != "" {
				if _, e = t.Exec("INSERT INTO callbacks VALUES(?,?,?)", out.ID, r.Completion, r.Correlation); e != nil {
					return e
				}
			}
			e = insert(t, out.ID, q, b, r.Priority, due, ttl, r.Attempts, "")
		}
		return e
	})
	return
}
func insert(t *sql.Tx, id, q string, b []byte, p int, due, ttl int64, max int, schedule string) error {
	var expires int64
	if ttl > 0 {
		expires = due + ttl
	}
	_, e := t.Exec("INSERT INTO jobs(id,queue,body,priority,due,expires,maximum,schedule,occurrence) VALUES(?,?,?,?,?,?,?,?,?)", id, q, b, p, due, expires, max, schedule, due)
	if e != nil {
		return e
	}
	return count(t, q, "enqueued")
}

type Schedule struct {
	ID     string `json:"id"`
	Next   int64  `json:"next_ms"`
	Every  int64  `json:"every_ms"`
	Policy string `json:"misfire"`
}

// Tick commits occurrences and advances their cursor together. Bound work per tick so
// a long outage cannot monopolize the database. Skip allows two seconds of timer jitter.
func (s *Store) Tick(c context.Context) error {
	return s.transaction(c, func(t *sql.Tx, now int64) error {
		for range 100 {
			var a Schedule
			var q string
			var b []byte
			var p, max int
			var ttl int64
			e := t.QueryRow("SELECT id,queue,body,priority,next,interval_ms,policy,ttl,maximum FROM schedules WHERE next<=? ORDER BY next,id LIMIT 1", now).Scan(&a.ID, &q, &b, &p, &a.Next, &a.Every, &a.Policy, &ttl, &max)
			if errors.Is(e, sql.ErrNoRows) {
				break
			}
			if e != nil {
				return e
			}
			due := a.Next
			if a.Policy == "coalesce" || a.Policy == "skip" {
				due += (now - due) / a.Every * a.Every
			}
			// Jump past expired slots without replaying months of useless work.
			if ttl > 0 && due+ttl <= now {
				due += ((now-ttl-due)/a.Every + 1) * a.Every
			}
			next := due
			if due <= now {
				next += a.Every
				if a.Policy != "skip" || now-due <= 2000 {
					body, e := s.open(q, a.ID, b)
					if e != nil {
						return e
					}
					id := rand.Text()
					if e = insert(t, id, q, s.seal(q, id, body), p, due, ttl, max, a.ID); e != nil {
						return e
					}
				}
			}
			if _, e = t.Exec("UPDATE schedules SET next=? WHERE id=?", next, a.ID); e != nil {
				return e
			}
		}
		for range 100 {
			var id, q string
			var attempts, max int
			var expires int64
			e := t.QueryRow("SELECT id,queue,attempts,maximum,expires FROM jobs WHERE (state='leased' AND until_ms<=?) OR (expires>0 AND expires<=? AND finished IS NULL)", now, now).Scan(&id, &q, &attempts, &max, &expires)
			if errors.Is(e, sql.ErrNoRows) {
				break
			}
			if e != nil {
				return e
			}
			if e = s.finish(t, id, q, "retry", attempts, max, expires, now); e != nil {
				return e
			}
		}
		_, e := t.Exec("DELETE FROM jobs WHERE rowid IN (SELECT rowid FROM jobs WHERE finished<=? ORDER BY finished LIMIT 500)", now-s.retention)
		return e
	})
}

type Delivery struct {
	Expires    int64           `json:"expires_ms,omitempty"`
	ID         string          `json:"id"`
	Payload    json.RawMessage `json:"payload"`
	Token      string          `json:"lease"`
	Until      int64           `json:"until_ms"`
	Attempt    int             `json:"attempt"`
	Schedule   string          `json:"schedule_id,omitempty"`
	Occurrence int64           `json:"scheduled_ms"`
}

func (s *Store) Claim(c context.Context, actor, q string, seconds int) (d *Delivery, err error) {
	if seconds < 5 || seconds > 900 {
		return nil, Invalid
	}
	err = s.transaction(c, func(t *sql.Tx, now int64) error {
		var v Delivery
		var b []byte
		var exp int64
		e := t.QueryRow("SELECT id,body,attempts,expires,schedule,occurrence FROM jobs WHERE queue=? AND state='waiting' AND due<=? AND (expires=0 OR expires>?) ORDER BY priority DESC,due,rowid LIMIT 1", q, now, now).Scan(&v.ID, &b, &v.Attempt, &exp, &v.Schedule, &v.Occurrence)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		v.Payload, e = s.open(q, v.ID, b)
		if e != nil {
			return e
		}
		v.Token = rand.Text()
		v.Attempt++
		v.Until = now + int64(seconds)*1000
		if exp > 0 {
			v.Expires = exp
			v.Until = min(exp, v.Until)
		}
		_, e = t.Exec("UPDATE jobs SET state='leased',attempts=?,worker=?,token=?,until_ms=? WHERE id=?", v.Attempt, actor, v.Token, v.Until, v.ID)
		if e != nil {
			return e
		}
		d = &v
		return count(t, q, "claimed")
	})
	return
}
func (s *Store) Settle(c context.Context, actor, q, id, token, action string) error {
	if action != "ack" && action != "retry" && action != "renew" {
		return Invalid
	}
	return s.transaction(c, func(t *sql.Tx, now int64) error {
		var n, m int
		var exp int64
		e := t.QueryRow("SELECT attempts,maximum,expires FROM jobs WHERE queue=? AND id=? AND worker=? AND token=? AND state='leased' AND until_ms>?", q, id, actor, token, now).Scan(&n, &m, &exp)
		if errors.Is(e, sql.ErrNoRows) {
			return Conflict
		}
		if e != nil {
			return e
		}
		if action == "renew" {
			until := now + 900000
			if exp > 0 {
				until = min(until, exp)
			}
			_, e = t.Exec("UPDATE jobs SET until_ms=? WHERE id=?", until, id)
			return e
		}
		return s.finish(t, id, q, action, n, m, exp, now)
	})
}

// Expiry beats retries. Acknowledgement and expiry remove content immediately.
// Dead letters retain ciphertext until an authorized operator redrives or discards them.
func (s *Store) finish(t *sql.Tx, id, q, action string, n, m int, exp, now int64) error {
	state := "done"
	var finished any = now
	due := now
	clear := true
	if exp > 0 && exp <= now {
		state = "expired"
	} else if action == "retry" {
		finished = nil
		clear = false
		if n >= m {
			state = "dead"
		} else {
			state = "waiting"
			due += min(int64(3600000), int64(1000)<<max(0, n-1))
		}

	}
	_, e := t.Exec("UPDATE jobs SET state=?,finished=?,due=?,body=CASE WHEN ? THEN NULL ELSE body END,worker=NULL,token=NULL,until_ms=NULL WHERE id=?", state, finished, due, clear, id)
	if e != nil {
		return e
	}
	if state != "waiting" {
		if e = s.complete(t, id, state, now); e != nil {
			return e
		}
	}
	return count(t, q, state)
}

// Consume the callback in the same transaction as the first terminal
// transition. Redriving a dead letter cannot reopen a finished workflow.
func (s *Store) complete(tx *sql.Tx, id, state string, now int64) error {
	var target, corr string
	err := tx.QueryRow("DELETE FROM callbacks WHERE id=? RETURNING target,correlation", id).Scan(&target, &corr)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	outcome := map[string]string{"done": "completed", "expired": "expired", "dead": "failed", "discarded": "cancelled"}[state]
	raw, err := json.Marshal(map[string]string{"type": "job.terminal.v1", "correlation_id": corr, "job_id": id, "outcome": outcome})
	if err != nil {
		return err
	}
	job := rand.Text()
	return insert(tx, job, target, s.seal(target, job, raw), 0, now, 0, 30, "")
}
func (s *Store) Manage(c context.Context, q, id, action string) error {
	return s.transaction(c, func(t *sql.Tx, now int64) error {
		var r sql.Result
		var e error
		switch action {
		case "stop":
			r, e = t.Exec("DELETE FROM schedules WHERE queue=? AND id=?", q, id)
			if e == nil {
				n, err := r.RowsAffected()
				if err != nil {
					return err
				}
				if n == 0 {
					return Missing
				}
				_, e = t.Exec("INSERT INTO jobs(id,queue,priority,due,expires,maximum,state,finished) VALUES(?,?,0,?,0,1,'stopped',?)", id, q, now, now)
			}
		case "redrive":
			r, e = t.Exec("UPDATE jobs SET state='waiting',attempts=0,due=? WHERE queue=? AND id=? AND state='dead' AND (expires=0 OR expires>?)", now, q, id, now)
		case "discard":
			r, e = t.Exec("UPDATE jobs SET state='discarded',finished=?,body=NULL WHERE queue=? AND id=? AND state IN ('dead','waiting')", now, q, id)
		default:
			return Invalid
		}
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return Missing
		}
		if action == "discard" {
			if e = s.complete(t, id, "discarded", now); e != nil {
				return e
			}
		}
		return count(t, q, action)
	})
}

type Entry struct {
	ID       string `json:"id"`
	State    string `json:"state"`
	Time     int64  `json:"time_ms"`
	Attempts int    `json:"attempts"`
}

func (s *Store) List(c context.Context, q, kind, after string) ([]Entry, error) {
	query := "SELECT id,state,due,attempts FROM jobs WHERE state='dead' AND queue=? AND id>? ORDER BY id LIMIT 100"
	if kind == "schedules" {
		query = "SELECT id,policy,next,0 FROM schedules WHERE queue=? AND id>? ORDER BY id LIMIT 100"
	} else if kind != "dead" {
		return nil, Invalid
	}
	rows, e := s.db.QueryContext(c, query, q, after)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Entry{}
	for rows.Next() {
		var v Entry
		if e = rows.Scan(&v.ID, &v.State, &v.Time, &v.Attempts); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

type Counts struct{ Jobs, Events map[string]int }

// Snapshot keeps current job states separate from lifetime event counts.
func (s *Store) Snapshot(c context.Context) (map[string]Counts, error) {
	rows, e := s.db.QueryContext(c, "SELECT queue,state,count(*) FROM jobs WHERE finished IS NULL GROUP BY queue,state UNION ALL SELECT queue,'scheduled',count(*) FROM schedules GROUP BY queue")
	if e != nil {
		return nil, e
	}
	out := map[string]Counts{}
	get := func(q string) Counts {
		if _, ok := out[q]; !ok {
			out[q] = Counts{map[string]int{}, map[string]int{}}
		}
		return out[q]
	}
	for rows.Next() {
		var q, k string
		var n int
		if e = rows.Scan(&q, &k, &n); e != nil {
			rows.Close()
			return nil, e
		}
		get(q).Jobs[k] = n
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	rows, e = s.db.QueryContext(c, "SELECT queue,event,n FROM counters")
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for rows.Next() {
		var q, k string
		var n int
		if e = rows.Scan(&q, &k, &n); e != nil {
			return nil, e
		}
		get(q).Events[k] = n
	}
	return out, rows.Err()
}

func (s *Store) Metrics(c context.Context) (string, error) {
	snapshot, err := s.Snapshot(c)
	if err != nil {
		return "", err
	}
	jobs := "# TYPE queue_jobs gauge\n"
	events := "# TYPE queue_events_total counter\n"
	for q, v := range snapshot {
		for k, n := range v.Jobs {
			jobs += fmt.Sprintf("queue_jobs{queue=%q,state=%q} %d\n", q, k, n)
		}
		for k, n := range v.Events {
			events += fmt.Sprintf("queue_events_total{queue=%q,event=%q} %d\n", q, k, n)
		}
	}
	return jobs + events, nil
}

// Lookup scopes receipts to the submitting identity, even for shared queues.
// Only coarse status is exposed, never payloads or the worker's lease.
func (s *Store) Lookup(c context.Context, actor, q, id string) (Entry, error) {
	var v Entry
	e := s.db.QueryRowContext(c, `SELECT sub.id,COALESCE(j.state,'scheduled'),COALESCE(j.finished,j.until_ms,j.due,s.next),COALESCE(j.attempts,0)
 FROM submissions sub LEFT JOIN jobs j ON j.id=sub.id LEFT JOIN schedules s ON s.id=sub.id
 WHERE sub.actor=? AND sub.queue=? AND sub.id=?`, actor, q, id).Scan(&v.ID, &v.State, &v.Time, &v.Attempts)
	if errors.Is(e, sql.ErrNoRows) {
		return v, Missing
	}
	return v, e
}

// Heartbeat is used only by a split broker. API-only replicas must never
// report healthy solely because the HTTP listener is alive.
func (s *Store) Heartbeat(c context.Context) error {
	_, err := s.db.ExecContext(c, "INSERT OR REPLACE INTO heartbeat VALUES(1,?)", s.now().Unix())
	return err
}
func (s *Store) SchedulerReady(c context.Context) bool {
	var tick int64
	if s.db.QueryRowContext(c, "SELECT tick FROM heartbeat WHERE id=1").Scan(&tick) != nil {
		return false
	}
	age := s.now().Unix() - tick
	return age >= 0 && age < 10
}
