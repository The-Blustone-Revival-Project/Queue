package queue

import (
	"encoding/json"
	"testing"
	"time"
)

func TestFirstTerminalNotification(t *testing.T) {
	for action, want := range map[string]string{"ack": "completed", "retry": "failed", "discard": "cancelled", "timeout": "expired"} {
		t.Run(action, func(t *testing.T) {
			s, now, path := fixture(t)
			end := now.Add(time.Minute)
			r := req()
			r.Completion = "results"
			r.Correlation = "opaque"
			r.ExpiresAt = &end
			r.Attempts = 1
			job := put(t, s, "once", r)
			switch action {
			case "discard":
				check(t, s.Manage(ctx, "q", job.ID, "discard"))
			case "timeout":
				*now = end
				check(t, s.Tick(ctx))
			default:
				d := claim(t, s)
				check(t, s.Settle(ctx, "w", "q", d.ID, d.Token, action))
				if action == "retry" {
					check(t, s.Manage(ctx, "q", job.ID, "discard"))
				}
			}
			check(t, s.Close())
			resumed, e := Open(path, make([]byte, 32), time.Hour)
			check(t, e)
			defer resumed.Close()
			resumed.now = func() time.Time { return *now }
			d, e := resumed.Claim(ctx, "processor", "results", 5)
			check(t, e)
			if d == nil {
				t.Fatal("lost completion")
			}
			var p map[string]string
			check(t, json.Unmarshal(d.Payload, &p))
			if len(p) != 4 || p["job_id"] != job.ID || p["correlation_id"] != "opaque" || p["outcome"] != want {
				t.Fatal(p)
			}
			next, e := resumed.Claim(ctx, "processor", "results", 5)
			check(t, e)
			if next != nil {
				t.Fatal("duplicate")
			}
		})
	}
}
