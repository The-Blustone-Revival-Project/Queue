package main

import (
	"blustone-queue/internal/queue"
	"encoding/json"
	"testing"
)

func TestWorkflowContracts(t *testing.T) {
	cfg, e := config("../../config/workflows.json")
	if e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		q, payload string
		ttl, every int64
		pass       bool
	}{
		{"fixture-reset-world-4", `{"type":"fixture.reset.v1","server_id":"4","pvid":"42"}`, 300, 0, true},
		{"fixture-reset-world-4", `{"type":"fixture.reset.v1","server_id":"1","pvid":"42"}`, 300, 0, false},
		{"fixture-reset-world-4", `{"type":"fixture.reset.v1","server_id":"4","pvid":"42","discord_user_id":"123"}`, 300, 0, false},
		{"fixture-reset-world-4", `{"type":"fixture.reset.v1","server_id":"4","pvid":"42"}`, 300, 60, false},
		{"fixture-reset-world-4", `{"type":"player.erasure_requested.v1","pvid":"42"}`, 300, 0, false},
		{"account-delete-world-4", `{"type":"fixture.reset.v1","server_id":"4","pvid":"42"}`, 0, 0, false},
		{"backup", `{"type":"backup.run.v1"}`, 0, 86400, true},
		{"account-delete", `{"type":"account.delete.v1","request_id":"abc"}`, 1, 0, false},
		{"account-export", `{"type":"account.export.v1","request_id":"abc"}`, 0, 10, false},
		{"account-delete-world-4", `{"type":"player.erasure_requested.v1","pvid":"42","discord_user_id":"123"}`, 0, 0, false},
		{"account-delete-chat", `{"type":"discord_user.erasure_requested.v1","discord_user_id":"123","pvid":"42"}`, 0, 0, false},
		{"notification", `{"type":"notification.dm.v1","recipient_discord_id":"123","kind":"maintenance_reminder"}`, 300, 0, true},
		{"notification", `{"type":"notification.dm.v1","recipient_discord_id":"123","kind":"a","kind":"b"}`, 0, 0, false},
		{"notification", `{"type":"notification.dm.v1","recipient_discord_id":null,"kind":"a"}`, 0, 0, false},
	} {
		if cfg.Contracts[tc.q].accepts(queue.Request{Payload: json.RawMessage(tc.payload), TTL: tc.ttl, Every: tc.every}) != tc.pass {
			t.Error(tc.q, tc.payload)
		}
	}
}
