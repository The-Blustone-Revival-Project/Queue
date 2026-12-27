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
		{"guild-chat-4", `{"type":"guild.expel.v1","world":"4","guild":"7","membership":"join1","pvid":"42"}`, 300, 0, true},
		{"guild-chat-4", `{"type":"guild.expel.v1","world":"1","guild":"7","membership":"join1","pvid":"42"}`, 300, 0, false},
		{"guild-fuel-4", `{"type":"guild.request_fuel.v1","world":"4","guild":"7","membership":"join1","pvid":"42"}`, 120, 0, true},
		{"account-delete-game-chat", `{"type":"game_chat.erase.v1","pvid":"42"}`, 0, 0, true},
		{"account-delete-game-chat", `{"type":"game_chat.erase.v1","pvid":"42","discord_user_id":"123"}`, 0, 0, false},
		{"export-game-chat", `{"type":"game_chat.export.v1","part_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","pvid":"42"}`, 300, 0, true},
		{"game-chat-revoke", `{"type":"chat.revoke.v1","id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, 600, 0, true},
		{"player-statistics-world-4", `{"type":"player.statistics.v1","server_id":"4","pvid":"42","revision":"1","snapshot":"e30"}`, 86400, 0, true},
		{"player-statistics-world-4", `{"type":"player.statistics.v1","server_id":"1","pvid":"42","revision":"1","snapshot":"e30"}`, 86400, 0, false},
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
