package main

import (
	"blustone-queue/internal/queue"
	"encoding/json"
	"testing"
	"time"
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
		{"account-delete-event-world-4", `{"type":"event.erase.v1","pvid":"42"}`, 0, 0, true},
		{"export-event-world-4", `{"type":"event.export.v1","part_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","pvid":"42"}`, 300, 0, false},
		{"account-delete-event-world-4", `{"type":"player.erasure_requested.v1","pvid":"42"}`, 0, 0, false},
		{"account-delete-fulfillment-world-4", `{"type":"fulfillment.erase.v1","pvid":"42"}`, 0, 0, true},
		{"export-fulfillment-world-4", `{"type":"fulfillment.export.v1","part_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","pvid":"42"}`, 300, 0, false},
		{"account-delete-fulfillment-world-4", `{"type":"player.erasure_requested.v1","pvid":"42"}`, 0, 0, false},
		{"account-delete-game-chat", `{"type":"game_chat.erase.v1","pvid":"42"}`, 0, 0, true},
		{"account-delete-game-chat", `{"type":"game_chat.erase.v1","pvid":"42","discord_user_id":"123"}`, 0, 0, false},
		{"export-game-chat", `{"type":"game_chat.export.v1","part_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","pvid":"42"}`, 300, 0, true},
		{"game-chat-revoke", `{"type":"chat.revoke.v1","id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, 600, 0, true},
		{"gameplay-world-4", `{"type":"player.progress.v1","server_id":"4","pvid":"42","revision":"1","projection":"e30","occurred_at":"123"}`, 0, 0, true},
		{"gameplay-world-4", `{"type":"player.progress.v1","server_id":"1","pvid":"42","revision":"1","projection":"e30","occurred_at":"123"}`, 0, 0, false},
		{"supply-world-4", `{"type":"world.supply.v1","message":"Thanks!","starts_at":"0","ends_at":"0","claim_seconds":"604800","server_id":"4","audience":"all","pvid":"0","fuel":"1","free_manda":"0","authority":"abcdefghijklmnopqrstuvwxyz12345678901234567"}`, 300, 0, true},
		{"supply-world-4", `{"type":"world.supply.v1","message":"Thanks!","starts_at":"0","ends_at":"0","claim_seconds":"604800","server_id":"4","audience":"all","pvid":"0","fuel":"0","items":"GC2:3,AIRSHIP_TICKET:2","free_manda":"0","authority":"abcdefghijklmnopqrstuvwxyz12345678901234567"}`, 300, 0, true},
		{"supply-world-4", `{"type":"world.supply.v1","message":"Thanks!","starts_at":"0","ends_at":"0","claim_seconds":"604800","server_id":"4","audience":"all","pvid":"0","fuel":"0","items":"GC2:0","free_manda":"0","authority":"abcdefghijklmnopqrstuvwxyz12345678901234567"}`, 300, 0, false},
		{"supply-world-4", `{"type":"world.supply.v1","message":"Thanks!","starts_at":"0","ends_at":"0","claim_seconds":"604800","server_id":"1","audience":"all","pvid":"0","fuel":"1","free_manda":"0","authority":"abcdefghijklmnopqrstuvwxyz12345678901234567"}`, 300, 0, false},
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
		{"broadcast", `{"type":"notification.broadcast.v1","kind":"platform_unavailable"}`, 300, 0, true},
		{"broadcast", `{"type":"notification.broadcast.v1","kind":"world_announcement","server_id":"4","text":"Welcome"}`, 300, 0, true},
		{"broadcast", `{"type":"notification.broadcast.v1","kind":"platform_maintenance","text":"Update"}`, 300, 0, true},
		{"broadcast", `{"type":"notification.broadcast.v1","kind":"platform_maintenance_started"}`, 300, 0, true},
		{"broadcast", `{"type":"notification.broadcast.v1","kind":"platform_maintenance_completed"}`, 300, 0, true},
		{"notification", `{"type":"notification.dm.v1","recipient_discord_id":"123","kind":"maintenance_reminder"}`, 300, 0, true},
		{"notification", `{"type":"notification.dm.v1","recipient_discord_id":"123","kind":"a","kind":"b"}`, 0, 0, false},
		{"notification", `{"type":"notification.dm.v1","recipient_discord_id":null,"kind":"a"}`, 0, 0, false},
	} {
		if cfg.Contracts[tc.q].accepts(queue.Request{Payload: json.RawMessage(tc.payload), TTL: tc.ttl, Every: tc.every}) != tc.pass {
			t.Error(tc.q, tc.payload)
		}
	}
}

func TestLifecycleRouting(t *testing.T) {
	cfg, err := config("../../config/workflows.json")
	if err != nil {
		t.Fatal(err)
	}
	expiry := time.Now().Add(time.Minute)
	for _, role := range []string{"event", "fulfillment"} {
		name := "export-" + role + "-world-4"
		if !cfg.Contracts[name].accepts(queue.Request{ExpiresAt: &expiry, Payload: json.RawMessage(`{"type":"` + role + `.export.v1","part_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","pvid":"42"}`)}) {
			t.Fatal(name)
		}
	}
}
func TestSupportRequiresDeadlineAndPrivateFields(t *testing.T) {
	cfg, err := config("../../config/workflows.json")
	if err != nil {
		t.Fatal(err)
	}
	expiry := time.Now().AddDate(1, 0, 0)
	r := queue.Request{Payload: json.RawMessage(`{"type":"pv.support.email.v1","reference":"0123456789ABCDEF","reply_to":"sender@example.org","message":"Need help","received_at":"2027-01-01T12:00:00Z"}`)}
	c := cfg.Contracts["pv-support-email"]
	g := cfg.Principals["spiffe://local/mail"]
	if len(g.Consume) != 1 || g.Consume[0] != "pv-support-email" || len(g.Publish)+len(g.Manage) != 0 || g.Metrics {
		t.Fatal("mail must only consume support email")
	}
	if c.accepts(r) {
		t.Fatal("missing deadline")
	}
	r.ExpiresAt = &expiry
	if !c.accepts(r) || cfg.Contracts["notification"].accepts(r) {
		t.Fatal("mail routing")
	}
}

func TestBattleRouting(t *testing.T) {
	c, e := config("../../config/workflows.json")
	if e != nil {
		t.Fatal(e)
	}
	p := c.Contracts["gameplay-world-4"]
	r := queue.Request{Payload: json.RawMessage(`{"type":"fight_club.attack.v1","server_id":"4","pvid":"42","revision":"1","projection":"e30","occurred_at":"123","battle_id":"8","season":"2","result":"win","revenge":"false"}`)}
	if !p.accepts(r) || p.route(c.Contracts, &r) != nil || len(r.Destinations) != 2 {
		t.Fatal("routing")
	}
	var v map[string]string
	if json.Unmarshal(r.Destinations[1].Payload, &v) != nil || len(v) != 8 || v["projection"] != "" || v["battle_id"] != "8" {
		t.Fatal(v)
	}
}
