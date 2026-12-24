"""Synthetic jobs only. Use a disposable, empty workflow stack."""
import secrets
import time
from functools import partial
from testclient import call as request

call = partial(request, directory=".local/workflows")
paths = [
    ("backup", "scheduler", "backup", {"type":"backup.run.v1"}),
    ("notification", "pv", "chat", {"type":"notification.dm.v1", "kind":"maintenance_reminder", "recipient_discord_id":"123"}),
    ("account-export", "pv", "export", {"type":"account.export.v1","request_id":"test-export"}),
    ("account-delete", "pv", "erasure", {"type":"account.delete.v1","request_id":"test-delete"}),
    ("account-delete-chat","erasure","chat",{"type":"discord_user.erasure_requested.v1","discord_user_id":"123","event_id":"a"*43,"created_at":"2026-01-01T00:00:00Z"}),
    ("account-delete-world-4","erasure","world-4",{"type":"player.erasure_requested.v1","pvid":"42"}),
]
for q, publisher, worker, payload in paths:
    root = "/v1/"+q+"/"
    key = secrets.token_hex(16)
    job = {"payload":payload}
    call(publisher,root+"submit",{"payload":dict(payload,unexpected="blocked")},400,key)
    if q != "notification":
        call(publisher,root+"submit",dict(job,ttl_seconds=5),400,key)
    receipt = call(publisher,root+"submit",job,key=key)
    assert call(publisher,root+"submit",job,key=key)["replayed"]
    for other in {row[2] for row in paths} - {worker}:
        call(other,root+"claim",{},403)
    item = call(worker,root+"claim",{})
    assert item["payload"] == payload and item["id"] == receipt["id"]
    assert "expires_ms" not in item
    call(worker,root+"jobs/"+item["id"]+"/ack",{"lease":item["lease"]},204)
    print(q, "passed")

root = "/v1/notification/"
job = {"payload":paths[1][3], "ttl_seconds":2}
key = secrets.token_hex(16)
receipt = call("pv",root+"submit",job,key=key)
call("pv",root+"submit",dict(job,ttl_seconds=300),409,key)
item = call("chat",root+"claim",{})
assert item["expires_ms"] == item["until_ms"] == item["scheduled_ms"] + 2000
call("chat",root+"jobs/"+item["id"]+"/retry",{"lease":item["lease"]},204)
time.sleep(3)
call("chat",root+"claim",{},204)
assert call("pv",root+"receipts/"+receipt["id"])["state"] == "expired"
print("per-message notification deadline passed")
