"""Run only on an isolated dev stack with an empty example queue."""
import http.client
import secrets
import ssl
import time

from testclient import call

try:
    call(None, "/metrics")
except (ssl.SSLError, ConnectionResetError, http.client.RemoteDisconnected):
    pass
else:
    raise RuntimeError("anonymous access")
root = "/v1/example/"
call("worker", "/metrics", expected=403)
call("producer", root+"claim", {}, 403)
call("worker", "/v1/other/claim", {}, 403)
key = secrets.token_hex(16)
job = {"payload": {"action": "demo"}, "max_attempts": 1}
receipt = call("producer", root+"submit", job, key=key)
assert call("producer", root+"submit", job, key=key)["replayed"]
call("producer", root+"submit", {"payload": {}}, 409, key)
item = call("worker", root+"claim", {})
assert item["id"] == receipt["id"] and item["payload"] == job["payload"]
base = root+"jobs/"+item["id"]+"/"
lease = {"lease": item["lease"]}
call("worker", base+"retry", lease, 204)
dead = call("operator", root+"admin/dead")
assert any(d["id"] == item["id"] for d in dead)
call("operator", root+"admin/"+item["id"]+"/redrive", {}, 204)
item = call("worker", root+"claim", {})
call("worker", base+"ack", lease, 409)
call("worker", base+"ack", {"lease": item["lease"]}, 204)
assert call("producer", root+"receipts/"+item["id"])["state"] == "done"
start = time.monotonic()
call("worker", root+"claim", {"wait_seconds": 1}, 204)
assert time.monotonic() - start >= 0.9
assert b"queue_events_total" in call("monitor", "/metrics")
print("mTLS, permissions, idempotency, dead letters, redrive, stale lease, long poll and metrics passed")
