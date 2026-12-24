"""Small mTLS helper for local queue smoke tests."""
import http.client
import json
import ssl

def call(role, path, body=None, expected=200, key=None, directory=".local"):
    ctx = ssl.create_default_context(cafile=directory+"/operator/ca.crt")
    if role:
        root = directory+"/" + role
        ctx.load_cert_chain(root+"/client.crt", root+"/client.key")
    conn = http.client.HTTPSConnection("127.0.0.1", 19443, context=ctx, timeout=8)
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    try:
        conn.request("GET" if body is None else "POST", path,
                     None if body is None else json.dumps(body), headers)
        res = conn.getresponse()
        data = res.read()
        assert res.status == expected, (path, res.status)
        if data and path != "/metrics":
            return json.loads(data)
        return data
    finally:
        conn.close()
