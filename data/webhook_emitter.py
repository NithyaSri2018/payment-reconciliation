#!/usr/bin/env python3
"""Replays payment gateway events to YOUR webhook endpoint, the way a real gateway would.

Usage:
    python3 webhook_emitter.py --url http://localhost:8000/webhooks/payments --secret mysecret

Each request:
    POST <url>
    Content-Type: application/json
    X-Event-Id: <unique event id>
    X-Signature: hex(HMAC_SHA256(secret, raw_request_body))

Body:
    {"id": "evt_...", "type": "payment.captured" | "payment.failed" | "refund.processed" | "refund.failed",
     "created_at": "<ISO time>", "data": {"gateway": ..., "payment_id": ..., "order_id": ..., "amount": ..., "refund_id"?: ...}}

Like real gateways, this sender does not promise perfect delivery. Your endpoint should be ready for that.
A response other than 2xx is treated as a failure and retried later.

Standard library only. Python 3.9+.
"""
import argparse
import hashlib
import hmac
import json
import random
import time
import urllib.error
import urllib.request
from pathlib import Path


def sign(secret, body):
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def send(url, secret, evt, tamper=False, timeout=10):
    body = json.dumps(evt, separators=(",", ":")).encode()
    sig = sign(secret, body)
    if tamper:
        sig = sign(secret + "x", body)
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json", "X-Event-Id": evt["id"], "X-Signature": sig,
        "User-Agent": "MockGateway-Webhooks/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--secret", required=True)
    ap.add_argument("--events", default=str(Path(__file__).with_name("webhook_events.jsonl")))
    ap.add_argument("--limit", type=int, default=0, help="send only the first N events (0 = all)")
    ap.add_argument("--delay", type=float, default=0.0, help="seconds between requests")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    rng = random.Random(a.seed)

    raw = [json.loads(l) for l in open(a.events)]
    if a.limit:
        raw = raw[: a.limit]
    events = []
    for i, e in enumerate(raw):
        data = {k: v for k, v in e.items() if k not in ("event", "at")}
        events.append({"id": f"evt_{a.seed}_{i:06d}", "type": e["event"], "created_at": e["at"], "data": data})

    # Real-world delivery: some events arrive late (out of order), some arrive more than once.
    queue = []
    for evt in events:
        queue.append((evt, False))
    for _ in range(max(1, len(events) // 40)):
        i = rng.randrange(len(queue) - 1)
        j = min(len(queue) - 1, i + rng.randint(1, 25))
        queue[i], queue[j] = queue[j], queue[i]
    for evt in rng.sample(events, max(1, len(events) // 30)):
        queue.insert(min(len(queue), rng.randrange(len(queue)) + 1), (evt, False))
    queue.insert(rng.randrange(len(queue)), ({"id": "evt_forged_000001", "type": "payment.captured",
                                              "created_at": events[0]["created_at"],
                                              "data": {"gateway": "razorpay", "payment_id": "pay_FORGED000000001",
                                                       "order_id": "PG100001", "amount": 99999.0}}, True))

    ok = fail = 0
    retry = []
    for evt, tamper in queue:
        code = send(a.url, a.secret, evt, tamper)
        if 200 <= code < 300:
            ok += 1
        else:
            fail += 1
            if not tamper:
                retry.append(evt)
        if a.delay:
            time.sleep(a.delay)
    for attempt in range(1, 4):
        if not retry:
            break
        time.sleep(2 ** attempt)
        pending, retry = retry, []
        for evt in pending:
            code = send(a.url, a.secret, evt)
            if 200 <= code < 300:
                ok += 1
            else:
                retry.append(evt)
    print(f"Delivered {len(queue)} requests. 2xx responses: {ok}. Non-2xx: {fail}. Still failing after retries: {len(retry)}.")


if __name__ == "__main__":
    main()
