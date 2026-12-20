import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import main as appmain
from app.webhooks import WebhookStore, sign

ROOT = Path(__file__).resolve().parent.parent
SECRET = "test-secret"


@pytest.fixture()
def client(tmp_path, monkeypatch):
    store = WebhookStore(str(tmp_path / "t.db"))
    monkeypatch.setattr(appmain, "store", store)
    appmain._cache["key"] = None
    return TestClient(appmain.app), store


def post(client, evt, secret=SECRET, eid=None, raw=None):
    body = raw if raw is not None else json.dumps(evt, separators=(",", ":")).encode()
    return client.post("/webhooks/payments", content=body, headers={
        "X-Event-Id": eid or evt["id"], "X-Signature": sign(secret, body), "Content-Type": "application/json"})


def cap(i, t="2026-11-05T10:00:00+05:30", typ="payment.captured", pid="pay_X1", amount=799.2):
    return {"id": i, "type": typ, "created_at": t,
            "data": {"gateway": "razorpay", "payment_id": pid, "order_id": "PG100001", "amount": amount}}


def test_forged_signature_rejected_and_changes_nothing(client):
    c, store = client
    assert post(c, cap("e1"), secret="wrong").status_code == 401
    assert c.post("/webhooks/payments", json=cap("e2")).status_code == 401      # no signature at all
    assert store.stats()["events_stored"] == 0 and store.stats()["rejected_requests"] == 2


def test_valid_event_stored_and_duplicates_acknowledged_once(client):
    c, store = client
    assert post(c, cap("e1")).json()["status"] == "accepted"
    assert post(c, cap("e1")).status_code == 200                                 # same id re-delivered
    r = post(c, cap("e9"))                                                       # same business event, new id
    assert r.status_code == 200 and r.json()["status"] == "duplicate"
    assert store.stats()["events_stored"] == 1


def test_out_of_order_late_event_cannot_overwrite_newer_state(client):
    c, store = client
    post(c, cap("e2", "2026-11-05T10:05:00+05:30", "payment.captured"))
    post(c, cap("e1", "2026-11-05T10:00:00+05:30", "payment.failed"))            # older, arrives late
    assert store.payment_state("pay_X1")["status"] == "captured"
    post(c, cap("e3", "2026-11-05T10:10:00+05:30", "payment.failed", pid="pay_Y"))
    post(c, cap("e4", "2026-11-05T10:01:00+05:30", "payment.captured", pid="pay_Y"))
    assert store.payment_state("pay_Y")["status"] == "failed"


def test_signed_garbage_is_400_and_unknown_type_is_acked(client):
    c, store = client
    assert post(c, None, raw=b"not json", eid="g1").status_code == 400
    assert post(c, {"id": "u1", "type": "payment.authorized", "created_at": "2026-11-05T10:00:00+05:30",
                    "data": {"payment_id": "p", "amount": 1}}).status_code == 200
    assert store.stats()["events_stored"] == 0


def test_no_secret_configured_refuses_everything(client, monkeypatch):
    c, _ = client
    monkeypatch.delenv("WEBHOOK_SECRET")
    assert post(c, cap("e1")).status_code == 503


def test_live_webhook_changes_reconciliation(client):
    """A refund.failed webhook for an order shows up as an exception without any new month-end file."""
    c, _ = client
    before = c.get("/summary").json()["exceptions"]["by_type"].get("REFUND_FAILED", {"count": 0})["count"]
    evt = {"id": "live1", "type": "refund.failed", "created_at": "2026-11-29T12:00:00+05:30",
           "data": {"gateway": "razorpay", "payment_id": "pay_LIVE", "order_id": "PG100001",
                    "amount": 123.0, "refund_id": "rfnd_LIVE"}}
    assert post(c, evt).status_code == 200
    after = c.get("/summary").json()["exceptions"]["by_type"]["REFUND_FAILED"]["count"]
    assert after == before + 1


def _load_emitter():
    spec = importlib.util.spec_from_file_location("emitter", ROOT / "data" / "webhook_emitter.py")
    m = importlib.util.module_from_spec(spec)
    old, sys.dont_write_bytecode = sys.dont_write_bytecode, True      # never write __pycache__ into data/
    try:
        spec.loader.exec_module(m)
    finally:
        sys.dont_write_bytecode = old
    return m


def test_real_emitter_stream_converges_to_clean_replay(tmp_path, monkeypatch):
    """Replay the shipped emitter (shuffled + duplicated + one forged event); final state must equal an
    ordered, clean replay of the same events."""
    em = _load_emitter()
    events = [json.loads(l) for l in open(ROOT / "data" / "webhook_events.jsonl")]
    sample = events[:600]

    def run(shuffled):
        store = WebhookStore(str(tmp_path / f"{'a' if shuffled else 'b'}.db"))
        monkeypatch.setattr(appmain, "store", store)
        appmain._cache["key"] = None
        tc = TestClient(appmain.app)
        codes = []

        def fake_send(url, secret, evt, tamper=False, timeout=10):
            body = json.dumps(evt, separators=(",", ":")).encode()
            sig = sign(secret + "x" if tamper else secret, body)
            r = tc.post("/webhooks/payments", content=body,
                        headers={"X-Event-Id": evt["id"], "X-Signature": sig, "Content-Type": "application/json"})
            codes.append((tamper, r.status_code))
            return r.status_code

        monkeypatch.setattr(em, "send", fake_send)
        path = tmp_path / "ev.jsonl"
        path.write_text("\n".join(json.dumps(e) for e in sample))
        argv = ["x", "--url", "http://t", "--secret", SECRET, "--events", str(path)]
        if shuffled:
            monkeypatch.setattr(sys, "argv", argv)
            em.main()
        else:                                   # clean: in order, no dupes, no forgery
            for i, e in enumerate(sample):
                data = {k: v for k, v in e.items() if k not in ("event", "at")}
                fake_send("", SECRET, {"id": f"evt_clean_{i}", "type": e["event"], "created_at": e["at"], "data": data})
        return store, codes

    s1, codes = run(True)
    s2, _ = run(False)
    assert all(code == 401 for tamper, code in codes if tamper) and any(t for t, _ in codes)
    assert all(200 <= code < 300 for tamper, code in codes if not tamper)
    assert s1.stats()["events_stored"] == s2.stats()["events_stored"] == len(sample)

    def state(store):
        with sqlite3.connect(store.path) as c:
            return (sorted(c.execute("SELECT payment_id,status,order_id,amount_p FROM payment_state")),
                    sorted(c.execute("SELECT refund_id,status,amount_p FROM refund_state")))
    assert state(s1) == state(s2)
