"""Webhook receiver logic: verify -> validate -> store idempotently -> keep order-independent state.

Guarantees
  * A request whose HMAC-SHA256(secret, raw body) does not match X-Signature is rejected (401) and changes nothing.
  * The same event delivered twice (same X-Event-Id, OR the same business event re-sent under a new id) is stored once.
  * Arrival order is irrelevant: per payment / refund the event with the latest event time wins, so a late-arriving
    old event can never overwrite newer state.
  * A webhook is only provisional evidence; reconciliation still requires a settlement + bank credit before it
    counts money as received.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Optional

from .ingest import UTC, Event, event_from_dict

VALID_TYPES = {"payment.captured", "payment.failed", "refund.processed", "refund.failed"}
MAX_BODY = 1_000_000

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  biz_key TEXT NOT NULL UNIQUE,
  type TEXT NOT NULL, gateway TEXT, payment_id TEXT, order_id TEXT, refund_id TEXT,
  amount_p INTEGER, event_time TEXT NOT NULL, received_at TEXT NOT NULL, raw TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS payment_state (
  payment_id TEXT PRIMARY KEY, gateway TEXT, order_id TEXT, amount_p INTEGER, status TEXT,
  event_time TEXT, event_id TEXT);
CREATE TABLE IF NOT EXISTS refund_state (
  refund_id TEXT PRIMARY KEY, gateway TEXT, order_id TEXT, payment_id TEXT, amount_p INTEGER, status TEXT,
  event_time TEXT, event_id TEXT);
CREATE TABLE IF NOT EXISTS rejected (
  id INTEGER PRIMARY KEY AUTOINCREMENT, received_at TEXT, reason TEXT, event_id TEXT, body_sha256 TEXT);
CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, n INTEGER NOT NULL DEFAULT 0);
"""


def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify_signature(secret: str, body: bytes, header: Optional[str]) -> bool:
    """Constant-time check of hex(HMAC_SHA256(secret, raw_body)). Accepts an optional 'sha256=' prefix."""
    if not secret or not header:
        return False
    sig = header.strip()
    if sig.lower().startswith("sha256="):
        sig = sig[7:]
    return hmac.compare_digest(sign(secret, body), sig.lower())


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")


class WebhookStore:
    def __init__(self, path: str):
        self.path = path
        d = os.path.dirname(os.path.abspath(path))
        os.makedirs(d, exist_ok=True)
        self._lock = threading.Lock()
        with self._conn() as c:
            c.executescript(SCHEMA)

    def _conn(self):
        c = sqlite3.connect(self.path, timeout=30)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=NORMAL")
        return c

    # ------------------------------------------------------------------ write path
    def reject(self, reason: str, event_id: str = "", body: bytes = b""):
        with self._lock, self._conn() as c:
            c.execute("INSERT INTO rejected(received_at,reason,event_id,body_sha256) VALUES (?,?,?,?)",
                      (datetime.now(timezone.utc).isoformat(), reason, event_id, hashlib.sha256(body).hexdigest()))
            self._bump(c, "rejected_" + reason.split(":")[0])

    @staticmethod
    def _bump(c, name):
        c.execute("INSERT INTO counters(name,n) VALUES (?,1) ON CONFLICT(name) DO UPDATE SET n=n+1", (name,))

    def record(self, event_id: str, ev: Event, raw: str) -> str:
        """Returns 'accepted' or 'duplicate'. Safe to call any number of times with the same event."""
        with self._lock, self._conn() as c:
            self._bump(c, "received")
            if c.execute("SELECT 1 FROM events WHERE event_id=?", (event_id,)).fetchone():
                self._bump(c, "duplicate_event_id")
                return "duplicate"
            try:
                c.execute(
                    "INSERT INTO events(event_id,biz_key,type,gateway,payment_id,order_id,refund_id,amount_p,"
                    "event_time,received_at,raw) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (event_id, ev.biz_key, ev.type, ev.gateway, ev.pid, ev.order_id, ev.refund_id, ev.amount_p,
                     _iso(ev.time), datetime.now(timezone.utc).isoformat(), raw))
            except sqlite3.IntegrityError:          # same business event, different delivery id
                self._bump(c, "duplicate_business_key")
                return "duplicate"
            self._bump(c, "accepted")
            et = _iso(ev.time)
            if ev.type.startswith("payment."):
                status = "captured" if ev.type == "payment.captured" else "failed"
                c.execute(
                    """INSERT INTO payment_state(payment_id,gateway,order_id,amount_p,status,event_time,event_id)
                       VALUES (?,?,?,?,?,?,?)
                       ON CONFLICT(payment_id) DO UPDATE SET gateway=excluded.gateway, order_id=excluded.order_id,
                         amount_p=excluded.amount_p, status=excluded.status, event_time=excluded.event_time,
                         event_id=excluded.event_id
                       WHERE excluded.event_time > payment_state.event_time
                          OR (excluded.event_time = payment_state.event_time AND excluded.status = 'captured')""",
                    (ev.pid, ev.gateway, ev.order_id, ev.amount_p, status, et, event_id))
            else:
                status = "processed" if ev.type == "refund.processed" else "failed"
                c.execute(
                    """INSERT INTO refund_state(refund_id,gateway,order_id,payment_id,amount_p,status,event_time,event_id)
                       VALUES (?,?,?,?,?,?,?,?)
                       ON CONFLICT(refund_id) DO UPDATE SET gateway=excluded.gateway, order_id=excluded.order_id,
                         payment_id=excluded.payment_id, amount_p=excluded.amount_p, status=excluded.status,
                         event_time=excluded.event_time, event_id=excluded.event_id
                       WHERE excluded.event_time > refund_state.event_time
                          OR (excluded.event_time = refund_state.event_time AND excluded.status = 'processed')""",
                    (ev.refund_id, ev.gateway, ev.order_id, ev.pid, ev.amount_p, status, et, event_id))
            return "accepted"

    # ------------------------------------------------------------------ read path
    def version(self) -> int:
        with self._conn() as c:
            r = c.execute("SELECT COALESCE(MAX(id),0) FROM events").fetchone()
            return r[0]

    def events(self):
        out = []
        with self._conn() as c:
            for eid, raw in c.execute("SELECT event_id, raw FROM events ORDER BY id"):
                ev = event_from_dict(json.loads(raw), eid, "webhook")
                if ev:
                    out.append(ev)
        return out

    def payment_state(self, pid: str):
        with self._conn() as c:
            r = c.execute("SELECT payment_id,gateway,order_id,amount_p,status,event_time FROM payment_state "
                          "WHERE payment_id=?", (pid,)).fetchone()
        return None if not r else {"payment_id": r[0], "gateway": r[1], "order_id": r[2], "amount": r[3] / 100,
                                   "status": r[4], "last_event_time": r[5]}

    def stats(self) -> dict:
        with self._conn() as c:
            counters = dict(c.execute("SELECT name,n FROM counters"))
            n_ev = c.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            by_type = dict(c.execute("SELECT type,COUNT(*) FROM events GROUP BY type"))
            pay = dict(c.execute("SELECT status,COUNT(*) FROM payment_state GROUP BY status"))
            ref = dict(c.execute("SELECT status,COUNT(*) FROM refund_state GROUP BY status"))
            rej = c.execute("SELECT COUNT(*) FROM rejected").fetchone()[0]
        return {"events_stored": n_ev, "by_type": by_type, "payment_states": pay, "refund_states": ref,
                "rejected_requests": rej, "counters": counters}


def parse_body(raw: bytes):
    """-> (event_id, Event, normalised_json) or raises ValueError with a reason."""
    try:
        body = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise ValueError("invalid_json")
    if not isinstance(body, dict) or not isinstance(body.get("data"), dict):
        raise ValueError("invalid_shape")
    etype = body.get("type")
    if etype not in VALID_TYPES:
        raise ValueError(f"unsupported_type:{etype}")
    data = body["data"]
    if not data.get("payment_id") or (etype.startswith("refund.") and not data.get("refund_id")):
        raise ValueError("missing_ids")
    if not isinstance(data.get("amount"), (int, float, str)):
        raise ValueError("invalid_amount")
    ev = event_from_dict(body, str(body.get("id", "")), "webhook")
    if ev is None:
        raise ValueError("invalid_time")
    return str(body.get("id", "")), ev, body
