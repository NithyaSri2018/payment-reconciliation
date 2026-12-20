"""FastAPI service: webhook receiver + live reconciliation + exceptions export + dashboard.

Environment
  WEBHOOK_SECRET   shared HMAC secret (required; with no secret every webhook is refused - never trust the unverifiable)
  DATA_DIR         folder holding the month's files           (default: ./data)
  DB_PATH          SQLite file for webhook events             (default: ./var/recon.db)
  OUTPUT_DIR       where exceptions.csv is written            (default: ./output)
  ADMIN_TOKEN      if set, required (X-Admin-Token) to upload files or force a rebuild
"""
from __future__ import annotations

import logging
import os
import threading
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles

from .ingest import FILES, load_dataset
from .recon import CSV_COLUMNS, reconcile_dataset
from .webhooks import MAX_BODY, WebhookStore, parse_body, verify_signature

log = logging.getLogger("recon.app")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

BASE = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("DATA_DIR", BASE / "data"))
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", BASE / "output"))
DB_PATH = os.environ.get("DB_PATH", str(BASE / "var" / "recon.db"))

app = FastAPI(title="Payment reconciliation", version="1.0")
store = WebhookStore(DB_PATH)
_lock = threading.RLock()
_cache = {"key": None, "result": None, "dataset": None}


def _secret() -> str:
    return os.environ.get("WEBHOOK_SECRET", "")


def _data_sig():
    sig = []
    for fname in FILES.values():
        p = DATA_DIR / fname
        sig.append((fname, p.stat().st_mtime_ns, p.stat().st_size) if p.exists() else (fname, 0, 0))
    return tuple(sig)


def current():
    """Reconcile lazily: only recompute when the data files or the webhook log changed."""
    with _lock:
        key = (_data_sig(), store.version())
        if _cache["key"] != key:
            ds = load_dataset(DATA_DIR)
            res = reconcile_dataset(ds, extra_events=store.events())
            _cache.update(key=key, result=res, dataset=ds)
            try:
                OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
                (OUTPUT_DIR / "exceptions.csv").write_text(res.to_csv(), encoding="utf-8", newline="")
            except OSError as e:  # read-only filesystem is fine; the API export still works
                log.warning("could not write exceptions.csv: %s", e)
        return _cache["result"]


def _require_admin(token):
    want = os.environ.get("ADMIN_TOKEN")
    if want and token != want:
        raise HTTPException(401, "admin token required")


# --------------------------------------------------------------------------- webhooks
@app.post("/webhooks/payments")
async def webhook(request: Request,
                  x_signature: str = Header(default=None), x_event_id: str = Header(default=None)):
    raw = await request.body()
    if len(raw) > MAX_BODY:
        raise HTTPException(413, "body too large")
    secret = _secret()
    if not secret:
        log.error("WEBHOOK_SECRET is not configured; refusing webhook")
        raise HTTPException(503, "webhook secret not configured")
    # 1. authenticate the raw bytes BEFORE parsing or trusting anything in them
    if not verify_signature(secret, raw, x_signature):
        store.reject("bad_signature", x_event_id or "", raw)
        raise HTTPException(401, "invalid signature")
    # 2. validate
    try:
        body_id, ev, body = parse_body(raw)
    except ValueError as e:
        reason = str(e)
        store.reject(reason, x_event_id or "", raw)
        if reason.startswith("unsupported_type"):
            return JSONResponse({"status": "ignored", "reason": reason}, status_code=200)  # ack: retrying won't help
        raise HTTPException(400, reason)
    event_id = x_event_id or body_id
    if not event_id:
        store.reject("missing_event_id", "", raw)
        raise HTTPException(400, "missing event id")
    # 3. idempotent store (duplicates are acknowledged with 2xx so the sender stops retrying)
    status = store.record(event_id, ev, raw.decode())
    return {"status": status, "event_id": event_id}


@app.get("/webhooks/stats")
def webhook_stats():
    return store.stats()


# --------------------------------------------------------------------------- reconciliation API
@app.get("/health")
def health():
    return {"ok": True, "webhook_secret_configured": bool(_secret()), "data_dir": str(DATA_DIR)}


@app.get("/summary")
def summary():
    s = dict(current().summary)
    s["webhooks"] = store.stats()
    return s


@app.get("/exceptions")
def exceptions(issue_type: str = None, severity: str = None, q: str = None,
               min_amount: float = 0, limit: int = Query(500, le=5000), offset: int = 0):
    rows = [e.as_dict() for e in current().exceptions]
    if issue_type:
        rows = [r for r in rows if r["issue_type"] == issue_type]
    if severity:
        rows = [r for r in rows if r["severity"] == severity]
    if min_amount:
        rows = [r for r in rows if r["amount"] >= min_amount]
    if q:
        ql = q.lower()
        rows = [r for r in rows if ql in (r["order_id"] + " " + r["payment_id"] + " " + r["explanation"]
                                            + " " + r["issue_type"]).lower()]
    return {"total": len(rows), "items": rows[offset: offset + limit]}


@app.get("/export")
@app.get("/exceptions.csv")
def export_csv():
    return Response(current().to_csv(), media_type="text/csv",
                    headers={"Content-Disposition": 'attachment; filename="exceptions.csv"'})


@app.get("/orders/{order_id}")
def order(order_id: str):
    v = current().order_view(order_id)
    if v["order"] is None and not v["payments"]:
        raise HTTPException(404, "unknown order")
    return v


@app.get("/payments/{payment_id}")
def payment(payment_id: str):
    st = store.payment_state(payment_id)
    res = current()
    p = res._recon.payments.get(payment_id)
    if st is None and p is None:
        raise HTTPException(404, "unknown payment")
    return {"webhook_state": st,
            "record": None if p is None else {"gateway": p.gateway, "order_id": p.order_id, "status": p.status,
                                              "amount": p.amount_p / 100, "source": p.source}}


@app.put("/data/{filename}")
async def upload(filename: str, request: Request, x_admin_token: str = Header(default=None)):
    """Drop in a new month's file (raw body = file bytes). Next request reconciles it; no code change needed."""
    _require_admin(x_admin_token)
    if filename not in FILES.values():
        raise HTTPException(400, f"expected one of: {', '.join(FILES.values())}")
    body = await request.body()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_DIR / filename).write_bytes(body)
    return {"saved": filename, "bytes": len(body)}


@app.post("/reconcile")
def rebuild(x_admin_token: str = Header(default=None)):
    _require_admin(x_admin_token)
    with _lock:
        _cache["key"] = None
    res = current()
    return {"exceptions": len(res.exceptions), "tie_out_ok": res.summary["order_value"]["tie_out_ok"]}


# --------------------------------------------------------------------------- dashboard
STATIC = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC / "index.html")
