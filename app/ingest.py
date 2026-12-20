"""Load the raw files into one normalised, month-agnostic Dataset.

Normalisation rules (done once, here, so the rule engine never thinks about units):
  * money   -> integer paise
  * times   -> timezone-aware datetimes (IST for display, UTC where the source is UTC)
  * dates   -> datetime.date
Every loader tolerates missing files / blank cells / odd spacing instead of crashing, and logs what it skipped.
"""
from __future__ import annotations

import csv
import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Optional

log = logging.getLogger("recon.ingest")

IST = timezone(timedelta(hours=5, minutes=30))
UTC = timezone.utc

FILES = {
    "orders": "store_orders.csv",
    "rzp_payments": "razorpay_payments.csv",
    "cf_payments": "cashfree_payments.csv",
    "refunds": "refunds.csv",
    "chargebacks": "chargebacks.csv",
    "rzp_settlements": "razorpay_settlements.csv",
    "cf_settlements": "cashfree_settlements.csv",
    "cod": "cod_remittances.csv",
    "bank": "bank_statement.csv",
    "events": "webhook_events.jsonl",
}


# --------------------------------------------------------------------------- records
@dataclass
class Order:
    order_id: str
    created: datetime
    total_p: int
    method: str            # prepaid | cod | none
    gateway: str
    fin_status: str
    delivered: Optional[datetime]
    tags: str = ""


@dataclass
class Payment:
    pid: str
    gateway: str           # razorpay | cashfree
    order_id: str
    amount_p: int
    status: str            # captured | failed
    method: str
    fee_p: int
    tax_p: int
    ts: datetime
    source: str = "file"   # file | webhook


@dataclass
class SItem:
    gateway: str
    batch_id: str
    type: str              # payment | refund | adjustment
    entity_id: str
    amount_p: int          # as given in the file (refund / adjustment negative)
    fee_p: int
    tax_p: int
    on: date
    utr: str

    @property
    def net_p(self) -> int:
        return self.amount_p - self.fee_p - self.tax_p


@dataclass
class Refund:
    rid: str
    gateway: str
    order_id: str
    pid: str
    amount_p: int
    status: str            # processed | failed
    ts: Optional[datetime]
    source: str = "file"


@dataclass
class Chargeback:
    did: str
    gateway: str
    pid: str
    amount_p: int
    reason: str
    status: str            # open | won | lost
    opened: Optional[date]


@dataclass
class CodRow:
    courier: str
    awb: str
    order_id: str
    collected_p: int
    remitted_p: int
    ref: str
    on: Optional[date]


@dataclass
class BankLine:
    on: Optional[date]
    narration: str
    credit_p: int
    debit_p: int
    balance_p: Optional[int]


@dataclass
class Event:
    event_id: str
    type: str              # payment.captured | payment.failed | refund.processed | refund.failed
    gateway: str
    pid: str
    order_id: str
    amount_p: int
    refund_id: str
    time: datetime         # UTC aware
    source: str = "file"   # file | webhook

    @property
    def biz_key(self) -> str:
        return f"{self.type}|{self.gateway}|{self.pid}|{self.refund_id}"


@dataclass
class Dataset:
    orders: dict = field(default_factory=dict)
    payments: dict = field(default_factory=dict)       # pid -> Payment (file only)
    settle_items: list = field(default_factory=list)
    refunds: dict = field(default_factory=dict)        # rid -> Refund (file only)
    chargebacks: list = field(default_factory=list)
    cod: list = field(default_factory=list)
    bank: list = field(default_factory=list)
    events: list = field(default_factory=list)         # Events found in the data dir (trusted local file)
    warnings: list = field(default_factory=list)


# --------------------------------------------------------------------------- parsing helpers
def paise(v) -> int:
    """'1,234.50' / 1234.5 / '' -> integer paise (rounded half up, never float-drifts)."""
    if v is None:
        return 0
    s = str(v).strip().replace(",", "")
    if not s or s.lower() in ("nan", "none", "null"):
        return 0
    try:
        return int((Decimal(s) * 100).quantize(Decimal("1"), rounding="ROUND_HALF_UP"))
    except InvalidOperation:
        return 0


def whole(v) -> int:
    """Value that is already in paise (Razorpay files)."""
    s = str(v if v is not None else "").strip().replace(",", "")
    if not s:
        return 0
    try:
        return int(Decimal(s))
    except InvalidOperation:
        return 0


_DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%d-%b-%Y", "%Y/%m/%d", "%d %b %Y", "%m/%d/%Y")
_DT_FORMATS = ("%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S",
               "%d-%m-%Y %H:%M", "%Y-%m-%d %H:%M")


def parse_date(s) -> Optional[date]:
    s = (s or "").strip()
    if not s:
        return None
    for f in _DATE_FORMATS:
        try:
            return datetime.strptime(s, f).date()
        except ValueError:
            pass
    dt = parse_dt(s)
    return dt.date() if dt else None


def parse_dt(s, default_tz=IST) -> Optional[datetime]:
    s = (s or "").strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=default_tz)
    except ValueError:
        pass
    for f in _DT_FORMATS:
        try:
            return datetime.strptime(s, f).replace(tzinfo=default_tz)
        except ValueError:
            pass
    return None


def _rows(path: Path):
    """Yield dict rows with stripped, lower-cased headers; [] if the file is absent."""
    if not path.exists():
        log.warning("missing file %s", path.name)
        return []
    with open(path, newline="", encoding="utf-8-sig") as fh:
        rdr = csv.DictReader(fh)
        out = []
        for raw in rdr:
            out.append({(k or "").strip().lower(): (v or "").strip() for k, v in raw.items()})
        return out


def _g(row, *names, default=""):
    for n in names:
        if n in row and row[n] != "":
            return row[n]
    return default


# --------------------------------------------------------------------------- loaders
def load_orders(d: Path):
    out = {}
    for r in _rows(d / FILES["orders"]):
        oid = _g(r, "order_id")
        created = parse_dt(_g(r, "created_at"))
        if not oid or created is None:
            continue
        out[oid] = Order(
            order_id=oid, created=created, total_p=paise(_g(r, "total")),
            method=_g(r, "payment_method").lower(), gateway=_g(r, "gateway").lower(),
            fin_status=_g(r, "financial_status").lower(), delivered=parse_dt(_g(r, "delivered_at")),
            tags=_g(r, "tags"))
    return out


def load_payments(d: Path):
    out = {}
    for r in _rows(d / FILES["rzp_payments"]):
        pid = _g(r, "id")
        if not pid:
            continue
        try:
            ts = datetime.fromtimestamp(int(float(_g(r, "created_at", default="0"))), UTC)
        except ValueError:
            continue
        out[pid] = Payment(pid, "razorpay", _g(r, "order_receipt"), whole(_g(r, "amount")),
                           "captured" if _g(r, "status").lower() == "captured" else "failed",
                           _g(r, "method"), whole(_g(r, "fee")), whole(_g(r, "tax")), ts)
    for r in _rows(d / FILES["cf_payments"]):
        pid = _g(r, "cf_payment_id")
        ts = parse_dt(_g(r, "payment_time"), IST)
        if not pid or ts is None:
            continue
        out[pid] = Payment(pid, "cashfree", _g(r, "order_id"), paise(_g(r, "payment_amount")),
                           "captured" if _g(r, "payment_status").upper() == "SUCCESS" else "failed",
                           _g(r, "payment_group"), paise(_g(r, "service_charge")), paise(_g(r, "service_tax")), ts)
    return out


def load_settlements(d: Path):
    items = []
    for r in _rows(d / FILES["rzp_settlements"]):
        t = _g(r, "type").lower()
        items.append(SItem("razorpay", _g(r, "settlement_id"), t, _g(r, "entity_id"),
                           whole(_g(r, "amount")), whole(_g(r, "fee")), whole(_g(r, "tax")),
                           parse_date(_g(r, "settled_on")), _g(r, "utr")))
    for r in _rows(d / FILES["cf_settlements"]):
        t = _g(r, "transfer_type").lower()
        items.append(SItem("cashfree", _g(r, "settlement_id"), t, _g(r, "reference_id"),
                           paise(_g(r, "amount")), paise(_g(r, "service_charge")), paise(_g(r, "service_tax")),
                           parse_date(_g(r, "settlement_date")), _g(r, "utr_no")))
    return [i for i in items if i.utr and i.type in ("payment", "refund", "adjustment")]


def load_refunds(d: Path):
    out = {}
    for r in _rows(d / FILES["refunds"]):
        rid = _g(r, "refund_id")
        if rid:
            out[rid] = Refund(rid, _g(r, "gateway").lower(), _g(r, "order_id"), _g(r, "payment_id"),
                              paise(_g(r, "amount")), _g(r, "status").lower(), parse_dt(_g(r, "created_at")))
    return out


def load_chargebacks(d: Path):
    return [Chargeback(_g(r, "dispute_id"), _g(r, "gateway").lower(), _g(r, "payment_id"),
                       paise(_g(r, "amount")), _g(r, "reason"), _g(r, "status").lower(),
                       parse_date(_g(r, "opened_at"))) for r in _rows(d / FILES["chargebacks"])
            if _g(r, "dispute_id")]


def load_cod(d: Path):
    return [CodRow(_g(r, "courier"), _g(r, "awb"), _g(r, "order_id"), paise(_g(r, "cod_collected")),
                   paise(_g(r, "remitted_amount")), _g(r, "remittance_ref"), parse_date(_g(r, "remittance_date")))
            for r in _rows(d / FILES["cod"])]


def load_bank(d: Path):
    out = []
    for r in _rows(d / FILES["bank"]):
        out.append(BankLine(parse_date(_g(r, "date")), _g(r, "narration"), paise(_g(r, "credit")),
                            paise(_g(r, "debit")), paise(_g(r, "balance")) if _g(r, "balance") else None))
    return out


def event_from_dict(e: dict, event_id: str, source: str) -> Optional[Event]:
    """Accepts both the jsonl file shape and the webhook body shape ({'type','created_at','data':{...}})."""
    try:
        if "data" in e:
            data, etype, at = e["data"], e["type"], e["created_at"]
        else:
            data, etype, at = e, e["event"], e["at"]
        t = parse_dt(str(at), IST)
        if t is None:
            return None
        return Event(event_id=event_id, type=etype, gateway=str(data.get("gateway", "")).lower(),
                     pid=str(data.get("payment_id", "")), order_id=str(data.get("order_id", "")),
                     amount_p=paise(data.get("amount", 0)), refund_id=str(data.get("refund_id", "") or ""),
                     time=t.astimezone(UTC), source=source)
    except (KeyError, TypeError, AttributeError):
        return None


def load_events(d: Path):
    p = d / FILES["events"]
    if not p.exists():
        return []
    out = []
    with open(p, encoding="utf-8") as fh:
        for i, line in enumerate(fh):
            line = line.strip()
            if not line:
                continue
            try:
                ev = event_from_dict(json.loads(line), f"file_{i:06d}", "file")
            except json.JSONDecodeError:
                ev = None
            if ev:
                out.append(ev)
    return out


def load_dataset(data_dir) -> Dataset:
    d = Path(data_dir)
    ds = Dataset(
        orders=load_orders(d), payments=load_payments(d), settle_items=load_settlements(d),
        refunds=load_refunds(d), chargebacks=load_chargebacks(d), cod=load_cod(d), bank=load_bank(d),
        events=load_events(d))
    for key, fname in FILES.items():
        if not (d / fname).exists():
            ds.warnings.append(f"{fname} not found; treated as empty")
    return ds
