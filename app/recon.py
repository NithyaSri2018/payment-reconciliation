"""Reconciliation engine.

Evidence ladder (a payment only counts as RECEIVED when every rung exists):
    store order -> gateway capture -> settlement item -> settlement batch (UTR) -> bank credit
COD ladder:
    store order -> delivered -> courier remittance row -> remittance batch -> bank credit

Two tie-outs are produced, both must have a residual of exactly Rs 0.00:
  A) ORDER VALUE   expected = received + in transit + order-linked exceptions
  B) CASH          settlement net (payments - fees - GST - refunds - disputes) = bank credits + missing + short

Nothing here is hard-coded to a month, an order id or a file: the period, as-of date and settlement SLA are derived
from the data, so a new month's files run through the same code.
"""
from __future__ import annotations

import argparse
import csv
import io
import logging
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

from .ingest import IST, Dataset, Event, Payment, Refund, SItem, load_dataset

log = logging.getLogger("recon")

COD_SLA_DAYS = 10            # couriers promise to remit within 10 days of delivery (from the data dictionary)
MIN_GATEWAY_SLA_DAYS = 3     # gateways pay out in 1-2 days; allow a day of grace
INCLUDE_RESOLVED_DUPLICATES = False  # duplicates already refunded in full are resolved, not open exceptions

CSV_COLUMNS = ["issue_type", "order_id", "payment_id", "amount", "explanation"]

# Severity weight (3 = money is missing / customer is owed, 1 = informational risk). priority = weight x rupees.
WEIGHT = {
    "SETTLEMENT_NOT_IN_BANK": 3, "CAPTURED_NOT_SETTLED": 3, "PAID_BUT_NO_CAPTURE": 3, "DUPLICATE_PAYMENT": 3,
    "REFUND_FAILED": 3, "COD_OVERDUE": 3, "COD_SHORT_REMITTANCE": 3, "COD_REMITTANCE_NOT_IN_BANK": 3,
    "CHARGEBACK_NOT_DEDUCTED": 3, "UNMATCHED_BANK_CREDIT": 3, "PREPAID_ORDER_UNPAID": 3, "REFUND_NOT_SETTLED": 3,
    "SETTLED_FAILED_PAYMENT": 3, "UNEXPLAINED_AMOUNT": 3,
    "BANK_SETTLEMENT_SHORT": 2, "COD_BANK_SHORT": 2, "PAYMENT_AMOUNT_MISMATCH": 2, "PAYMENT_WITHOUT_ORDER": 2,
    "CHARGEBACK_LOST": 2, "SETTLED_PAYMENT_UNKNOWN": 2, "SETTLEMENT_AMOUNT_MISMATCH": 2,
    "SETTLEMENT_FEE_MISMATCH": 2, "REFUND_EXCEEDS_PAYMENT": 2, "REFUND_MISSING": 2, "WEBHOOK_STATUS_CONFLICT": 2,
    "COD_AMOUNT_MISMATCH": 2, "COD_REMITTANCE_UNMATCHED": 2, "DUPLICATE_SETTLEMENT": 2, "UNEXPECTED_PAYMENT": 2,
    "SETTLEMENT_UTR_MISMATCH": 2, "BANK_SETTLEMENT_EXCESS": 2, "DUPLICATE_BANK_CREDIT": 2,
    "CHARGEBACK_OPEN": 1, "CHARGEBACK_WRONGLY_DEDUCTED": 2, "REFUND_SETTLED_BUT_FAILED": 2,
    "REFUND_AMOUNT_MISMATCH": 2, "SETTLED_REFUND_UNKNOWN": 2, "ADJUSTMENT_UNKNOWN": 2,
    "COD_DUPLICATE_REMITTANCE": 2, "REFUND_STATUS_CONFLICT": 1,
}
SEVERITY_LABEL = {3: "high", 2: "medium", 1: "low"}


def rs(p: int) -> str:
    return f"Rs {p / 100:,.2f}"


def D(p: int) -> float:
    return round(p / 100, 2)


@dataclass
class Exc:
    issue_type: str
    order_id: str
    payment_id: str
    amount_p: int
    explanation: str
    category: str = "order"     # order-linked | cash-side

    @property
    def weight(self) -> int:
        return WEIGHT.get(self.issue_type, 2)

    @property
    def severity(self) -> str:
        return SEVERITY_LABEL[self.weight]

    @property
    def priority(self) -> float:
        return round(self.weight * self.amount_p / 100, 2)

    def as_dict(self) -> dict:
        return {"issue_type": self.issue_type, "order_id": self.order_id, "payment_id": self.payment_id,
                "amount": D(self.amount_p), "explanation": self.explanation, "severity": self.severity,
                "priority": self.priority}


@dataclass
class Result:
    exceptions: list
    summary: dict
    resolved: list = field(default_factory=list)   # things we looked at and cleared (kept for the audit trail)
    _recon: object = None

    def to_csv(self) -> str:
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(CSV_COLUMNS)
        for e in self.exceptions:
            w.writerow([e.issue_type, e.order_id, e.payment_id, f"{e.amount_p / 100:.2f}", e.explanation])
        return buf.getvalue()

    def order_view(self, order_id: str) -> dict:
        return self._recon.order_view(order_id)


def resolve_events(events) -> tuple:
    """Collapse an arbitrary pile of events (duplicates, replays, out of order) into the latest state per
    payment and per refund. The result does not depend on arrival order: latest event time wins, and on an exact
    tie the 'good' outcome (captured / processed) wins."""
    pay, ref = {}, {}
    prio = {"payment.captured": 1, "payment.failed": 0, "refund.processed": 1, "refund.failed": 0}
    for e in sorted(events, key=lambda e: (e.time, prio.get(e.type, 0))):
        if e.type.startswith("payment."):
            pay[e.pid] = e
        elif e.type.startswith("refund.") and e.refund_id:
            ref[e.refund_id] = e
    return pay, ref


class Recon:
    def __init__(self, ds: Dataset, extra_events=None, as_of: Optional[date] = None):
        self.ds = ds
        self.exc: list = []
        self.resolved: list = []
        evs = {}
        for e in list(ds.events) + list(extra_events or []):
            k = e.biz_key
            if k not in evs or e.time > evs[k].time:
                evs[k] = e
        self.events = list(evs.values())
        self.pay_state, self.ref_state = resolve_events(self.events)
        self.as_of_override = as_of

    # ------------------------------------------------------------------ helpers
    def add(self, issue, order_id, pid, amount_p, text, category="order"):
        amount_p = abs(int(amount_p))
        if amount_p <= 0:
            return
        self.exc.append(Exc(issue, order_id or "", pid or "", amount_p, text, category))

    @staticmethod
    def _local_date(p: Payment) -> date:
        return p.ts.astimezone(IST).date()

    # ------------------------------------------------------------------ setup: period, as-of, SLA
    def _setup(self):
        ds = self.ds
        months = Counter((o.created.astimezone(IST).year, o.created.astimezone(IST).month) for o in ds.orders.values())
        if months:
            y, m = months.most_common(1)[0][0]
        else:
            t = datetime.now(IST)
            y, m = t.year, t.month
        self.period_start = datetime(y, m, 1, tzinfo=IST)
        self.period_end = datetime(y + (m == 12), 1 if m == 12 else m + 1, 1, tzinfo=IST)
        dates = [b.on for b in ds.bank if b.on] + [i.on for i in ds.settle_items if i.on] + \
                [c.on for c in ds.cod if c.on]
        self.as_of = self.as_of_override or (max(dates) if dates else self.period_end.date())
        self.period_label = self.period_start.strftime("%B %Y")

    def _in_period(self, ts: datetime) -> bool:
        return self.period_start <= ts.astimezone(IST) < self.period_end

    # ------------------------------------------------------------------ payments (files + webhooks + inference)
    def _build_payments(self):
        ds = self.ds
        pays = dict(ds.payments)
        # 1. webhook evidence for payments the export does not contain (e.g. a UTC month cut-off)
        for pid, ev in self.pay_state.items():
            file_p = pays.get(pid)
            ev_status = "captured" if ev.type == "payment.captured" else "failed"
            if file_p is None:
                pays[pid] = Payment(pid, ev.gateway, ev.order_id, ev.amount_p, ev_status, "", 0, 0,
                                    ev.time.astimezone(IST), "webhook")
            elif file_p.status != ev_status:
                self.add("WEBHOOK_STATUS_CONFLICT", file_p.order_id, pid, file_p.amount_p,
                         f"Gateway file says {file_p.status} but the latest webhook says {ev_status} for {pid}; "
                         f"the file was treated as authoritative.", "cash")
        self.payments = pays

        # 2. settlement rows whose payment is unknown to both the file and the webhooks.
        self.settle_by_pid = defaultdict(list)
        for i in ds.settle_items:
            if i.type == "payment":
                self.settle_by_pid[i.entity_id].append(i)
        caps_by_order = defaultdict(list)
        for p in pays.values():
            if p.status == "captured":
                caps_by_order[p.order_id].append(p)

        unknown = defaultdict(list)
        for pid, items in self.settle_by_pid.items():
            if pid not in pays:
                unknown[items[0].gateway].append(items[0])
        window_start = {}
        for p in ds.payments.values():
            window_start[p.gateway] = min(window_start.get(p.gateway, p.ts), p.ts)
        self.inferred = []
        for gw, items in unknown.items():
            cands = defaultdict(list)
            for o in sorted(ds.orders.values(), key=lambda o: o.created):
                if (o.method == "prepaid" and o.gateway == gw and o.total_p > 0 and o.order_id not in caps_by_order
                        and gw in window_start and o.created < window_start[gw]):
                    cands[o.total_p].append(o)
            for it in items:
                match = cands.get(it.amount_p)
                if match:
                    o = match.pop(0)
                    p = Payment(it.entity_id, gw, o.order_id, it.amount_p, "captured", "", it.fee_p, it.tax_p,
                                o.created, "inferred")
                    pays[p.pid] = p
                    caps_by_order[o.order_id].append(p)
                    self.inferred.append(p)
                else:
                    self.add("SETTLED_PAYMENT_UNKNOWN", "", it.entity_id, it.amount_p,
                             f"{gw.title()} settled {rs(it.amount_p)} for {it.entity_id}, but no payment record, "
                             f"webhook or open order explains it.", "cash")
        self.caps_by_order = caps_by_order
        self.fails_by_order = defaultdict(list)
        for p in pays.values():
            if p.status == "failed":
                self.fails_by_order[p.order_id].append(p)

        # gateway payout SLA, learnt from the data: p99 lag between capture and settlement
        lags = []
        for pid, items in self.settle_by_pid.items():
            p = ds.payments.get(pid)
            if p and items[0].on:
                lags.append((items[0].on - self._local_date(p)).days)
        lags.sort()
        self.sla = max(MIN_GATEWAY_SLA_DAYS, min(7, (lags[int(0.99 * (len(lags) - 1))] + 1) if lags else 0))

    # ------------------------------------------------------------------ refunds
    def _build_refunds(self):
        refunds = dict(self.ds.refunds)
        for rid, ev in self.ref_state.items():
            st = "processed" if ev.type == "refund.processed" else "failed"
            if rid not in refunds:
                refunds[rid] = Refund(rid, ev.gateway, ev.order_id, ev.pid, ev.amount_p, st,
                                      ev.time.astimezone(IST), "webhook")
            elif refunds[rid].status != st:
                r = refunds[rid]
                self.add("REFUND_STATUS_CONFLICT", r.order_id, r.pid, r.amount_p,
                         f"Refund {rid} is '{r.status}' in the refunds file but the latest webhook says '{st}'.",
                         "cash")
        self.refunds = refunds
        self.refunded_by_pid = defaultdict(int)
        self.refunded_by_order = defaultdict(int)
        for r in refunds.values():
            if r.status == "processed":
                self.refunded_by_pid[r.pid] += r.amount_p
                self.refunded_by_order[r.order_id] += r.amount_p

    # ------------------------------------------------------------------ bank / batches
    def _bank_index(self):
        idx = defaultdict(list)
        self.bank_used = set()
        for n, b in enumerate(self.ds.bank):
            if b.credit_p > 0:
                for seg in b.narration.split("/")[1:]:
                    idx[seg.strip()].append(n)
        self.bank_idx = idx

    def _bank_credit(self, token: str):
        lines = sorted(set(self.bank_idx.get(token, [])))
        for n in lines:
            self.bank_used.add(n)
        return lines, sum(self.ds.bank[n].credit_p for n in lines)

    def _check_gateway_batches(self):
        batches = defaultdict(list)
        for i in self.ds.settle_items:
            batches[(i.gateway, i.utr)].append(i)
        self.batch_status = {}
        self.batch_net = {}
        self.cash = {"gross": 0, "fees": 0, "tax": 0, "refunds": 0, "adjustments": 0}
        self.bank_found = self.bank_missing = self.bank_short = self.carried_forward = 0
        missing = []
        for (gw, utr), items in batches.items():
            net = sum(i.net_p for i in items)
            self.batch_net[(gw, utr)] = net
            sid = items[0].batch_id
            for i in items:
                if i.type == "payment":
                    self.cash["gross"] += i.amount_p
                elif i.type == "refund":
                    self.cash["refunds"] += i.amount_p
                else:
                    self.cash["adjustments"] += i.amount_p
                self.cash["fees"] += i.fee_p
                self.cash["tax"] += i.tax_p
            if net <= 0:
                # refunds / disputes outweighed the payments: nothing is paid out, the deficit is netted off
                # against a future payout. No bank credit is expected, so this is not an exception.
                self.batch_status[(gw, utr)] = "carried_forward"
                self.carried_forward += net
                continue
            lines, credit = self._bank_credit(utr)
            if not lines:
                self.batch_status[(gw, utr)] = "missing"
                missing.append((gw, utr, sid, net, items))
                continue
            if len(lines) > 1:
                self.add("DUPLICATE_BANK_CREDIT", "", sid, credit - net if credit > net else credit,
                         f"{gw.title()} batch {sid} (UTR {utr}) appears {len(lines)} times in the bank statement, "
                         f"credited {rs(credit)} against {rs(net)} settled.", "cash")
            self.bank_found += min(credit, net) if credit < net else net
            diff = net - credit
            if abs(diff) >= 1:
                self.batch_status[(gw, utr)] = "short"
                if diff > 0:
                    self.bank_short += diff
                    self.add("BANK_SETTLEMENT_SHORT", "", sid, diff,
                             f"{gw.title()} batch {sid} (UTR {utr}) should have credited {rs(net)} but the bank "
                             f"received {rs(credit)}, short by {rs(diff)}.", "cash")
                else:
                    self.bank_short += diff
                    self.add("BANK_SETTLEMENT_EXCESS", "", sid, -diff,
                             f"{gw.title()} batch {sid} (UTR {utr}) credited {rs(credit)} against {rs(net)} settled.",
                             "cash")
            else:
                self.batch_status[(gw, utr)] = "ok"
        self._missing_batches = missing

    def _flag_missing_batches(self):
        """Run after COD batches so unmatched bank credits are known and can explain a mistyped UTR."""
        unmatched = [(n, b) for n, b in enumerate(self.ds.bank) if b.credit_p > 0 and n not in self.bank_used]
        for gw, utr, sid, net, items in self._missing_batches:
            alt = next(((n, b) for n, b in unmatched if b.credit_p == net and n not in self.bank_used), None)
            first = min((i.on for i in items if i.on), default=None)
            if alt:
                self.bank_used.add(alt[0])
                self.bank_found += net
                self.batch_status[(gw, utr)] = "ok"
                self.add("SETTLEMENT_UTR_MISMATCH", "", sid, net,
                         f"{gw.title()} batch {sid} ({rs(net)}) matches a bank credit by amount only: the bank "
                         f"narration '{alt[1].narration}' does not carry UTR {utr}.", "cash")
                continue
            self.bank_missing += net
            self.add("SETTLEMENT_NOT_IN_BANK", "", sid, net,
                     f"{gw.title()} reports batch {sid} (UTR {utr}, {len(items)} items, settled "
                     f"{first.isoformat() if first else 'n/a'}) as paid, but no matching credit of {rs(net)} "
                     f"exists in the bank statement.", "cash")

    # ------------------------------------------------------------------ prepaid orders
    def _chain(self, p: Payment):
        """Where is this capture on the evidence ladder? -> (state, detail)."""
        items = self.settle_by_pid.get(p.pid, [])
        if not items:
            age = (self.as_of - self._local_date(p)).days
            return ("in_transit", None) if age <= self.sla else ("not_settled", age)
        it = items[0]
        st = self.batch_status.get((it.gateway, it.utr), "missing")
        return ("received", it) if st in ("ok", "short", "carried_forward") else ("not_in_bank", it)

    def _prepaid(self, o, led):
        T = o.total_p
        caps = sorted(self.caps_by_order.get(o.order_id, []), key=lambda p: p.ts)
        if not caps:
            fails = self.fails_by_order.get(o.order_id, [])
            if o.fin_status in ("paid", "refunded", "partially_refunded"):
                if fails:
                    why = (f"the only gateway activity is {len(fails)} failed attempt(s) "
                           f"({', '.join(f.pid for f in fails[:3])})")
                else:
                    why = "the gateways have no payment record for it"
                self.add("PAID_BUT_NO_CAPTURE", o.order_id, fails[0].pid if fails else "", T,
                         f"The store marks this order '{o.fin_status}' for {rs(T)} but {why}; no money was captured.")
            else:
                self.add("PREPAID_ORDER_UNPAID", o.order_id, "", T,
                         f"Prepaid order of {rs(T)} is '{o.fin_status}' and has no captured payment.")
            led.place(o, "exception", "PAID_BUT_NO_CAPTURE" if o.fin_status != "pending" else "PREPAID_ORDER_UNPAID", T)
            return

        # duplicates: more than one capture for one order
        refunded_full = {p.pid for p in caps if len(caps) > 1 and
                         self.refunded_by_pid.get(p.pid, 0) >= p.amount_p > 0}
        live = [p for p in caps if p.pid not in refunded_full] or caps[:1]
        primary, extras = live[0], live[1:]
        for x in extras:
            sx = "settled" if self.settle_by_pid.get(x.pid) else "captured"
            self.add("DUPLICATE_PAYMENT", o.order_id, x.pid, x.amount_p,
                     f"Customer was charged twice for this order: {primary.pid} and {x.pid} are both {sx} for "
                     f"{rs(x.amount_p)} and no refund was issued for the extra charge.", "cash")
        for x in caps:
            if x.pid in refunded_full:
                self.resolved.append({"type": "DUPLICATE_PAYMENT_REFUNDED", "order_id": o.order_id, "payment_id": x.pid,
                                      "amount": D(x.amount_p), "note": "Duplicate charge already refunded in full."})
                if INCLUDE_RESOLVED_DUPLICATES:
                    self.add("DUPLICATE_PAYMENT", o.order_id, x.pid, x.amount_p,
                             f"Customer was charged twice for this order; the extra charge {x.pid} was already "
                             f"refunded in full.", "cash")

        # amount check on the primary capture
        got = primary.amount_p
        if got != T:
            diff = T - got
            word = "underpaid" if diff > 0 else "overpaid"
            self.add("PAYMENT_AMOUNT_MISMATCH", o.order_id, primary.pid, abs(diff),
                     f"Order total is {rs(T)} but the gateway captured {rs(got)}, so the customer {word} by "
                     f"{rs(abs(diff))}.", "order" if diff > 0 else "cash")
        v = min(got, T)
        short = T - v
        state, det = self._chain(primary)
        gw = primary.gateway
        if state == "received":
            led.place(o, "received", gw, v)
            it = det
            if it.amount_p != primary.amount_p:
                self.add("SETTLEMENT_AMOUNT_MISMATCH", o.order_id, primary.pid, abs(it.amount_p - primary.amount_p),
                         f"{primary.pid} captured {rs(primary.amount_p)} but was settled at {rs(it.amount_p)}.", "cash")
            if primary.fee_p + primary.tax_p and (it.fee_p, it.tax_p) != (primary.fee_p, primary.tax_p):
                self.add("SETTLEMENT_FEE_MISMATCH", o.order_id, primary.pid,
                         abs((it.fee_p + it.tax_p) - (primary.fee_p + primary.tax_p)),
                         f"Settlement deducted {rs(it.fee_p + it.tax_p)} of fee+GST on {primary.pid} but the payment "
                         f"report says {rs(primary.fee_p + primary.tax_p)}.", "cash")
        elif state == "in_transit":
            led.place(o, "in_transit", gw, v)
        elif state == "not_settled":
            self.add("CAPTURED_NOT_SETTLED", o.order_id, primary.pid, primary.amount_p,
                     f"{gw.title()} captured {rs(primary.amount_p)} on {self._local_date(primary).isoformat()} but "
                     f"it has not appeared in any settlement batch after {det} days.")
            led.place(o, "exception", "CAPTURED_NOT_SETTLED", v)
        else:  # settled by the gateway but the whole batch never reached the bank
            led.place(o, "exception", "SETTLEMENT_NOT_IN_BANK", v)
        if len(self.settle_by_pid.get(primary.pid, [])) > 1:
            self.add("DUPLICATE_SETTLEMENT", o.order_id, primary.pid, primary.amount_p,
                     f"{primary.pid} appears {len(self.settle_by_pid[primary.pid])} times in settlements.", "cash")
        if short > 0:
            led.place(o, "exception", "PAYMENT_AMOUNT_MISMATCH", short)


    # ------------------------------------------------------------------ COD
    def _cod_setup(self):
        ds = self.ds
        self.cod_by_order = defaultdict(list)
        for r in ds.cod:
            self.cod_by_order[r.order_id].append(r)
        self.cod_batch = {}
        batches = defaultdict(list)
        for r in ds.cod:
            batches[r.ref].append(r)
        self.cod_cash = {"remitted": 0, "bank_found": 0, "missing": 0, "short": 0}
        keys = {r.courier.upper() for r in ds.cod if r.courier}
        self.bank_keywords = {"RAZORPAY", "CASHFREE", "REMIT"} | keys
        for ref, rows in batches.items():
            tot = sum(r.remitted_p for r in rows)
            self.cod_cash["remitted"] += tot
            lines, credit = self._bank_credit(ref)
            if not lines:
                self.cod_batch[ref] = "missing"
                self.cod_cash["missing"] += tot
                self.add("COD_REMITTANCE_NOT_IN_BANK", "", ref, tot,
                         f"{rows[0].courier} remittance batch {ref} ({len(rows)} orders, {rs(tot)}) has no matching "
                         f"IMPS credit in the bank statement.", "cash")
                continue
            self.cod_cash["bank_found"] += min(tot, credit)
            diff = tot - credit
            if abs(diff) >= 1:
                self.cod_batch[ref] = "short"
                self.cod_cash["short"] += diff
                self.add("COD_BANK_SHORT" if diff > 0 else "BANK_SETTLEMENT_EXCESS", "", ref, abs(diff),
                         f"{rows[0].courier} batch {ref} lists {rs(tot)} but the bank credited {rs(credit)}.", "cash")
            else:
                self.cod_batch[ref] = "ok"

    def _cod(self, o, led):
        T = o.total_p
        rows = self.cod_by_order.get(o.order_id, [])
        if not rows:
            if o.delivered is None:
                led.place(o, "in_transit", "cod", T)
                return
            age = (self.as_of - o.delivered.astimezone(IST).date()).days
            if age > COD_SLA_DAYS:
                self.add("COD_OVERDUE", o.order_id, "", T,
                         f"COD order delivered on {o.delivered.astimezone(IST).date().isoformat()} has no courier "
                         f"remittance after {age} days (limit {COD_SLA_DAYS}); {rs(T)} is overdue.")
                led.place(o, "exception", "COD_OVERDUE", T)
            else:
                led.place(o, "in_transit", "cod", T)
            return
        row = rows[0]
        remitted = sum(r.remitted_p for r in rows)
        if len(rows) > 1:
            self.add("COD_DUPLICATE_REMITTANCE", o.order_id, row.awb, remitted,
                     f"{len(rows)} remittance rows exist for this COD order.", "cash")
        if row.collected_p != T:
            self.add("COD_AMOUNT_MISMATCH", o.order_id, row.awb, abs(row.collected_p - T),
                     f"Courier {row.courier} says it collected {rs(row.collected_p)} but the order total is {rs(T)}.",
                     "cash")
        v = min(remitted, T)
        if remitted < row.collected_p:
            sh = row.collected_p - remitted
            self.add("COD_SHORT_REMITTANCE", o.order_id, row.awb, sh,
                     f"{row.courier} collected {rs(row.collected_p)} but remitted only {rs(remitted)} "
                     f"(batch {row.ref}), short by {rs(sh)}.")
        st = self.cod_batch.get(row.ref, "missing")
        if st == "missing":
            led.place(o, "exception", "COD_REMITTANCE_NOT_IN_BANK", v)
        else:
            led.place(o, "received", "cod", v)
        if T - v > 0:
            led.place(o, "exception", "COD_SHORT_REMITTANCE", T - v)

    # ------------------------------------------------------------------ refunds, chargebacks, settlement sanity
    def _refund_rules(self):
        by_item = {i.entity_id: i for i in self.ds.settle_items if i.type == "refund"}
        known = set(self.refunds)
        for rid, it in by_item.items():
            if rid not in known:
                self.add("SETTLED_REFUND_UNKNOWN", "", rid, abs(it.amount_p),
                         f"{it.gateway.title()} deducted {rs(abs(it.amount_p))} for refund {rid} which is not in the "
                         f"refunds file.", "cash")
        for r in self.refunds.values():
            p = self.payments.get(r.pid)
            oid = r.order_id or (p.order_id if p else "")
            it = by_item.get(r.rid)
            if r.status == "failed":
                later_ok = any(x.status == "processed" and x.order_id == r.order_id and x.amount_p >= r.amount_p
                               and x.rid != r.rid for x in self.refunds.values())
                if later_ok:
                    continue
                o = self.ds.orders.get(oid)
                extra = (f"; the store already shows the order as '{o.fin_status}'"
                         if o and o.fin_status in ("refunded", "partially_refunded") else "")
                self.add("REFUND_FAILED", oid, r.pid, r.amount_p,
                         f"Refund {r.rid} of {rs(r.amount_p)} failed at the gateway, so the customer has not been "
                         f"paid back{extra}.", "cash")
                if it:
                    self.add("REFUND_SETTLED_BUT_FAILED", oid, r.pid, abs(it.amount_p),
                             f"Refund {r.rid} is deducted in settlement but marked failed.", "cash")
            elif r.status == "processed":
                if it is None:
                    age = (self.as_of - r.ts.astimezone(IST).date()).days if r.ts else 999
                    if age > self.sla:
                        self.add("REFUND_NOT_SETTLED", oid, r.pid, r.amount_p,
                                 f"Refund {r.rid} of {rs(r.amount_p)} was processed {age} days ago but is not "
                                 f"deducted in any settlement.", "cash")
                elif abs(it.amount_p) != r.amount_p:
                    self.add("REFUND_AMOUNT_MISMATCH", oid, r.pid, abs(abs(it.amount_p) - r.amount_p),
                             f"Refund {r.rid} is {rs(r.amount_p)} in the refunds file but {rs(abs(it.amount_p))} "
                             f"in settlement.", "cash")
        for pid, tot in self.refunded_by_pid.items():
            p = self.payments.get(pid)
            if p and tot > p.amount_p:
                self.add("REFUND_EXCEEDS_PAYMENT", p.order_id, pid, tot - p.amount_p,
                         f"Refunds on {pid} total {rs(tot)} which exceeds the {rs(p.amount_p)} paid.", "cash")
        # order says refunded but nothing was ever refunded or even attempted
        attempted = defaultdict(int)
        for r in self.refunds.values():
            attempted[r.order_id] += 1
        for o in self.ds.orders.values():
            if o.fin_status in ("refunded", "partially_refunded") and not attempted.get(o.order_id) and o.total_p:
                self.add("REFUND_MISSING", o.order_id, "", o.total_p,
                         f"The store shows this order as '{o.fin_status}' but there is no refund record.", "cash")

    def _chargeback_rules(self):
        adj = {i.entity_id: i for i in self.ds.settle_items if i.type == "adjustment"}
        known = {c.did for c in self.ds.chargebacks}
        for did, it in adj.items():
            if did not in known:
                self.add("ADJUSTMENT_UNKNOWN", "", did, abs(it.amount_p),
                         f"{it.gateway.title()} deducted {rs(abs(it.amount_p))} for {did} which is not in the "
                         f"disputes file.", "cash")
        for c in self.ds.chargebacks:
            p = self.payments.get(c.pid)
            oid = p.order_id if p else ""
            it = adj.get(c.did)
            if c.status == "won":
                if it:
                    self.add("CHARGEBACK_WRONGLY_DEDUCTED", oid, c.pid, abs(it.amount_p),
                             f"Dispute {c.did} was won but {rs(abs(it.amount_p))} was still deducted.", "cash")
                else:
                    self.resolved.append({"type": "CHARGEBACK_WON", "order_id": oid, "payment_id": c.pid,
                                          "amount": D(c.amount_p), "note": "Dispute won; correctly not deducted."})
                continue
            due = c.opened is not None and c.opened <= self.as_of
            if it:
                if abs(it.amount_p) != c.amount_p:
                    self.add("CHARGEBACK_NOT_DEDUCTED", oid, c.pid, abs(abs(it.amount_p) - c.amount_p),
                             f"Dispute {c.did} is {rs(c.amount_p)} but settlement deducted {rs(abs(it.amount_p))}.",
                             "cash")
                else:
                    label = "CHARGEBACK_LOST" if c.status == "lost" else "CHARGEBACK_OPEN"
                    self.add(label, oid, c.pid, c.amount_p,
                             f"Dispute {c.did} ({c.reason}) is {c.status}; {rs(c.amount_p)} was already deducted from "
                             f"the {it.gateway.title()} settlement of {it.on.isoformat() if it.on else 'n/a'}.",
                             "cash")
            elif due:
                self.add("CHARGEBACK_NOT_DEDUCTED", oid, c.pid, c.amount_p,
                         f"Dispute {c.did} ({c.reason}, {c.status}) was opened on {c.opened.isoformat()} but "
                         f"{rs(c.amount_p)} has not been deducted from any settlement.", "cash")
            else:
                label = "CHARGEBACK_LOST" if c.status == "lost" else "CHARGEBACK_OPEN"
                self.add(label, oid, c.pid, c.amount_p,
                         f"Dispute {c.did} ({c.reason}) is {c.status} and dated "
                         f"{c.opened.isoformat() if c.opened else 'n/a'}, after the latest settlement data, so "
                         f"{rs(c.amount_p)} will be clawed back in an upcoming settlement.", "cash")

    def _settlement_sanity(self):
        seen = Counter()
        for i in self.ds.settle_items:
            if i.type == "payment":
                p = self.payments.get(i.entity_id)
                if p is not None and p.status == "failed" and p.source != "inferred":
                    self.add("SETTLED_FAILED_PAYMENT", p.order_id, p.pid, i.amount_p,
                             f"{i.gateway.title()} settled {rs(i.amount_p)} for {p.pid} which its own report marks "
                             f"failed.", "cash")
        for i in self.ds.settle_items:
            seen[(i.type, i.entity_id)] += 1

    def _payments_without_order(self):
        for p in self.payments.values():
            if p.status != "captured" or p.order_id in self.ds.orders:
                continue
            if not self._in_period(p.ts):
                self.out_of_period.append(p)
                continue
            st = "settled and banked" if self._chain(p)[0] == "received" else "not settled"
            self.add("PAYMENT_WITHOUT_ORDER", p.order_id, p.pid, p.amount_p,
                     f"{p.gateway.title()} captured {rs(p.amount_p)} against order '{p.order_id}' which does not "
                     f"exist in the store ({st}).", "cash")

    def _unmatched_bank(self):
        for n, b in enumerate(self.ds.bank):
            if b.credit_p > 0 and n not in self.bank_used:
                up = b.narration.upper()
                if any(k in up for k in self.bank_keywords):
                    segs = b.narration.split("/")
                    self.add("UNMATCHED_BANK_CREDIT", "", segs[1] if len(segs) > 1 else "", b.credit_p,
                             f"Bank credit of {rs(b.credit_p)} on {b.on.isoformat() if b.on else 'n/a'} "
                             f"('{b.narration}') matches no gateway batch or courier remittance.", "cash")

    # ------------------------------------------------------------------ main
    def run(self) -> Result:
        self._setup()
        self.out_of_period = []
        self._build_payments()
        self._build_refunds()
        self._bank_index()
        self._check_gateway_batches()
        self._cod_setup()
        self._flag_missing_batches()

        led = _Ledger()
        for o in self.ds.orders.values():
            if not self._in_period(o.created):
                continue
            if o.total_p <= 0:
                led.excluded += 1
                continue
            led.expect(o)
            if o.method == "prepaid":
                self._prepaid(o, led)
            elif o.method == "cod":
                self._cod(o, led)
            else:
                self.add("UNEXPECTED_PAYMENT", o.order_id, "", o.total_p,
                         f"Order of {rs(o.total_p)} has payment method '{o.method}' so there is no way to collect it.")
                led.place(o, "exception", "UNEXPECTED_PAYMENT", o.total_p)
        # cod rows / payments pointing at orders that cannot receive them
        for r in self.ds.cod:
            o = self.ds.orders.get(r.order_id)
            if o is None or o.method != "cod":
                self.add("COD_REMITTANCE_UNMATCHED", r.order_id, r.awb, r.remitted_p,
                         f"Remittance for AWB {r.awb} references order '{r.order_id}' which "
                         f"{'is not in the store' if o is None else 'is not a COD order'}.", "cash")
        for oid, caps in self.caps_by_order.items():
            o = self.ds.orders.get(oid)
            if o and o.method in ("cod", "none") and o.total_p > 0:
                for p in caps:
                    self.add("UNEXPECTED_PAYMENT", oid, p.pid, p.amount_p,
                             f"{p.gateway.title()} captured {rs(p.amount_p)} for a {o.method} order.", "cash")
        self._payments_without_order()
        self._refund_rules()
        self._chargeback_rules()
        self._settlement_sanity()
        self._unmatched_bank()

        # residual: any order whose value is not fully placed becomes its own exception (should be zero)
        for oid, resid in led.residuals().items():
            if resid > 0:
                self.add("UNEXPLAINED_AMOUNT", oid, "", resid,
                         f"{rs(resid)} of this order is not explained by any evidence.")
                led.place(self.ds.orders[oid], "exception", "UNEXPLAINED_AMOUNT", resid)

        exceptions = sorted(self.exc, key=lambda e: (-e.priority, -e.amount_p, e.issue_type, e.order_id, e.payment_id))
        res = Result(exceptions, self._summary(led), self.resolved, self)
        return res

    # ------------------------------------------------------------------ summary
    def _summary(self, led) -> dict:
        by_type = defaultdict(lambda: {"count": 0, "amount": 0})
        for e in self.exc:
            by_type[e.issue_type]["count"] += 1
            by_type[e.issue_type]["amount"] += e.amount_p
        rec = led.bucket["received"]
        tr = led.bucket["in_transit"]
        ex = led.bucket["exception"]
        a_total = sum(rec.values()) + sum(tr.values()) + sum(ex.values())
        c = self.cash
        net = c["gross"] - c["fees"] - c["tax"] + c["refunds"] + c["adjustments"]
        cash_resid = net - self.bank_found - self.bank_missing - self.bank_short - self.carried_forward
        events_by = Counter(e.type for e in self.events)
        return {
            "period": self.period_label,
            "period_start": self.period_start.isoformat(), "period_end": self.period_end.isoformat(),
            "as_of": self.as_of.isoformat(), "gateway_sla_days": self.sla, "cod_sla_days": COD_SLA_DAYS,
            "orders": {"in_scope": led.n_orders, "zero_value_excluded": led.excluded},
            "order_value": {
                "expected": D(led.expected),
                "received": D(sum(rec.values())),
                "received_by": {k: D(v) for k, v in sorted(rec.items())},
                "in_transit": D(sum(tr.values())),
                "in_transit_by": {k: D(v) for k, v in sorted(tr.items())},
                "exceptions": D(sum(ex.values())),
                "exceptions_by": {k: D(v) for k, v in sorted(ex.items(), key=lambda kv: -kv[1])},
                "residual": D(led.expected - a_total),
                "tie_out_ok": led.expected == a_total,
            },
            "cash": {
                "gross_settled": D(c["gross"]), "gateway_fees": D(c["fees"]), "gst_on_fees": D(c["tax"]),
                "refunds_deducted": D(c["refunds"]), "disputes_deducted": D(c["adjustments"]),
                "net_expected_in_bank": D(net), "bank_credited": D(self.bank_found),
                "missing_from_bank": D(self.bank_missing), "bank_short": D(self.bank_short),
                "carried_forward_deficit": D(self.carried_forward),
                "residual": D(cash_resid), "tie_out_ok": cash_resid == 0,
                "cod_remitted": D(self.cod_cash["remitted"]), "cod_in_bank": D(self.cod_cash["bank_found"]),
                "cod_missing_from_bank": D(self.cod_cash["missing"]), "cod_bank_short": D(self.cod_cash["short"]),
            },
            "exceptions": {
                "count": len(self.exc),
                "total_amount": D(sum(e.amount_p for e in self.exc)),
                "by_type": {k: {"count": v["count"], "amount": D(v["amount"]), "severity": SEVERITY_LABEL[WEIGHT.get(k, 2)]}
                            for k, v in sorted(by_type.items(), key=lambda kv: -kv[1]["amount"])},
            },
            "evidence": {"webhook_events_used": len(self.events), "events_by_type": dict(events_by),
                         "payments_from_webhooks_only": sum(1 for p in self.payments.values() if p.source == "webhook"),
                         "payments_inferred_from_settlements": len(self.inferred)},
            "out_of_period": {"payments": len(self.out_of_period),
                              "amount": D(sum(p.amount_p for p in self.out_of_period)),
                              "note": "Captured outside the reconciliation month; belongs to the next period."},
            "resolved": Counter(r["type"] for r in self.resolved),
            "warnings": self.ds.warnings,
        }

    # ------------------------------------------------------------------ drill-down
    def order_view(self, order_id: str) -> dict:
        o = self.ds.orders.get(order_id)
        pays = [p for p in self.payments.values() if p.order_id == order_id]
        refunds = [r for r in self.refunds.values() if r.order_id == order_id]
        ev = [e for e in self.events if e.order_id == order_id]
        return {
            "order": None if o is None else {"order_id": o.order_id, "created": o.created.isoformat(),
                                             "total": D(o.total_p), "method": o.method, "gateway": o.gateway,
                                             "financial_status": o.fin_status},
            "payments": [{"id": p.pid, "gateway": p.gateway, "status": p.status, "amount": D(p.amount_p),
                          "at": p.ts.isoformat(), "source": p.source,
                          "settlements": [{"batch": i.batch_id, "utr": i.utr, "net": D(i.net_p),
                                           "on": i.on.isoformat() if i.on else None,
                                           "bank": self.batch_status.get((i.gateway, i.utr))}
                                          for i in self.settle_by_pid.get(p.pid, [])]} for p in pays],
            "refunds": [{"id": r.rid, "status": r.status, "amount": D(r.amount_p)} for r in refunds],
            "cod": [{"awb": r.awb, "courier": r.courier, "collected": D(r.collected_p),
                     "remitted": D(r.remitted_p), "ref": r.ref, "batch_in_bank": self.cod_batch.get(r.ref)}
                    for r in self.cod_by_order.get(order_id, [])],
            "events": [{"type": e.type, "at": e.time.isoformat(), "source": e.source} for e in
                       sorted(ev, key=lambda e: e.time)],
            "exceptions": [e.as_dict() for e in self.exc if e.order_id == order_id],
        }


class _Ledger:
    """Order-value ledger. Every in-scope order must have its full total placed in exactly one of
    received / in transit / exception; anything left over is surfaced as UNEXPLAINED_AMOUNT."""

    def __init__(self):
        self.expected = 0
        self.n_orders = 0
        self.excluded = 0
        self.totals = {}
        self.bucket = {"received": defaultdict(int), "in_transit": defaultdict(int), "exception": defaultdict(int)}
        self.placed = defaultdict(int)

    def expect(self, order):
        self.expected += order.total_p
        self.n_orders += 1
        self.totals[order.order_id] = order.total_p

    def place(self, order, kind, key, amount_p):
        if amount_p <= 0:
            return
        self.bucket[kind][key] += amount_p
        self.placed[order.order_id] += amount_p

    def residuals(self) -> dict:
        return {oid: t - self.placed[oid] for oid, t in self.totals.items() if t - self.placed[oid] != 0}


def reconcile(data_dir, extra_events=None, as_of=None) -> Result:
    ds = load_dataset(data_dir)
    return reconcile_dataset(ds, extra_events, as_of)


def reconcile_dataset(ds: Dataset, extra_events=None, as_of=None) -> Result:
    rc = Recon(ds, extra_events, as_of)
    return rc.run()


def main():
    ap = argparse.ArgumentParser(description="Reconcile a month of payment files and write exceptions.csv")
    ap.add_argument("--data", default="data")
    ap.add_argument("--out", default="output/exceptions.csv")
    ap.add_argument("--as-of", default=None, help="override as-of date (YYYY-MM-DD)")
    a = ap.parse_args()
    as_of = datetime.strptime(a.as_of, "%Y-%m-%d").date() if a.as_of else None
    res = reconcile(a.data, as_of=as_of)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(res.to_csv(), encoding="utf-8", newline="")
    s = res.summary
    print(f"{s['period']}: expected Rs {s['order_value']['expected']:,.2f} = received Rs {s['order_value']['received']:,.2f}"
          f" + in transit Rs {s['order_value']['in_transit']:,.2f} + exceptions Rs {s['order_value']['exceptions']:,.2f}"
          f" (residual {s['order_value']['residual']})")
    print(f"{s['exceptions']['count']} exceptions -> {out}")
    for k, v in s["exceptions"]["by_type"].items():
        print(f"  {k:32s} {v['count']:4d}  Rs {v['amount']:>12,.2f}")


if __name__ == "__main__":
    main()
