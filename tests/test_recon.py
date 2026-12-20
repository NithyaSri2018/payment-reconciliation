"""Rule-level tests against the real November files plus a synthetic 'different month'."""
import csv
import io
import shutil
from collections import Counter
from pathlib import Path

import pytest

from app.recon import CSV_COLUMNS, reconcile

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"


@pytest.fixture(scope="module")
def res():
    return reconcile(DATA)


def by_type(res):
    return Counter(e.issue_type for e in res.exceptions)


def test_planted_issue_counts(res):
    c = by_type(res)
    assert c["SETTLEMENT_NOT_IN_BANK"] == 1
    assert c["BANK_SETTLEMENT_SHORT"] == 1
    assert c["CAPTURED_NOT_SETTLED"] == 7
    assert c["DUPLICATE_PAYMENT"] == 4          # 8 double charges, 4 already refunded in full
    assert c["PAID_BUT_NO_CAPTURE"] == 5
    assert c["PAYMENT_AMOUNT_MISMATCH"] == 5
    assert c["REFUND_FAILED"] == 4
    assert c["PAYMENT_WITHOUT_ORDER"] == 6
    assert c["COD_SHORT_REMITTANCE"] == 5
    assert c["COD_OVERDUE"] == 10
    assert c["CHARGEBACK_LOST"] + c["CHARGEBACK_OPEN"] == 5


def test_key_amounts(res):
    e = {(x.issue_type, x.payment_id): x for x in res.exceptions}
    assert e[("SETTLEMENT_NOT_IN_BANK", "setl_t7rhN3EfRde7")].amount_p == 7972043
    assert e[("BANK_SETTLEMENT_SHORT", "84124710")].amount_p == 25000


def test_false_positive_guards(res):
    flagged_orders = {e.order_id for e in res.exceptions}
    # 22 orders placed 1-Nov 00:00-05:30 IST fall outside Razorpay's UTC-month export but ARE paid
    import csv as _c
    early = [r["order_id"] for r in _c.DictReader(open(DATA / "store_orders.csv"))
             if r["payment_method"] == "prepaid" and r["created_at"] < "2026-11-01T05:30"]
    assert early and not (set(early) & {e.order_id for e in res.exceptions if e.issue_type == "PAID_BUT_NO_CAPTURE"})
    # replacement orders (method none, total 0) are legitimate
    repl = [r["order_id"] for r in _c.DictReader(open(DATA / "store_orders.csv")) if r["payment_method"] == "none"]
    assert not (set(repl) & flagged_orders)
    # December-1 payments for December orders are next period, not November problems
    assert not any(e.order_id.startswith("PG120") for e in res.exceptions)
    assert res.summary["out_of_period"]["payments"] == 9
    # won dispute is not an exception
    assert not any(e.payment_id == "1469068949" for e in res.exceptions)
    # negative (carried-forward) December batches are not 'missing from bank'
    assert [e.payment_id for e in res.exceptions if e.issue_type == "SETTLEMENT_NOT_IN_BANK"] == ["setl_t7rhN3EfRde7"]
    # COD inside the 10-day window is in transit
    assert res.summary["order_value"]["in_transit_by"]["cod"] > 0


def test_ties_out_to_the_rupee(res):
    s = res.summary
    assert s["order_value"]["residual"] == 0 and s["order_value"]["tie_out_ok"]
    assert s["cash"]["residual"] == 0 and s["cash"]["tie_out_ok"]
    ov = s["order_value"]
    assert round(ov["received"] + ov["in_transit"] + ov["exceptions"], 2) == ov["expected"]


def test_csv_contract(res):
    rows = list(csv.reader(io.StringIO(res.to_csv())))
    assert rows[0] == CSV_COLUMNS
    keys = set()
    for r in rows[1:]:
        assert len(r) == 5
        issue, order, pay, amount, text = r
        assert issue.isupper() and " " not in issue and float(amount) > 0 and text
        assert (issue, order, pay, text) not in keys
        keys.add((issue, order, pay, text))
    assert res.exceptions[0].priority >= res.exceptions[-1].priority


def test_without_webhook_file_still_clears_utc_boundary(tmp_path):
    for f in DATA.iterdir():
        if f.is_file() and f.name != "webhook_events.jsonl":
            shutil.copy(f, tmp_path / f.name)
    r = reconcile(tmp_path)
    assert r.summary["order_value"]["residual"] == 0
    assert by_type(r)["PAID_BUT_NO_CAPTURE"] <= 6      # 22 boundary orders cleared by settlement evidence
    assert r.summary["evidence"]["payments_inferred_from_settlements"] >= 20


def test_as_of_changes_in_transit_vs_overdue():
    early = reconcile(DATA, as_of=__import__("datetime").date(2026, 11, 20))
    late = reconcile(DATA)
    assert by_type(early)["COD_OVERDUE"] < by_type(late)["COD_OVERDUE"]


# ---------------------------------------------------------------- a different month, no code changes
def _w(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def test_new_month_runs_unchanged(tmp_path):
    d = tmp_path
    oh = "order_id,created_at,customer_email,subtotal,discount,shipping,total,payment_method,gateway,financial_status,fulfillment_status,delivery_status,delivered_at,tags".split(",")
    def o(i, t, m, g, st="paid", dl="2027-03-05T10:00:00+05:30"):
        return [i, "2027-03-%02dT10:00:00+05:30" % 3, "a@x.in", t, "0", "0", t, m, g, st, "fulfilled", "delivered", dl, ""]
    _w(d / "store_orders.csv", oh, [o("A1", "500.00", "prepaid", "cashfree"), o("A2", "700.00", "prepaid", "cashfree"),
                                    o("A3", "300.00", "prepaid", "cashfree"), o("A4", "900.00", "cod", ""),
                                    o("A5", "250.00", "prepaid", "cashfree", st="paid")])
    ph = "cf_payment_id,order_id,payment_amount,payment_currency,payment_status,payment_group,payment_time,service_charge,service_tax".split(",")
    _w(d / "cashfree_payments.csv", ph, [
        ["1", "A1", "500.00", "INR", "SUCCESS", "upi", "03-03-2027 10:05:00", "9.50", "1.71"],
        ["2", "A2", "700.00", "INR", "SUCCESS", "upi", "03-03-2027 10:05:00", "13.30", "2.39"],
        ["3", "A2", "700.00", "INR", "SUCCESS", "upi", "03-03-2027 10:06:00", "13.30", "2.39"],   # duplicate charge
        ["4", "A3", "300.00", "INR", "SUCCESS", "upi", "03-03-2027 10:05:00", "5.70", "1.03"],   # never settled
        ["5", "A5", "250.00", "INR", "FAILED", "upi", "03-03-2027 10:05:00", "0", "0"]])         # paid but failed
    sh = "settlement_id,transfer_type,reference_id,amount,service_charge,service_tax,settlement_date,utr_no".split(",")
    _w(d / "cashfree_settlements.csv", sh, [
        ["S1", "PAYMENT", "1", "500.00", "9.50", "1.71", "04/03/2027", "UTRX1"],
        ["S1", "PAYMENT", "2", "700.00", "13.30", "2.39", "04/03/2027", "UTRX1"],
        ["S1", "PAYMENT", "3", "700.00", "13.30", "2.39", "04/03/2027", "UTRX1"]])
    bh = "date,narration,credit,debit,balance".split(",")
    net = 500 - 9.5 - 1.71 + 2 * (700 - 13.3 - 2.39)
    _w(d / "bank_statement.csv", bh, [["04-Mar-2027", "NEFT/UTRX1/CASHFREE PAYMENTS INDIA", f"{net:.2f}", "", "1000.00"],
                                      ["20-Mar-2027", "NEFT/VENDOR/PACKAGING", "", "10.00", "990.00"]])
    r = reconcile(d)
    c = by_type(r)
    assert c["DUPLICATE_PAYMENT"] == 1 and c["CAPTURED_NOT_SETTLED"] == 1 and c["PAID_BUT_NO_CAPTURE"] == 1
    assert c["COD_OVERDUE"] == 1                                    # delivered 5-Mar, as-of 20-Mar
    assert r.summary["period"] == "March 2027"
    assert r.summary["order_value"]["residual"] == 0 and r.summary["cash"]["residual"] == 0
