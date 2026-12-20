# Payment reconciliation

Reconciles a month of store orders against two payment gateways, COD courier remittances and the bank statement,
lists every exception with a plain-English reason, and accepts signed gateway webhooks in real time.

    pip install -r requirements.txt
    python -m app.recon --data data --out output/exceptions.csv      # batch run -> output/exceptions.csv
    WEBHOOK_SECRET=<secret> uvicorn app.main:app                      # service + dashboard on :8000
    python data/webhook_emitter.py --url http://127.0.0.1:8000/webhooks/payments --secret <secret>

(On Windows use `127.0.0.1`, not `localhost`: urllib waits ~2 s per request on the IPv6 fallback.)

## A different month, no code changes
Drop the new files into `data/` (or `PUT /data/<filename>` with the raw file as the body; set `ADMIN_TOKEN` to protect it).
The reconciliation month, as-of date (latest date in the bank / settlement / remittance files) and the gateway payout
SLA (learnt from capture-to-settlement lag) are all derived from the data. Nothing references a month, an order or an ID.
`/summary`, `/exceptions` and `/export` recompute automatically when a file or the webhook log changes.

## Evidence ladder, "received" means the whole chain exists
`order -> gateway capture -> settlement item -> settlement batch (UTR) -> bank credit` (card/UPI)
`order -> delivered -> courier remittance row -> remittance batch -> bank IMPS credit` (COD)

Two tie-outs are computed and must both have a residual of exactly Rs 0.00 (shown on the dashboard, asserted in tests):
* **Order value:** expected = received + in transit + order-linked exceptions (any leftover becomes `UNEXPLAINED_AMOUNT`).
* **Cash:** gross settled - fees - GST - refunds - disputes = bank credited + missing from bank + short + carried forward.

## Exceptions found in the November data (53)
| issue_type | n | what it means |
|---|---|---|
| SETTLEMENT_NOT_IN_BANK | 1 | gateway says a batch was paid (Rs 79,720.43, 74 items) but no bank credit exists |
| BANK_SETTLEMENT_SHORT | 1 | batch credited Rs 250 less than settled |
| CAPTURED_NOT_SETTLED | 7 | captured, never appeared in any payout after the SLA |
| DUPLICATE_PAYMENT | 4 | charged twice, extra charge not refunded (4 more were already refunded in full: cleared) |
| PAID_BUT_NO_CAPTURE | 5 | store says paid; gateway only has a failed attempt |
| PAYMENT_AMOUNT_MISMATCH | 5 | captured amount differs from order total |
| PAYMENT_WITHOUT_ORDER | 6 | money captured and settled against an order id that is not in the store |
| REFUND_FAILED | 4 | store shows refunded, gateway refund failed, customer not paid |
| COD_OVERDUE | 10 | delivered more than 10 days before the as-of date, no remittance |
| COD_SHORT_REMITTANCE | 5 | courier remitted less than it collected |
| CHARGEBACK_LOST / CHARGEBACK_OPEN | 4 / 1 | disputes that cost or risk money (won disputes are cleared) |

Other rules that fire on other data but found nothing here: settlement amount/fee mismatch, duplicate settlement,
settled-but-failed payment, refund not settled / amount mismatch / exceeds payment, refund status conflict, COD amount
mismatch / duplicate remittance, unmatched or duplicate bank credits, UTR mismatch, webhook vs file conflict.

## Deliberately NOT flagged (traps in the data)
* **UTC export cut-off.** `razorpay_payments.csv` is a UTC month, so orders placed 1-Nov 00:00-05:30 IST have no
  payment row. 22 such orders were paid: webhook `payment.captured` events, or failing that settlement amounts, prove it.
* **Next-period payments.** Captures on 1-Dec (IST) for December orders are reported as out of period, not as November problems.
* **Replacement orders** (`payment_method=none`, total 0) are excluded from expected.
* **COD within 10 days of delivery** is "in transit"; the store keeps COD orders `pending` forever, so status comes from remittance evidence.
* **Negative settlement batches** (refunds/disputes outweigh payments) pay out nothing; the deficit is netted against a later payout.
* **Disputes won** are not deducted, correctly.

## Webhooks (`POST /webhooks/payments`)
1. HMAC-SHA256 of the **raw body** is verified (constant time) before anything is parsed; failures return 401 and are logged, never applied. With no `WEBHOOK_SECRET` configured, every webhook is refused (503).
2. Idempotent: unique on `X-Event-Id` **and** on the business key (type, gateway, payment, refund), so a re-delivery or a replay under new ids stores once. Duplicates still get 2xx so the sender stops retrying.
3. Order independent: per payment/refund the event with the latest *event time* wins, so a late old event cannot overwrite newer state.
4. Webhooks are provisional evidence. They fill gaps in the files (e.g. the UTC cut-off) and surface refund failures at once, but money is only "received" once a settlement and bank credit exist.

## Assumptions to confirm
* As-of date = latest date in the bank/settlement/remittance files (9-Dec-2026), not the wall clock.
* A duplicate charge already refunded in full is resolved, not open (set `INCLUDE_RESOLVED_DUPLICATES = True` in `app/recon.py` to list them too).
* Disputes dated after the latest settlement data are listed (they will be clawed back) with an explanation saying so.
* `payment_id` holds the payment id, settlement/batch id or AWB that best identifies the problem; it is blank for COD_OVERDUE (no AWB exists yet).

## Deploy (Render, free plan)
`Dockerfile` + `render.yaml` are included. In Render choose **New + > Blueprint**, pick this repo and apply; Render builds the
image and generates `WEBHOOK_SECRET` (copy it from the service's *Environment* tab and pass it to the emitter). `/health` should
return `"ok": true` and `/` shows the dashboard.

Free-plan limits to know about:
* The service sleeps after ~15 minutes without traffic; the first request afterwards takes about a minute, so open `/health` before a demo or a replay.
* There is no persistent disk, so the live webhook log (SQLite) is lost whenever the instance restarts or sleeps.
  Exceptions and totals are unaffected: they are rebuilt from the bundled month files, which include the event log.
* To keep the live webhook log across restarts, switch `render.yaml` to a paid plan with a disk (set `DB_PATH` to the mount path),
  or point the store at an external database.
* Rotate `WEBHOOK_SECRET` (Environment tab) before sharing the endpoint with anyone else.

## Tests
`python -m pytest tests -q` : planted-issue counts, false-positive guards, tie-outs to the rupee, CSV contract, a synthetic
March-2027 month, forged/duplicate/out-of-order webhooks, and the real emitter stream converging to a clean replay.
