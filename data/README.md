# Data dictionary: Project 02

All data is fictional. The month being reconciled is **November 2026 (India time, IST = UTC+5:30)**. Settlement, remittance and bank files run up to **9 December 2026**.

## store_orders.csv: orders from the online store
| column | meaning |
|---|---|
| order_id | Store order ID, e.g. PG101533 |
| created_at | When the order was placed (ISO 8601, IST) |
| customer_email | Fictional email |
| subtotal, discount, shipping, total | Rupees. total = subtotal − discount + shipping |
| payment_method | `prepaid`, `cod` or `none` |
| gateway | `razorpay`, `cashfree` or empty |
| financial_status | What the store believes: `paid`, `pending`, `refunded`, `partially_refunded` |
| fulfillment_status, delivery_status, delivered_at | Shipping state; delivered_at in IST |
| tags | Free-text tags |

## razorpay_payments.csv: Gateway A payment attempts
| column | meaning |
|---|---|
| id | Payment ID (pay_...) |
| order_receipt | The store order_id passed to the gateway |
| amount | **In paise** (1 rupee = 100 paise) |
| status | `captured` (money taken) or `failed` |
| method | upi, card, netbanking, wallet |
| fee, tax | Gateway fee and GST on the fee, **in paise** |
| created_at | **Unix timestamp, UTC** |

This export was pulled for the calendar month of November **in UTC**.

## cashfree_payments.csv: Gateway B payment attempts
| column | meaning |
|---|---|
| cf_payment_id | Payment ID |
| order_id | The store order_id |
| payment_amount | Rupees |
| payment_status | `SUCCESS` or `FAILED` |
| payment_group | Payment method |
| payment_time | `DD-MM-YYYY HH:MM:SS`, IST |
| service_charge, service_tax | Fee and GST on fee, rupees |

## refunds.csv
refund_id, gateway, order_id, payment_id, amount (rupees), status (`processed` or `failed`), created_at (IST).

## chargebacks.csv: customer disputes
dispute_id, gateway, payment_id, amount (rupees), reason, status (`open`, `won`, `lost`), opened_at. Open and lost disputes are deducted from settlements. Won disputes are not.

## razorpay_settlements.csv: Gateway A payouts, one row per item in a batch
| column | meaning |
|---|---|
| settlement_id | Batch ID. One batch is paid to the bank as one transfer |
| type | `payment`, `refund` (deducted) or `adjustment` (dispute deduction) |
| entity_id | Payment ID, refund ID or dispute ID |
| amount, fee, tax | **Paise**. Refunds and adjustments are negative |
| settled_on | Date (YYYY-MM-DD) |
| utr | Bank transfer reference for the whole batch |

Net paid for a batch = sum(amount − fee − tax).

## cashfree_settlements.csv: Gateway B payouts
settlement_id, transfer_type (`PAYMENT`, `REFUND`, `ADJUSTMENT`), reference_id, amount, service_charge, service_tax (**rupees**), settlement_date (`DD/MM/YYYY`), utr_no.

## cod_remittances.csv: cash collected by couriers and sent to us
courier, awb (tracking number), order_id, cod_collected, remitted_amount, remittance_ref (one batch transfer), remittance_date. Couriers agree to remit within **10 days of delivery**.

## bank_statement.csv: the company's current account
date (`DD-Mon-YYYY`), narration, credit, debit, balance. Gateway settlements arrive as `NEFT/<UTR>/...`. COD remittances arrive as `IMPS/<remittance_ref>/...`. Other lines are unrelated business payments.

## webhook_events.jsonl + webhook_emitter.py
Every gateway event for the month, in the order they happened. Run the emitter against your endpoint:

```
python3 webhook_emitter.py --url https://your-app.example.com/webhooks/payments --secret <your secret>
```

Read the top of `webhook_emitter.py` for the request format and how the signature is computed.
