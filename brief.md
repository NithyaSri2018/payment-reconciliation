# Project 02: Payment reconciliation

## The situation

An online beauty brand takes about 5,000 orders a month. Customers pay by UPI or card through two payment gateways, or in cash on delivery (COD). The money doesn't arrive in one clean stream:

- Gateways pay out ("settle") 1–2 days later, in daily batches, after deducting their fees and GST on those fees. Refunds and chargebacks are deducted from those batches too.
- For COD orders, the courier collects the cash and sends it a week or so later, in batches, sometimes short.
- Refunds go out through the gateway. Sometimes they fail.
- Customers sometimes get charged twice. Sometimes an order is marked paid when the payment actually failed.

The finance team has to prove that **every order was paid, every rupee reached the bank, and every refund reached the customer**, and find the ones that didn't. Today they do it in spreadsheets at month end, so problems surface weeks late or never.

## The outcome we want

A system that tells finance, at any time:

- How much money should have come in, how much did, and how much is still on its way.
- A clear, prioritised list of **every exception**: what's wrong, which order or payment it is, how much money is involved, and why the system thinks so.
- The same answers next month, when new files arrive, without rewriting code.

Gateways also send **webhooks**: real-time notifications when a payment is captured or fails, or a refund goes through. Your system should accept them, stay correct when they arrive messy, and use them so finance doesn't wait for month-end files.

## What we give you

In the `data/` folder (see `data/README.md` for every file and column):

- One month of store orders, payments from two gateways, refunds, chargebacks, settlement reports from both gateways, courier COD remittances and the company's bank statement.
- `webhook_events.jsonl` and `webhook_emitter.py`: a script that replays the month's gateway events to your webhook endpoint the way a real gateway would, signed with a shared secret.

The data contains the kinds of mess that real payment data has. Finding it is part of the task.

## Required output

Besides your app, your system must be able to export the month's exceptions as **`exceptions.csv`** with exactly these columns:

```
issue_type,order_id,payment_id,amount,explanation
```

- `issue_type`: a short UPPER_SNAKE_CASE label you choose for each kind of problem (for example `DUPLICATE_PAYMENT`). Use the same label for the same kind of problem.
- `order_id`: the store order ID, if there is one.
- `payment_id`: the gateway payment ID, settlement ID or courier AWB that best identifies the problem.
- `amount`: the rupees at stake (positive number).
- `explanation`: one plain-English sentence.

Put this file in your repo under `output/exceptions.csv`. We compare it against our answer key.

## How we'll test it

- We'll compare your `exceptions.csv` with our answer key: which real problems you find, which you miss, and what you flag that isn't actually a problem.
- We'll check that your totals tie out to the rupee: expected = received + in transit + explained exceptions.
- We'll run `webhook_emitter.py` against your deployed endpoint and check your system ends up in the right state.
- We'll give you a different month of files in the interview and see what happens.

## Limits

- Don't treat a payment as received until you have evidence it was received.
- Never trust a webhook you can't verify.
