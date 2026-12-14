# Demo Video Script (target 9–10 minutes)

The video must show the 12 items of assignment section 9.2 and briefly explain the main decisions.
Every scene below lists **what to show**, **what to do** and **what to say** (short talking points – say
them in your own words). The video is uploaded to YouTube (unlisted) or Google Drive, **not** to GitHub.

## Coverage of assignment 9.2

| # | Required in the video | Scene |
|---|---|---|
| 1 | Overall system architecture | 1 |
| 2 | Deployed Lambda functions | 2 |
| 3 | Database structure and stored data | 2, 4 |
| 4 | Both workflows in Step Functions | 3, 8 |
| 5 | Automatic workflow execution after an S3 upload | 4 |
| 6 | Conditional, parallel and Map state execution | 4 |
| 7 | Successful and unsuccessful order processing | 4, 5 |
| 8 | Database updates after a successful order | 4 |
| 9 | Retry and error-handling mechanisms | 5, 6 |
| 10 | Duplicate order handling | 7 |
| 11 | Automatic execution through EventBridge Scheduler | 8 |
| 12 | Generated summary report in S3 | 8 |

---

## Before recording (checklist, ~10 minutes)

Run in the project folder:

```bash
aws login --profile se4458
```

```bash
.venv/bin/python scripts/reset_db.py --yes
```

```bash
export BUCKET=se4458-orders-$(aws sts get-caller-identity --profile se4458 --query Account --output text)
```

```bash
aws s3 rm s3://$BUCKET/incoming/ --recursive --profile se4458
```

1. Check the session works: `aws sts get-caller-identity --profile se4458`.
2. Database is back to the seed data (P100 = 100, P200 = 50, P300 = 1, P400 = 10; no orders, no payments).
3. Old order files are removed from `incoming/` so the bucket looks clean (old executions stay in the history;
   in the console, look at the newest ones at the top).
4. **Enable the scheduler 1–2 minutes before you start recording:**
   ```bash
   .venv/bin/python scripts/scheduler.py on
   ```
   It runs at every full 5 minutes (:00, :05, :10 …, Istanbul time). Scene 8 needs one run that happens
   **after** the orders of scenes 4–7 were processed. Note the time when scene 4 starts.
5. AWS console in region **Europe (Stockholm) eu-north-1**. Open these browser tabs in this order:
   1. GitHub README (or `docs/architecture.svg`)
   2. Lambda → Functions, search `se4458`
   3. DynamoDB → Tables → `se4458-Products` → Explore items
   4. S3 → `se4458-orders-<account>` → folder `incoming/`
   5. Step Functions → State machines → `se4458-order-processing`
   6. EventBridge → Rules → `se4458-order-uploaded`
   7. EventBridge → Scheduler → Schedules → `se4458-report-schedule`
   8. CloudWatch → Dashboards → `se4458-order-processing`
   9. CloudWatch → Logs Insights → Saved queries
6. A terminal in the project folder with `BUCKET` set (command above), font size large enough to read.
7. Close notifications; hide bookmarks / other accounts; check the microphone.

---

## Scene 1 – Architecture and main decisions (0:00–1:15) · items 1

**Show:** the architecture diagram (README on GitHub).

**Say:**
- An order is a JSON file uploaded to the `incoming/` folder of an S3 bucket. S3 sends an event to
  EventBridge, the rule filters it and starts the Step Functions order workflow.
- The workflow orchestrates 13 Lambda functions, each with one responsibility; data is in DynamoDB.
- A second workflow is started by EventBridge Scheduler and writes a summary report to another S3 bucket.
- Main decisions: Standard workflows (exactly-once for the payment, execution history for monitoring);
  DynamoDB (no connections, conditional transactions); stock model *reserve → pay → commit*, release on
  failure, so physical stock only changes for successful orders and nobody is charged for missing stock.
- Everything is one SAM template, deployed in eu-north-1.

## Scene 2 – Lambda functions and database (1:15–2:15) · items 2, 3

**Show:** Lambda list (filter `se4458`) → open one function briefly (e.g. `se4458-reserve-inventory`:
code, the shared layer, its log group). Then DynamoDB → the four tables → `se4458-Products` items,
`se4458-Customers` items.

**Say:**
- 14 functions, Python 3.13 on arm64, each with least-privilege permissions; shared code is a Lambda layer.
- Customers: `status` ACTIVE / BLOCKED (CUST-102 is blocked).
- Products: price and three quantities – on hand, available, reserved – because DynamoDB conditions cannot
  calculate; P300 has only one unit (used later).
- Orders keeps the result and a **copy of the unit prices**; Payments has one record per order – the
  orderId is the idempotency key. The Orders table has a sparse index for the report.

## Scene 3 – Order workflow definition (2:15–3:00) · item 4

**Show:** Step Functions → `se4458-order-processing` → Edit / Workflow Studio (graph view; do not save).
Point at the parts.

**Say:**
- Load and validate the file, Choice `IsOrderValid`; `RegisterOrder` + Choice `IsDuplicate`.
- **Parallel** `RunChecks`: customer check next to a **Map** that checks every item.
- Choice `CanFulfill`, calculate total, reserve, payment with Retry, commit, notification.
- Every rejection path ends in one `RejectOrder` task and the `OrderRejected` Fail state; compensation
  steps for payment failure and for errors after payment.

## Scene 4 – Valid order, automatic start, database update (3:00–4:45) · items 3, 5, 6, 7, 8

1. **S3 console**, folder `incoming/` → **Upload** → `tests/orders/T1_valid.json` → Upload.
   *Say:* "I only upload the file. Nothing else starts the workflow."
2. **Step Functions** → `se4458-order-processing` → the new execution appears (refresh) → open it.
   Wait until it is green (~5–10 s).
3. In the graph point at: `IsOrderValid` (Choice), `RunChecks` (**Parallel**), `CheckItems` (**Map**) –
   open the Map state and show its 2 iterations (P100, P200).
4. Click `CalculateTotal` → output: subtotal 380, no discount (not above $500), +15 express = **395**.
5. **DynamoDB** → `se4458-Orders` → `ORD-1001`: status CONFIRMED, totalAmount 395, items with unit prices,
   processedAt. `se4458-Products`: P100 **100 → 98**, P200 **50 → 49**, reserved 0.
   `se4458-Payments`: one payment, attempts 1.

*Say:* stock was reserved before payment and deducted together with the confirmation in one transaction.

## Scene 5 – Unsuccessful orders (4:45–6:15) · items 7, 9

**Terminal** – upload several scenarios at once:

```bash
for f in T2_invalid_quantity T3_insufficient_stock T4_blocked_customer T6_payment_temporary_failure T7_payment_permanent_failure T13_notification_failure; do aws s3 cp tests/orders/$f.json s3://$BUCKET/incoming/ --profile se4458 --only-show-errors; done
```

**Step Functions** – the executions list shows red (rejected) and green ones. Open:

- **T4 (ORD-1004, blocked customer)**: path `RunChecks → CanFulfill → SetCustomerRejected → RejectOrder →
  OrderRejected`. Error = `CUSTOMER_BLOCKED`, cause = "rejected at CheckCustomer".
- **T7 (ORD-1007, card declined)**: `ProcessPayment` failed with `PaymentDeclinedError` → Catch →
  `ReleaseAfterPaymentFailure` → `RejectOrder`. *Say:* permanent failures are not retried; the reserved
  stock is given back.
- Mention T2 (invalid quantity → `INVALID_ORDER` at `IsOrderValid`) and T3 (P300 × 5, only 1 in stock →
  `INSUFFICIENT_STOCK`) by pointing at them in the list.
- **DynamoDB** `ORD-1007`: REJECTED, rejectionReason PAYMENT_DECLINED, failedStep ProcessPayment,
  reservationStatus RELEASED.

*Say:* the database itself records which step failed and why.

## Scene 6 – Retry and monitoring (6:15–7:30) · item 9

- **T6 (ORD-1006)** execution → graph green; open `ProcessPayment` → events / retries: two
  `TransientPaymentError` failures, then success. *Say:* temporary failures are retried with exponential
  backoff (2 s, 4 s …) and jitter; Payments shows **attempts 3** and only one payment.
- **T13 (ORD-1301)**: notification failed twice → Catch → `MarkNotificationFailed` → still
  `OrderConfirmed`. *Say:* the payment is never repeated because the workflow never goes back.
- **CloudWatch dashboard** `se4458-order-processing`: executions started / succeeded / failed, the table of
  rejected orders by reason and failed step, latest warnings.
- **Logs Insights** → saved query `se4458/order-timeline` (orderId ORD-1006) → Run: every step of that order,
  the two failed and one successful payment attempt.

## Scene 7 – Duplicate order (7:30–8:15) · item 10

```bash
aws s3 cp tests/orders/T8_duplicate_of_T1.json s3://$BUCKET/incoming/ --profile se4458 --only-show-errors
```

- Execution ends green in **`DuplicateIgnored`** right after `RegisterOrder` – no payment, no reservation.
- DynamoDB: Payments `ORD-1001` still attempts 1; Products P100 still 98.

*Say:* the orderId is the duplicate key; the same check also protects against EventBridge delivering an
event twice. Payment and stock steps are idempotent as a second safety net.

(Optional, if there is time: upload `T12a_last_unit.json` and `T12b_last_unit.json` together – one order
gets the last P300, the other is rejected, stock is 0, never negative.)

## Scene 8 – Scheduler and report (8:15–9:30) · items 4, 11, 12

- **EventBridge Scheduler** → `se4458-report-schedule`: ENABLED, `cron(0/5 * * * ? *)`, target = reporting
  workflow. *Say:* every 5 minutes for the demo; in production once a day at 23:00 with a 24-hour window.
- **Step Functions** → `se4458-reporting` → the newest execution was started by the scheduler (no manual
  start) → graph: `GenerateReport → HasOrders → SaveReport`.
- **S3** → `se4458-reports-<account>` → `reports/YYYY/MM/DD/` → open the newest report: total / successful /
  rejected orders, total revenue, generation time.

*Say:* the report covers the 5 minutes before the scheduled time; an empty period still produces a report
with zeros.

## Scene 9 – Closing (9:30–10:00)

*Say:* all 13 test scenarios with inputs, expected and actual results are in `tests/test-results.md`;
assumptions, limitations, the scalability answers and the cost analysis are in the README.

---

## After recording

```bash
.venv/bin/python scripts/scheduler.py off
```

```bash
.venv/bin/python scripts/reset_db.py --yes
```

1. Watch the video once: all 12 items visible, text readable, sound OK, 5–10 minutes.
2. Upload as **unlisted** on YouTube (or Google Drive with "anyone with the link"); open the link in a private
   window to check access.
3. Put the link at the top of `README.md` (line "Demo video").
4. Remove the AWS resources: `.venv/bin/python scripts/cleanup.py --dry-run`, then without `--dry-run` (README section 7).

## Screenshots for the repository (take them during the rehearsal)

Save to `docs/screenshots/` (PNG). Crop the account number, or blur it.

| File | Content |
|---|---|
| `order-workflow-graph.png` | Workflow Studio graph of `se4458-order-processing` |
| `t1-confirmed.png` | T1 execution graph (green) with the Map iterations |
| `t7-rejected.png` | T7 execution graph (red) with error PAYMENT_DECLINED |
| `t6-retry.png` | T6 `ProcessPayment` events with the two retries |
| `t8-duplicate.png` | T8 execution ending in DuplicateIgnored |
| `reporting-execution.png` | Scheduler-started reporting execution |
| `report-s3.png` | The report JSON in the reports bucket |
| `dashboard.png` | CloudWatch dashboard |
