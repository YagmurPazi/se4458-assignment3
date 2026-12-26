# DynamoDB Data Model

Four tables, all **on-demand (PAY_PER_REQUEST)**, defined in [`template.yaml`](../template.yaml).
Seed data: [`seed/customers.json`](seed/customers.json), [`seed/products.json`](seed/products.json)
(loaded by `scripts/seed_db.py`, reset by `scripts/reset_db.py`).

| Table | Partition key | Purpose | Assignment entity |
|---|---|---|---|
| `se4458-Customers` | `customerId` (S) | Eligibility check | Customers |
| `se4458-Products` | `productId` (S) | Price and stock | Products |
| `se4458-Orders` | `orderId` (S) | Order state, price snapshot, result | Orders + Order Items |
| `se4458-Payments` | `orderId` (S) | One payment per order (idempotency key) | – (supports "no duplicate payment") |

Order items are stored **inside the order** (`items` list). They are always read and written together
with their order, never queried on their own, so a separate table would only add a second write to every
transaction. The assignment allows this ("entities … do not necessarily require separate database tables").

All money values are stored as DynamoDB numbers and calculated with Python `Decimal`
(2 decimals, ROUND_HALF_UP, USD). All timestamps are ISO-8601 UTC with milliseconds, e.g. `2026-12-14T14:17:55.096Z`,
so string order equals time order.

---

## Customers

| Attribute | Type | Example | Notes |
|---|---|---|---|
| `customerId` | S | `CUST-101` | Partition key |
| `name` | S | `Ayşe Demir` | |
| `email` | S | `ayse.demir@example.com` | Used by the simulated notification |
| `status` | S | `ACTIVE` | Eligibility: only `ACTIVE` customers may order; `BLOCKED` → `CUSTOMER_BLOCKED` |

## Products

| Attribute | Type | Example | Notes |
|---|---|---|---|
| `productId` | S | `P100` | Partition key |
| `name` | S | `Wireless Headphones` | |
| `unitPrice` | N | `150` | Current price. Copied into the order at pricing time |
| `onHandQuantity` | N | `100` | Physical stock. Changes **only** when an order is confirmed |
| `availableQuantity` | N | `100` | Sellable stock = onHand − reserved. The stock check uses this field |
| `reservedQuantity` | N | `0` | Held by orders whose payment is in progress |
| `updatedAt` | S | | |

**Why three quantity fields?** DynamoDB condition expressions cannot do arithmetic, so
`onHand - reserved >= :q` cannot be written. Keeping the sellable quantity in its own field lets every
stock operation be a single conditional update. Invariant: `onHandQuantity = availableQuantity + reservedQuantity`.

| Operation (Lambda) | Update | Condition |
|---|---|---|
| Reserve (`reserve-inventory`) | `available −= q`, `reserved += q` | `availableQuantity >= q` |
| Release (`release-inventory`) | `available += q`, `reserved −= q` | `reservedQuantity >= q` |
| Commit (`commit-order`) | `reserved −= q`, `onHand −= q` | `reservedQuantity >= q AND onHandQuantity >= q` |

Each operation runs in **one `TransactWriteItems`** together with the order record, so either all items of an
order are reserved / released / committed, or none is.

## Orders

| Attribute | Type | Set by | Notes |
|---|---|---|---|
| `orderId` | S | register / reject | Partition key; `INVALID-<file name>` for unreadable files |
| `customerId`, `paymentMethod`, `deliveryType` | S | register | From the order file |
| `requestedItems` | L | register | `[{productId, quantity}]` as submitted |
| `status` | S | | `PROCESSING` → `CONFIRMED` \| `REJECTED` |
| `reservationStatus` | S | reserve / release / commit | `RESERVED` → `COMMITTED` \| `RELEASED`. Makes reserve/commit/release idempotent |
| `items` | L | commit | **Price snapshot**: `[{productId, name, quantity, unitPrice, lineTotal}]` – the unit price at the time of purchase |
| `subtotal`, `discount`, `deliveryCharge`, `totalAmount`, `currency` | N / S | commit | `totalAmount` on a rejected order is the amount that would have been charged (0 if rejected before pricing) |
| `paymentId`, `paymentStatus` | S | commit | Reference to the Payments record |
| `rejectionReason`, `failedStep`, `rejectionDetails` | S | reject | Which operation failed and why (monitoring requirement) |
| `refundStatus` | S | reject | Only on the compensation path. A confirmed order is never refunded: `refund-payment` checks the order status in the same transaction |
| `notificationStatus`, `notificationMessage`, `notifiedAt` | S | notify | `SENT` \| `SKIPPED_NO_CONTACT` \| `FAILED` |
| `sourceBucket`, `sourceKey`, `executionArn` | S | register / reject | Traceability: file → execution → record |
| `createdAt`, `reservedAt`, `releasedAt`, `updatedAt` | S | | |
| `processedAt` | S | commit / reject | **Processing timestamp** (assignment field) |
| `processedDate` | S | commit / reject | `YYYY-MM-DD` (UTC). Written only when the order is final |

### GSI `ProcessedDateIndex`

| Key | Attribute |
|---|---|
| Partition key | `processedDate` |
| Sort key | `processedAt` |
| Projection | ALL |

The index is **sparse**: orders that are still `PROCESSING` have no `processedDate`, so they never appear in it.
The reporting Lambda queries one partition per day in the window with
`processedDate = :day AND processedAt BETWEEN :start AND :end` instead of scanning the table.

Example (confirmed order, T1):

```json
{
  "orderId": "ORD-1001", "customerId": "CUST-101", "status": "CONFIRMED",
  "paymentMethod": "CREDIT_CARD", "deliveryType": "EXPRESS",
  "items": [
    {"productId": "P100", "name": "Wireless Headphones", "quantity": 2, "unitPrice": 150, "lineTotal": 300},
    {"productId": "P200", "name": "Mechanical Keyboard", "quantity": 1, "unitPrice": 80, "lineTotal": 80}
  ],
  "subtotal": 380, "discount": 0, "deliveryCharge": 15, "totalAmount": 395, "currency": "USD",
  "reservationStatus": "COMMITTED", "paymentId": "PAY-C3A5339CFD79", "paymentStatus": "SUCCEEDED",
  "notificationStatus": "SENT",
  "sourceKey": "incoming/T1_valid.json",
  "createdAt": "2026-12-14T14:17:48.161Z", "processedAt": "2026-12-14T14:17:55.096Z", "processedDate": "2026-12-14"
}
```

Example (rejected order, T7):

```json
{
  "orderId": "ORD-1007", "customerId": "CUST-103", "status": "REJECTED",
  "rejectionReason": "PAYMENT_DECLINED", "failedStep": "ProcessPayment",
  "reservationStatus": "RELEASED", "totalAmount": 150,
  "processedAt": "2026-12-14T14:17:56.635Z", "processedDate": "2026-12-14"
}
```

## Payments

| Attribute | Type | Notes |
|---|---|---|
| `orderId` | S | Partition key = **idempotency key**: at most one payment per order |
| `paymentId` | S | `PAY-…`, set on success |
| `status` | S | `PENDING` → `SUCCEEDED` \| `DECLINED`; `SUCCEEDED` → `REFUNDED` (compensation) |
| `amount`, `paymentMethod` | N / S | |
| `attempts` | N | Incremented on every attempt (T6 ends with 3) |
| `lastError` | S | `GATEWAY_TIMEOUT` (temporary) or `CARD_DECLINED` (permanent) |
| `createdAt`, `lastAttemptAt`, `completedAt`, `refundedAt` | S | |

If the payment step runs again for an order whose payment already `SUCCEEDED` (retry, duplicate execution),
the stored `paymentId` is returned and nothing is charged twice.

## Access patterns

| Access | Table / index | Operation |
|---|---|---|
| Is the customer eligible? | Customers | `GetItem` (strongly consistent) |
| Price and stock of one item | Products | `GetItem` (strongly consistent), one per Map iteration |
| Has this orderId been seen? | Orders | `PutItem` with `attribute_not_exists(orderId)` |
| Reserve / release / commit stock | Orders + Products | `TransactWriteItems` (1 order + 1 per item) |
| Pay at most once | Payments | `UpdateItem` with conditions on `status` |
| Orders finalised in a period | Orders `ProcessedDateIndex` | `Query` per day |
