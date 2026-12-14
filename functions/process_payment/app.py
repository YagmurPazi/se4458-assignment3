"""process-payment: simulated, idempotent payment (assumptions A9, A11, A15).

The Payments table is keyed by orderId, which is the idempotency key: an order can
be charged at most once. If this Lambda runs again for an order that is already
paid (Step Functions retry, duplicate execution), the existing paymentId is
returned and nothing is charged twice.

Simulation (test hook in the order JSON, `simulation.payment`):
  TRANSIENT_FAILURE -> TransientPaymentError on attempts 1-2, success on attempt 3
                       (attempt number = Step Functions $$.State.RetryCount + 1)
  PERMANENT_FAILURE -> PaymentDeclinedError
  absent            -> success

Input : {"orderId", "amount", "paymentMethod", "order": {...} | "simulation": {...}, "retryCount": int}
Output: {"paymentId", "status": "SUCCEEDED", "amount", "attempts", "idempotentReplay": bool}
"""
import uuid

from botocore.exceptions import ClientError

from shared import db, rules
from shared.clock import iso, utc_now
from shared.errors import OrderStateError, PaymentDeclinedError, TransientPaymentError
from shared.jsonutil import to_jsonable
from shared.log import get_logger
from shared.money import to_money

log = get_logger("ProcessPayment")

PENDING, SUCCEEDED, DECLINED, REFUNDED = "PENDING", "SUCCEEDED", "DECLINED", "REFUNDED"


def decide_outcome(mode: str | None, retry_count: int) -> str:
    """Pure simulation logic: returns SUCCEEDED | TRANSIENT | DECLINED."""
    if mode == "PERMANENT_FAILURE":
        return "DECLINED"
    if mode == "TRANSIENT_FAILURE" and retry_count < rules.TRANSIENT_FAILURES_BEFORE_SUCCESS:
        return "TRANSIENT"
    return "SUCCEEDED"


def _replay(existing: dict, order_id: str) -> dict:
    status = existing.get("status")
    if status == SUCCEEDED:
        log.info("Order already paid, returning existing payment", extra={"orderId": order_id})
        return to_jsonable({"paymentId": existing["paymentId"], "status": SUCCEEDED,
                            "amount": existing["amount"], "attempts": existing.get("attempts"),
                            "idempotentReplay": True})
    if status == DECLINED:
        raise PaymentDeclinedError(f"Payment for {order_id} was already declined")
    raise OrderStateError(f"Payment for {order_id} is {status}")


def handler(event, context):
    order_id = event["orderId"]
    amount = to_money(event["amount"])
    retry_count = int(event.get("retryCount") or 0)
    # The workflow passes the whole order (its optional `simulation` field cannot be
    # referenced with JSONPath when absent); direct calls may pass `simulation`.
    simulation = event.get("simulation") or (event.get("order") or {}).get("simulation") or {}
    mode = simulation.get("payment")
    table = db.payments()
    now = iso(utc_now())

    existing = table.get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item")
    if existing and existing.get("status") != PENDING:
        return _replay(existing, order_id)

    # Record the attempt (creates the PENDING payment record on the first attempt).
    try:
        record = table.update_item(
            Key={"orderId": order_id},
            UpdateExpression=("SET #status = if_not_exists(#status, :pending), #amount = :amount, "
                              "paymentMethod = :method, lastAttemptAt = :now, createdAt = if_not_exists(createdAt, :now) "
                              "ADD attempts :one"),
            ConditionExpression="attribute_not_exists(orderId) OR #status = :pending",
            ExpressionAttributeNames={"#status": "status", "#amount": "amount"},  # reserved words
            ExpressionAttributeValues={":pending": PENDING, ":amount": amount,
                                       ":method": event.get("paymentMethod"), ":now": now, ":one": 1},
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as err:
        if db.is_conditional_failure(err):   # finished concurrently by another invocation
            return _replay(table.get_item(Key={"orderId": order_id}, ConsistentRead=True)["Item"], order_id)
        raise
    attempts = int(record["attempts"])

    outcome = decide_outcome(mode, retry_count)
    if outcome == "TRANSIENT":
        table.update_item(Key={"orderId": order_id}, UpdateExpression="SET lastError = :e",
                          ExpressionAttributeValues={":e": "GATEWAY_TIMEOUT"})
        log.warning("Temporary payment failure (simulated)", extra={"orderId": order_id, "attempt": attempts})
        raise TransientPaymentError(f"Payment gateway timeout for {order_id} (attempt {attempts}, simulated)")

    if outcome == "DECLINED":
        table.update_item(Key={"orderId": order_id},
                          UpdateExpression="SET #status = :declined, lastError = :e, completedAt = :now",
                          ExpressionAttributeNames={"#status": "status"},
                          ExpressionAttributeValues={":declined": DECLINED, ":e": "CARD_DECLINED", ":now": now})
        log.warning("Payment declined (simulated)", extra={"orderId": order_id, "attempt": attempts})
        raise PaymentDeclinedError(f"Card declined for {order_id} (simulated)")

    payment_id = f"PAY-{uuid.uuid4().hex[:12].upper()}"
    try:
        table.update_item(Key={"orderId": order_id},
                          UpdateExpression="SET #status = :ok, paymentId = :pid, completedAt = :now REMOVE lastError",
                          ConditionExpression="#status = :pending",
                          ExpressionAttributeNames={"#status": "status"},
                          ExpressionAttributeValues={":ok": SUCCEEDED, ":pid": payment_id,
                                                     ":now": now, ":pending": PENDING})
    except ClientError as err:
        if db.is_conditional_failure(err):
            return _replay(table.get_item(Key={"orderId": order_id}, ConsistentRead=True)["Item"], order_id)
        raise

    log.info("Payment succeeded", extra={"orderId": order_id, "paymentId": payment_id,
                                         "amount": str(amount), "attempt": attempts})
    return to_jsonable({"paymentId": payment_id, "status": SUCCEEDED, "amount": amount,
                        "attempts": attempts, "idempotentReplay": False})
