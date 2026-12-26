"""refund-payment: compensation when an order cannot be completed after it was paid.

Only used on the unexpected-error path (a step failed after a successful payment).
Idempotent: refunding an already refunded payment, or an order that was never
charged, succeeds without doing anything.

Safety: the refund and the check "the order is not CONFIRMED" are one transaction.
If commit-order did confirm the order but its reply was lost (e.g. a timeout), nothing
is refunded and `orderConfirmed` tells the workflow to continue as confirmed.

Input : {"orderId": "..."}
Output: {"refundStatus": "REFUNDED" | "NOT_REQUIRED", "noop": bool, "orderConfirmed": bool}
"""
from shared import db
from shared.clock import iso, utc_now
from shared.log import get_logger

log = get_logger("RefundPayment")


def handler(event, context):
    order_id = event["orderId"]
    codes = db.transact_write([
        {"Update": {
            "TableName": db.payments().name,
            "Key": {"orderId": order_id},
            "UpdateExpression": "SET #status = :refunded, refundedAt = :now",
            "ConditionExpression": "#status = :succeeded",
            "ExpressionAttributeNames": {"#status": "status"},
            "ExpressionAttributeValues": {":refunded": "REFUNDED", ":succeeded": "SUCCEEDED", ":now": iso(utc_now())},
        }},
        {"ConditionCheck": {
            "TableName": db.orders().name,
            "Key": {"orderId": order_id},
            "ConditionExpression": "attribute_not_exists(orderId) OR #status <> :confirmed",
            "ExpressionAttributeNames": {"#status": "status"},
            "ExpressionAttributeValues": {":confirmed": db.CONFIRMED},
        }},
    ])
    if codes is None:
        log.warning("Payment refunded (compensation)", extra={"orderId": order_id})
        return {"refundStatus": "REFUNDED", "noop": False, "orderConfirmed": False}

    if codes[1] == "ConditionalCheckFailed":
        log.warning("Order is already confirmed, payment kept", extra={"orderId": order_id})
        return {"refundStatus": "NOT_REQUIRED", "noop": True, "orderConfirmed": True}

    current = (db.payments().get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item") or {}).get("status")
    log.info("Nothing to refund", extra={"orderId": order_id, "paymentStatus": current})
    return {"refundStatus": "REFUNDED" if current == "REFUNDED" else "NOT_REQUIRED", "noop": True,
            "orderConfirmed": False}
