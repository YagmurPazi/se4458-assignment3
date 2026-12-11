"""release-inventory: give reserved stock back when the order will not complete.

Called when payment fails (declined / retries exhausted) or when commit fails
after payment (compensation path). One DynamoDB transaction:
  Orders   : reservationStatus = RELEASED      if reservationStatus = RESERVED
  Products : available += q, reserved -= q     (one per item)

Idempotent: if the reservation is already RELEASED, or was never made, nothing
happens and the call succeeds.

Input : {"orderId": "...", "items": [{"productId", "quantity"}, ...]}
Output: {"reservationStatus": "RELEASED" | <current>, "noop": bool}
Raises: TransactionConflictError (-> retry), OrderStateError (reservation already committed)
"""
from shared import db
from shared.clock import iso, utc_now
from shared.errors import OrderStateError
from shared.log import get_logger

log = get_logger("ReleaseInventory")


def handler(event, context):
    order_id = event["orderId"]
    items = event.get("items") or []
    now = iso(utc_now())

    transaction = [{
        "Update": {
            "TableName": db.orders().name,
            "Key": {"orderId": order_id},
            "UpdateExpression": "SET reservationStatus = :released, releasedAt = :now, updatedAt = :now",
            "ConditionExpression": "reservationStatus = :reserved",
            "ExpressionAttributeValues": {":released": db.RELEASED, ":reserved": db.RESERVED, ":now": now},
        }
    }]
    for item in items:
        transaction.append({
            "Update": {
                "TableName": db.products().name,
                "Key": {"productId": item["productId"]},
                "UpdateExpression": ("SET availableQuantity = availableQuantity + :q, "
                                     "reservedQuantity = reservedQuantity - :q, updatedAt = :now"),
                "ConditionExpression": "reservedQuantity >= :q",
                "ExpressionAttributeValues": {":q": int(item["quantity"]), ":now": now},
            }
        })

    codes = db.transact_write(transaction)
    if codes is None:
        log.info("Reservation released", extra={"orderId": order_id, "items": items})
        return {"reservationStatus": db.RELEASED, "noop": False}

    order = db.get_order(order_id) or {}
    current = order.get("reservationStatus")
    if codes[0] == "ConditionalCheckFailed" and current in (None, db.RELEASED):
        log.info("Nothing to release", extra={"orderId": order_id, "reservationStatus": current})
        return {"reservationStatus": current or "NONE", "noop": True}

    raise OrderStateError(f"Release failed for {order_id}: cancellation codes {codes}, "
                          f"reservationStatus={current}")
