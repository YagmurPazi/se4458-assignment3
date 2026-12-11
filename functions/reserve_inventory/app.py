"""reserve-inventory: hold stock for an order BEFORE payment (assumption A7, A8).

One DynamoDB transaction:
  Orders   : reservationStatus = RESERVED      if the order has no reservation yet
  Products : available -= q, reserved += q     if available >= q   (one per item)

Either every item is reserved or none is. When two orders race for the last unit,
DynamoDB lets exactly one transaction succeed; the other fails its condition and is
rejected here with OutOfStockError, before any payment is attempted.

Input : {"orderId": "...", "items": [{"productId", "quantity"}, ...]}   (pricing.items)
Output: {"reservationStatus": "RESERVED", "reservedAt": "...", "idempotentReplay": bool}
Raises: OutOfStockError (-> reject), TransactionConflictError (-> retry), OrderStateError
"""
from shared import db
from shared.clock import iso, utc_now
from shared.errors import OrderStateError, OutOfStockError
from shared.log import get_logger

log = get_logger("ReserveInventory")


def handler(event, context):
    order_id = event["orderId"]
    items = event["items"]
    now = iso(utc_now())

    transaction = [{
        "Update": {
            "TableName": db.orders().name,
            "Key": {"orderId": order_id},
            "UpdateExpression": "SET reservationStatus = :reserved, reservedAt = :now, updatedAt = :now",
            "ConditionExpression": "attribute_exists(orderId) AND attribute_not_exists(reservationStatus)",
            "ExpressionAttributeValues": {":reserved": db.RESERVED, ":now": now},
        }
    }]
    for item in items:
        transaction.append({
            "Update": {
                "TableName": db.products().name,
                "Key": {"productId": item["productId"]},
                "UpdateExpression": ("SET availableQuantity = availableQuantity - :q, "
                                     "reservedQuantity = reservedQuantity + :q, updatedAt = :now"),
                "ConditionExpression": "attribute_exists(productId) AND availableQuantity >= :q",
                "ExpressionAttributeValues": {":q": int(item["quantity"]), ":now": now},
            }
        })

    codes = db.transact_write(transaction)
    if codes is None:
        log.info("Inventory reserved", extra={"orderId": order_id, "items": items})
        return {"reservationStatus": db.RESERVED, "reservedAt": now, "idempotentReplay": False}

    if codes[0] == "ConditionalCheckFailed":
        # The order item itself failed: either this step already ran (Lambda retry)
        # or the order is in an unexpected state.
        order = db.get_order(order_id) or {}
        current = order.get("reservationStatus")
        if current in (db.RESERVED, db.COMMITTED):
            log.info("Reservation already exists, replay ignored", extra={"orderId": order_id})
            return {"reservationStatus": current, "reservedAt": order.get("reservedAt"), "idempotentReplay": True}
        raise OrderStateError(f"Order {order_id} cannot be reserved (exists={bool(order)}, "
                              f"reservationStatus={current})")

    short = [items[i - 1]["productId"] for i, c in enumerate(codes) if i > 0 and c == "ConditionalCheckFailed"]
    log.warning("Reservation failed: out of stock", extra={"orderId": order_id, "products": short})
    raise OutOfStockError(f"Insufficient stock at reservation time for: {', '.join(short)}")
