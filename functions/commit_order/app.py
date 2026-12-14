"""commit-order: confirm a paid order and update inventory atomically (assumption A10).

One DynamoDB transaction:
  Orders   : status = CONFIRMED, reservationStatus = COMMITTED, price snapshot,
             totals, payment reference, processedAt / processedDate
             -- only if status = PROCESSING and reservationStatus = RESERVED
  Products : reserved -= q, onHand -= q        (one per item)

Because inventory and the CONFIRMED status are written in the same transaction,
there is no state in which the stock was deducted but the order is not confirmed
(or the other way round). Physical stock (onHandQuantity) only changes here,
i.e. only for successfully completed orders.

Input : {"orderId", "pricing": {...}, "payment": {"paymentId", ...}}
Output: {"status": "CONFIRMED", "processedAt": "...", "totalAmount": n, "idempotentReplay": bool}
Raises: TransactionConflictError (-> retry), OrderStateError (-> refund + release + reject)
"""
from shared import db, rules
from shared.clock import day, iso, utc_now
from shared.errors import OrderStateError
from shared.log import get_logger
from shared.money import to_money

log = get_logger("CommitOrder")


def handler(event, context):
    order_id = event["orderId"]
    pricing = event["pricing"]
    payment = event["payment"]
    now_dt = utc_now()
    now = iso(now_dt)

    snapshot = [{
        "productId": i["productId"],
        "name": i.get("name"),
        "quantity": int(i["quantity"]),
        "unitPrice": to_money(i["unitPrice"]),
        "lineTotal": to_money(i["lineTotal"]),
    } for i in pricing["items"]]

    transaction = [{
        "Update": {
            "TableName": db.orders().name,
            "Key": {"orderId": order_id},
            "UpdateExpression": (
                "SET #status = :confirmed, reservationStatus = :committed, #items = :items, "
                "subtotal = :subtotal, discount = :discount, deliveryCharge = :delivery, "
                "totalAmount = :total, currency = :currency, paymentId = :paymentId, "
                "paymentStatus = :paid, processedAt = :now, processedDate = :day, updatedAt = :now"
            ),
            "ConditionExpression": "#status = :processing AND reservationStatus = :reserved",
            "ExpressionAttributeNames": {"#status": "status", "#items": "items"},  # reserved words
            "ExpressionAttributeValues": {
                ":confirmed": db.CONFIRMED, ":committed": db.COMMITTED, ":items": snapshot,
                ":subtotal": to_money(pricing["subtotal"]), ":discount": to_money(pricing["discount"]),
                ":delivery": to_money(pricing["deliveryCharge"]), ":total": to_money(pricing["totalAmount"]),
                ":currency": pricing.get("currency", rules.CURRENCY), ":paymentId": payment["paymentId"],
                ":paid": "SUCCEEDED", ":now": now, ":day": day(now_dt),
                ":processing": db.PROCESSING, ":reserved": db.RESERVED,
            },
        }
    }]
    for item in snapshot:
        transaction.append({
            "Update": {
                "TableName": db.products().name,
                "Key": {"productId": item["productId"]},
                "UpdateExpression": ("SET reservedQuantity = reservedQuantity - :q, "
                                     "onHandQuantity = onHandQuantity - :q, updatedAt = :now"),
                "ConditionExpression": "reservedQuantity >= :q AND onHandQuantity >= :q",
                "ExpressionAttributeValues": {":q": item["quantity"], ":now": now},
            }
        })

    codes = db.transact_write(transaction)
    if codes is None:
        log.info("Order confirmed, inventory updated",
                 extra={"orderId": order_id, "totalAmount": str(pricing["totalAmount"])})
        return {"status": db.CONFIRMED, "processedAt": now, "totalAmount": pricing["totalAmount"],
                "idempotentReplay": False}

    order = db.get_order(order_id) or {}
    if (codes[0] == "ConditionalCheckFailed" and order.get("status") == db.CONFIRMED
            and order.get("reservationStatus") == db.COMMITTED):
        log.info("Order already committed, replay ignored", extra={"orderId": order_id})
        return {"status": db.CONFIRMED, "processedAt": order.get("processedAt"),
                "totalAmount": pricing["totalAmount"], "idempotentReplay": True}

    raise OrderStateError(f"Commit failed for {order_id}: cancellation codes {codes}, "
                          f"status={order.get('status')}, reservationStatus={order.get('reservationStatus')}")
