"""register-order: idempotency gate (assumption A11).

Creates the order record in PROCESSING state only if no order with this orderId
exists yet. A second submission of the same orderId (same file uploaded twice,
a re-named copy, or a duplicate S3 -> EventBridge delivery) is detected here,
before any payment or inventory change happens.

Input : {"order": {...}, "source": {"bucket", "key"}, "executionArn": "..."}
Output: {"isDuplicate": bool, "existingStatus": str | null, "existingExecutionArn": str | null}
"""
from botocore.exceptions import ClientError

from shared import db
from shared.clock import iso, utc_now
from shared.log import get_logger

log = get_logger("RegisterOrder")


def handler(event, context):
    order = event["order"]
    source = event.get("source", {})
    order_id = order["orderId"]
    now = iso(utc_now())

    item = {
        "orderId": order_id,
        "customerId": order["customerId"],
        "status": db.PROCESSING,
        "paymentMethod": order["paymentMethod"],
        "deliveryType": order["deliveryType"],
        "requestedItems": [{"productId": i["productId"], "quantity": i["quantity"]} for i in order["items"]],
        "sourceBucket": source.get("bucket"),
        "sourceKey": source.get("key"),
        "executionArn": event.get("executionArn"),
        "createdAt": now,
        "updatedAt": now,
    }

    try:
        db.orders().put_item(Item=item, ConditionExpression="attribute_not_exists(orderId)")
    except ClientError as err:
        if not db.is_conditional_failure(err):
            raise
        existing = db.get_order(order_id) or {}
        log.warning("Duplicate order submission ignored",
                    extra={"orderId": order_id, "existingStatus": existing.get("status"),
                           "sourceKey": source.get("key")})
        return {"isDuplicate": True,
                "existingStatus": existing.get("status"),
                "existingExecutionArn": existing.get("executionArn")}

    log.info("Order registered", extra={"orderId": order_id})
    return {"isDuplicate": False, "existingStatus": None, "existingExecutionArn": None}
