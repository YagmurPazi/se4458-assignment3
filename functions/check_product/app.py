"""check-product: price and availability of ONE order item (runs inside the Map state).

Input : {"productId": "P100", "quantity": 2}
Output: {"productId", "name", "unitPrice", "requestedQuantity", "availableQuantity",
         "available": bool, "reason": null | PRODUCT_NOT_FOUND | INSUFFICIENT_STOCK}

This is an early, read-only check so obviously unfulfillable orders are rejected
before pricing and payment. The authoritative stock check is the conditional
write in reserve-inventory (another order may take the stock in between).
The unitPrice read here becomes the order's price snapshot (assumption A6).
"""
from shared import db
from shared.jsonutil import to_jsonable
from shared.log import get_logger

log = get_logger("CheckProduct")


def handler(event, context):
    product_id = event["productId"]
    quantity = int(event["quantity"])
    item = db.products().get_item(Key={"productId": product_id}, ConsistentRead=True).get("Item")

    if item is None:
        result = {"productId": product_id, "name": None, "unitPrice": None,
                  "requestedQuantity": quantity, "availableQuantity": 0,
                  "available": False, "reason": "PRODUCT_NOT_FOUND"}
    else:
        available_qty = int(item["availableQuantity"])
        available = available_qty >= quantity
        result = {"productId": product_id, "name": item.get("name"), "unitPrice": item["unitPrice"],
                  "requestedQuantity": quantity, "availableQuantity": available_qty,
                  "available": available, "reason": None if available else "INSUFFICIENT_STOCK"}

    log.info("Product checked", extra={"productId": product_id, "requested": quantity,
                                       "available": result["available"], "reason": result["reason"]})
    return to_jsonable(result)
