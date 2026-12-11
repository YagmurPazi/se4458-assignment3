"""calculate-total: order pricing (assumptions A4, A5, A6).

Input : {"items": [<CheckProduct results>], "deliveryType": "EXPRESS" | "STANDARD"}
Output: pricing object; the per-item unitPrice is the snapshot stored with the order,
        so later product price changes never change this order's amounts (T10).

Rules:
  subtotal       = sum(unitPrice * quantity)
  discount       = 10% of subtotal if subtotal > 500 (500 itself gets no discount)
  deliveryCharge = 15 for EXPRESS (added after discount, not discounted), 0 for STANDARD
  totalAmount    = subtotal - discount + deliveryCharge
"""
from shared import rules
from shared.jsonutil import to_jsonable
from shared.log import get_logger
from shared.money import to_money

log = get_logger("CalculateTotal")


def compute(items: list[dict], delivery_type: str) -> dict:
    lines = []
    subtotal = to_money(0)
    for item in items:
        unit_price = to_money(item["unitPrice"])
        quantity = int(item["requestedQuantity"])
        line_total = to_money(unit_price * quantity)
        subtotal += line_total
        lines.append({
            "productId": item["productId"],
            "name": item.get("name"),
            "quantity": quantity,
            "unitPrice": unit_price,
            "lineTotal": line_total,
        })

    discount = to_money(subtotal * rules.DISCOUNT_RATE) if subtotal > rules.DISCOUNT_THRESHOLD else to_money(0)
    delivery_charge = rules.DELIVERY_CHARGES[delivery_type]
    total = to_money(subtotal - discount + delivery_charge)

    return {
        "items": lines,
        "subtotal": subtotal,
        "discountRate": rules.DISCOUNT_RATE if discount > 0 else to_money(0),
        "discount": discount,
        "deliveryType": delivery_type,
        "deliveryCharge": delivery_charge,
        "totalAmount": total,
        "currency": rules.CURRENCY,
    }


def handler(event, context):
    pricing = compute(event["items"], event["deliveryType"])
    log.info("Total calculated", extra={"orderId": event.get("orderId"),
                                        "totalAmount": str(pricing["totalAmount"])})
    return to_jsonable(pricing)
