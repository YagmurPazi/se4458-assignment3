"""validate-order: structural and format validation of an order (assumption A1).

Input : the parsed order object
Output: {"valid": bool, "errors": [str]}

Only checks what can be decided from the order itself. Whether the customer or
products exist / are eligible is decided later against the database.
Fields this function does not check (e.g. a unitPrice, totalAmount or coupon in the file) are
ignored by the workflow: prices always come from the Products table.
"""
import re

from shared import rules
from shared.log import get_logger

log = get_logger("ValidateOrder")


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _matches(value, pattern: str) -> bool:
    """Whole-string match: rejects non-strings, surrounding spaces and a trailing newline."""
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def _one_of(value, allowed: set[str]) -> bool:
    """Set membership that also works for lists and objects, which cannot be looked up in a set."""
    return isinstance(value, str) and value in allowed


def validate(order) -> list[str]:
    if not isinstance(order, dict):
        return ["Order must be a JSON object"]

    errors: list[str] = []

    order_id = order.get("orderId")
    if not _matches(order_id, rules.ORDER_ID_PATTERN):
        errors.append("orderId is required and must match ORD-<number> (no leading zero, no spaces)")

    if not _matches(order.get("customerId"), rules.CUSTOMER_ID_PATTERN):
        errors.append("customerId is required and must match CUST-<digits>")

    items = order.get("items")
    if not isinstance(items, list) or not items:
        errors.append("items must be a non-empty list")
    elif len(items) > rules.MAX_ITEMS:
        errors.append(f"an order may contain at most {rules.MAX_ITEMS} items")
    else:
        seen: set[str] = set()
        for i, item in enumerate(items):
            if not isinstance(item, dict):
                errors.append(f"items[{i}] must be an object")
                continue
            pid = item.get("productId")
            if not _matches(pid, rules.PRODUCT_ID_PATTERN):
                errors.append(f"items[{i}].productId is required and must match P<digits>")
            elif pid in seen:
                errors.append(f"items[{i}].productId {pid} appears more than once")
            else:
                seen.add(pid)
            qty = item.get("quantity")
            if not _is_int(qty) or not rules.MIN_QUANTITY <= qty <= rules.MAX_QUANTITY:
                errors.append(f"items[{i}].quantity must be an integer between "
                              f"{rules.MIN_QUANTITY} and {rules.MAX_QUANTITY}")

    if not _one_of(order.get("paymentMethod"), rules.PAYMENT_METHODS):
        errors.append(f"paymentMethod must be one of {sorted(rules.PAYMENT_METHODS)}")

    if not _one_of(order.get("deliveryType"), rules.DELIVERY_TYPES):
        errors.append(f"deliveryType must be one of {sorted(rules.DELIVERY_TYPES)}")

    simulation = order.get("simulation")
    if simulation is not None:
        if not isinstance(simulation, dict):
            errors.append("simulation must be an object")
        else:
            if simulation.get("payment") not in (None, *rules.PAYMENT_SIMULATIONS):
                errors.append(f"simulation.payment must be one of {sorted(rules.PAYMENT_SIMULATIONS)}")
            if simulation.get("notification") not in (None, *rules.NOTIFICATION_SIMULATIONS):
                errors.append(f"simulation.notification must be one of {sorted(rules.NOTIFICATION_SIMULATIONS)}")

    return errors


def handler(event, context):
    errors = validate(event)
    order_id = event.get("orderId") if isinstance(event, dict) else None
    log.info("Order validated", extra={"orderId": order_id, "valid": not errors, "errors": errors})
    return {"valid": not errors, "errors": errors}
