"""send-notification: simulated customer notification (assumption A12).

The "notification" is a structured CloudWatch log line (channel = EMAIL, simulated)
and is recorded on the order (notificationStatus / notificationMessage).
It runs after payment and the workflow never loops back, so a notification
failure can never cause a second payment.

Simulation: `simulation.notification = "FAILURE"` raises NotificationError on every
attempt (the workflow retries twice, then marks notificationStatus = FAILED).

Input : {"orderId", "outcome": "CONFIRMED" | "REJECTED", "customer": {...} | null,
         "totalAmount": n | null, "reason": str | null, "order": {...} | "simulation": {...},
         "recordOnOrder": bool (default true)}
Output: {"notificationStatus": "SENT" | "SKIPPED_NO_CONTACT", "message": "..."}
"""
from botocore.exceptions import ClientError

from shared import db
from shared.clock import iso, utc_now
from shared.errors import NotificationError
from shared.log import get_logger

log = get_logger("SendNotification")


def build_message(order_id: str, outcome: str, name: str | None, total, reason: str | None) -> str:
    greeting = f"Dear {name}," if name else "Dear customer,"
    if outcome == "CONFIRMED":
        return f"{greeting} your order {order_id} is confirmed. Total charged: ${float(total):.2f}."
    return f"{greeting} unfortunately your order {order_id} could not be completed (reason: {reason})."


def handler(event, context):
    order_id = event["orderId"]
    outcome = event["outcome"]
    customer = event.get("customer") or {}
    simulation = event.get("simulation") or (event.get("order") or {}).get("simulation") or {}

    if simulation.get("notification") == "FAILURE":
        log.warning("Notification failed (simulated)", extra={"orderId": order_id})
        raise NotificationError(f"Notification service unavailable for {order_id} (simulated)")

    message = build_message(order_id, outcome, customer.get("name"), event.get("totalAmount") or 0,
                            event.get("reason"))
    email = customer.get("email")
    status = "SENT" if email else "SKIPPED_NO_CONTACT"
    log.info("NOTIFICATION", extra={"orderId": order_id, "channel": "EMAIL (simulated)",
                                    "to": email, "outcome": outcome, "text": message,
                                    "notificationStatus": status})

    if event.get("recordOnOrder", True):
        try:
            db.orders().update_item(
                Key={"orderId": order_id},
                UpdateExpression="SET notificationStatus = :s, notificationMessage = :m, notifiedAt = :now",
                ConditionExpression="attribute_exists(orderId)",
                ExpressionAttributeValues={":s": status, ":m": message, ":now": iso(utc_now())},
            )
        except ClientError as err:
            if not db.is_conditional_failure(err):
                raise
    return {"notificationStatus": status, "message": message}
