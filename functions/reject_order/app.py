"""reject-order: persist a REJECTED result (every rejection path ends here).

Writes status = REJECTED with the reason and the step that caused it, so the
database alone tells which operation failed (monitoring requirement 5.6).

Order identity (assumption A2):
  * a usable orderId in the file  -> that id
  * otherwise (unreadable file, missing/invalid id) -> "INVALID-<file name>"

Safety: the write only succeeds if the order does not exist yet, or is still
PROCESSING and was registered by this same execution. A bad re-submission can
therefore never overwrite a finished order or one that another execution is processing.

Input : {"order": {...} | null, "source": {"bucket", "key"}, "executionArn",
         "rejection": {"reason", "failedStep", "details"}, "pricing": {...} | null,
         "refund": {...} | null}
Output: {"orderId", "status": "REJECTED", "reason", "persisted": bool}
"""
import re
from pathlib import PurePosixPath

from botocore.exceptions import ClientError

from shared import db
from shared.clock import day, iso, utc_now
from shared.log import get_logger
from shared.money import to_money

log = get_logger("RejectOrder")


def resolve_order_id(order, source) -> str:
    order_id = order.get("orderId") if isinstance(order, dict) else None
    if isinstance(order_id, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", order_id):
        return order_id
    stem = PurePosixPath((source or {}).get("key") or "unknown").stem
    return "INVALID-" + (re.sub(r"[^A-Za-z0-9._-]", "_", stem)[:64] or "unknown")


def _text(value, limit=1000):
    return None if value is None else str(value)[:limit]


def handler(event, context):
    order = event.get("order") if isinstance(event.get("order"), dict) else {}
    source = event.get("source") or {}
    rejection = event.get("rejection") or {}
    pricing = event.get("pricing") or {}
    refund = event.get("refund") or {}
    order_id = resolve_order_id(order, source)
    reason = rejection.get("reason") or "UNKNOWN"
    now_dt = utc_now()
    now = iso(now_dt)

    values = {
        ":rejected": db.REJECTED, ":processing": db.PROCESSING,
        ":reason": reason, ":step": rejection.get("failedStep") or "Unknown",
        ":details": _text(rejection.get("details")) or "-",
        ":total": to_money(pricing.get("totalAmount", 0)),
        ":now": now, ":day": day(now_dt),
        ":bucket": source.get("bucket") or "-", ":key": source.get("key") or "-",
        ":exec": event.get("executionArn") or "-",
    }
    sets = [
        "#status = :rejected", "rejectionReason = :reason", "failedStep = :step",
        "rejectionDetails = :details", "totalAmount = :total",
        "processedAt = :now", "processedDate = :day", "updatedAt = :now",
        "createdAt = if_not_exists(createdAt, :now)",
        "sourceBucket = if_not_exists(sourceBucket, :bucket)",
        "sourceKey = if_not_exists(sourceKey, :key)", "executionArn = :exec",
    ]
    if isinstance(order.get("customerId"), str) and order["customerId"]:
        sets.append("customerId = if_not_exists(customerId, :customer)")
        values[":customer"] = order["customerId"]
    if refund.get("refundStatus"):
        sets.append("refundStatus = :refund")
        values[":refund"] = refund["refundStatus"]

    try:
        db.orders().update_item(
            Key={"orderId": order_id},
            UpdateExpression="SET " + ", ".join(sets),
            ConditionExpression=("attribute_not_exists(orderId) OR "
                                 "(#status = :processing AND executionArn = :exec)"),
            ExpressionAttributeNames={"#status": "status"},
            ExpressionAttributeValues=values,
        )
    except ClientError as err:
        if not db.is_conditional_failure(err):
            raise
        existing = db.get_order(order_id) or {}
        log.warning("Order is finalised or owned by another execution; rejection not persisted",
                    extra={"orderId": order_id, "existingStatus": existing.get("status"), "reason": reason})
        return {"orderId": order_id, "status": db.REJECTED, "reason": reason, "persisted": False}

    log.info("Order rejected", extra={"orderId": order_id, "reason": reason,
                                      "failedStep": rejection.get("failedStep")})
    return {"orderId": order_id, "status": db.REJECTED, "reason": reason, "persisted": True}
