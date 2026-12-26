"""generate-report: summary of orders finalised in a reporting window (assumption A13).

Window = [scheduledTime - windowMinutes, scheduledTime)  (half-open, UTC).
EventBridge Scheduler passes its own scheduled time, so consecutive runs cover
consecutive windows with no gap and no overlap.

Reads the sparse ProcessedDateIndex (only CONFIRMED / REJECTED orders carry
processedDate), so orders still PROCESSING and duplicates are never counted.

Input : {"scheduledTime": "2026-12-12T10:05:00Z" (optional, default now), "windowMinutes": 5}
Output: {"report": {...}, "orderCount": n, "s3Key": "reports/YYYY/MM/DD/report-<end>.json"}
        The workflow writes `report` to S3 (SDK integration), not this Lambda.
"""
import uuid
from datetime import timedelta

from boto3.dynamodb.conditions import Key

from shared import db, rules
from shared.clock import day, iso, parse_iso, utc_now
from shared.jsonutil import to_jsonable
from shared.log import get_logger
from shared.money import to_money

log = get_logger("GenerateReport")
INDEX = "ProcessedDateIndex"


def window(scheduled_time: str | None, window_minutes: int):
    end = parse_iso(scheduled_time) if scheduled_time else utc_now()
    end = end.replace(microsecond=0)
    return end - timedelta(minutes=window_minutes), end


def days_between(start, end) -> list[str]:
    days, cursor = [], start
    while day(cursor) <= day(end):
        days.append(day(cursor))
        cursor += timedelta(days=1)
    return days


def fetch_orders(start, end):
    """Yield the orders of the window page by page, so memory use does not grow with their number."""
    start_s, end_s = iso(start), iso(end)
    for d in days_between(start, end):
        kwargs = {"IndexName": INDEX,
                  "KeyConditionExpression": Key("processedDate").eq(d) & Key("processedAt").between(start_s, end_s),
                  "ProjectionExpression": "#status, totalAmount, rejectionReason, processedAt",
                  "ExpressionAttributeNames": {"#status": "status"}}
        while True:
            page = db.orders().query(**kwargs)
            yield from (i for i in page["Items"] if i["processedAt"] < end_s)   # half-open window
            if "LastEvaluatedKey" not in page:
                break
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def summarise(orders) -> dict:
    """Totals of an iterable of orders, read once."""
    confirmed, revenue = 0, to_money(0)
    by_reason: dict[str, int] = {}
    for o in orders:
        if o.get("status") == db.CONFIRMED:
            confirmed += 1
            revenue += to_money(o.get("totalAmount", 0))
        elif o.get("status") == db.REJECTED:
            reason = o.get("rejectionReason", "UNKNOWN")
            by_reason[reason] = by_reason.get(reason, 0) + 1
    rejected = sum(by_reason.values())
    return {
        "totalProcessedOrders": confirmed + rejected,
        "successfulOrders": confirmed,
        "rejectedOrders": rejected,
        "totalRevenue": revenue,
        "currency": rules.CURRENCY,
        "rejectionsByReason": dict(sorted(by_reason.items())),
    }


def handler(event, context):
    window_minutes = int(event.get("windowMinutes") or 5)
    start, end = window(event.get("scheduledTime"), window_minutes)
    summary = summarise(fetch_orders(start, end))

    report = {
        "reportId": f"RPT-{end.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}",
        "generatedAt": iso(utc_now()),
        "periodStart": iso(start),
        "periodEnd": iso(end),
        "windowMinutes": window_minutes,
        **summary,
        "note": None,
    }
    s3_key = f"reports/{end.strftime('%Y/%m/%d')}/report-{end.strftime('%Y%m%dT%H%M%SZ')}.json"
    log.info("Report generated", extra={"reportId": report["reportId"], "orders": summary["totalProcessedOrders"],
                                        "periodStart": report["periodStart"], "periodEnd": report["periodEnd"]})
    return to_jsonable({"report": report, "orderCount": summary["totalProcessedOrders"], "s3Key": s3_key})
