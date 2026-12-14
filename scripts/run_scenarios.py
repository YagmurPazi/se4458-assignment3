"""Run the mandatory test scenarios T1-T13 end to end and write tests/test-results.md (Faz 6).

Every order goes through the real entry point: upload to s3://<orders-bucket>/incoming/
-> EventBridge -> order workflow. The script then checks the workflow outcome and the
database (orders, payments, stock) against the expected result.

    .venv/bin/python scripts/run_scenarios.py               # T11 = reporting workflow started now
    .venv/bin/python scripts/run_scenarios.py --scheduler   # T11 = wait for the real scheduler tick
                                                            #       (enables it, always disables it again)

The database is reset to the seed state before the run and left as the tests end
(run reset_db.py afterwards for a clean demo state).
"""
import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import scheduler
from aws_env import TABLES, orders_bucket, reports_bucket, session
from change_price import set_price
from reset_db import clear_table
from seed_db import seed
from upload_order import sfn, state_machine_arn, upload_and_follow

ROOT = Path(__file__).resolve().parent.parent
ORDERS = ROOT / "tests" / "orders"
RESULTS = ROOT / "tests" / "test-results.md"

ddb = session().resource("dynamodb")
SM_ARN, BUCKET = state_machine_arn(), orders_bucket()
rows: list[dict] = []


# ---------------------------------------------------------------- helpers
def upload(*files: str) -> list[dict]:
    """Upload files in parallel to incoming/ and wait for their executions."""
    with ThreadPoolExecutor(len(files)) as pool:
        return list(pool.map(lambda f: upload_and_follow(str(ORDERS / f), f"incoming/{f}", SM_ARN, BUCKET, True),
                             files))


def order(order_id: str) -> dict:
    return ddb.Table(TABLES["orders"]).get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item") or {}


def payment(order_id: str) -> dict:
    return ddb.Table(TABLES["payments"]).get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item") or {}


def stock() -> dict[str, tuple[int, int, int]]:
    """productId -> (onHand, available, reserved)."""
    items = ddb.Table(TABLES["products"]).scan(ConsistentRead=True)["Items"]
    return {p["productId"]: (int(p["onHandQuantity"]), int(p["availableQuantity"]), int(p["reservedQuantity"]))
            for p in sorted(items, key=lambda p: p["productId"])}


def history_count(execution_arn: str, event_type: str) -> int:
    events = sfn.get_execution_history(executionArn=execution_arn, maxResults=1000)["events"]
    return sum(1 for e in events if e["type"] == event_type)


def record(test: str, scenario: str, files: str, expected: str, actual: str, ok: bool, execs: list[dict]) -> None:
    names = ", ".join(e["arn"].rsplit(":", 1)[-1].split("_")[0] for e in execs if e.get("arn"))
    rows.append({"test": test, "scenario": scenario, "files": files, "expected": expected,
                 "actual": actual, "ok": ok, "executions": names or "-"})
    print(f"{'PASS' if ok else 'FAIL'}  {test}  {actual}")


def summary(o: dict) -> str:
    if not o:
        return "no order record"
    text = o["status"]
    if o.get("rejectionReason"):
        text += f" / {o['rejectionReason']} @{o.get('failedStep')}"
    elif o.get("totalAmount") is not None:
        text += f", ${o['totalAmount']}"
    return text


# ---------------------------------------------------------------- scenarios
def run_order_scenarios() -> None:
    seed_stock = stock()

    (e,) = upload("T1_valid.json")
    o = order("ORD-1001")
    record("T1", "Valid order", "T1_valid.json", "CONFIRMED, $395 (380 + 15 express)", summary(o),
           e["status"] == "SUCCEEDED" and o.get("status") == "CONFIRMED" and o.get("totalAmount") == Decimal(395), [e])

    execs = upload("T2_invalid_quantity.json", "T2b_not_json.json")
    o2, o2b = order("ORD-1002"), order("INVALID-T2b_not_json")
    record("T2", "Invalid order (quantity -1; second file is not JSON)", "T2_invalid_quantity.json, T2b_not_json.json",
           "REJECTED / INVALID_ORDER and INVALID_FORMAT", f"{summary(o2)}; {summary(o2b)}",
           o2.get("rejectionReason") == "INVALID_ORDER" and o2b.get("rejectionReason") == "INVALID_FORMAT"
           and all(x["status"] == "FAILED" for x in execs), execs)

    before = stock()
    (e,) = upload("T3_insufficient_stock.json")
    o = order("ORD-1003")
    record("T3", "Insufficient product availability (P300 x5, stock 1)", "T3_insufficient_stock.json",
           "REJECTED / INSUFFICIENT_STOCK, stock unchanged", f"{summary(o)}; stock unchanged: {stock() == before}",
           o.get("rejectionReason") == "INSUFFICIENT_STOCK" and stock() == before, [e])

    (e,) = upload("T4_blocked_customer.json")
    o = order("ORD-1004")
    record("T4", "Blocked customer (CUST-102)", "T4_blocked_customer.json", "REJECTED / CUSTOMER_BLOCKED", summary(o),
           o.get("rejectionReason") == "CUSTOMER_BLOCKED", [e])

    (e,) = upload("T5_multiple_products.json")
    o = order("ORD-1005")
    iterations = history_count(e["arn"], "MapIterationStarted")
    record("T5", "Order with multiple products (P100x2, P200, P400, express)", "T5_multiple_products.json",
           "CONFIRMED, $1437 (1580 - 10% + 15), Map ran 3 iterations",
           f"{summary(o)}, {len(o.get('items', []))} items saved, Map iterations: {iterations}",
           o.get("totalAmount") == Decimal(1437) and len(o.get("items", [])) == 3 and iterations == 3, [e])

    (e,) = upload("T6_payment_temporary_failure.json")
    o, p = order("ORD-1006"), payment("ORD-1006")
    failed = history_count(e["arn"], "TaskFailed") + history_count(e["arn"], "LambdaFunctionFailed")
    record("T6", "Temporary payment failure", "T6_payment_temporary_failure.json",
           "2 failed attempts, retried, CONFIRMED; 1 payment record with 3 attempts",
           f"{summary(o)}; payment {p.get('status')}, attempts {p.get('attempts')}; failed tasks in history: {failed}",
           o.get("status") == "CONFIRMED" and p.get("status") == "SUCCEEDED" and p.get("attempts") == 3, [e])

    before = stock()
    (e,) = upload("T7_payment_permanent_failure.json")
    o, p = order("ORD-1007"), payment("ORD-1007")
    record("T7", "Permanent payment failure", "T7_payment_permanent_failure.json",
           "REJECTED / PAYMENT_DECLINED, reservation released, stock unchanged",
           f"{summary(o)}; payment {p.get('status')}; reservation {o.get('reservationStatus')}; "
           f"stock unchanged: {stock() == before}",
           o.get("rejectionReason") == "PAYMENT_DECLINED" and o.get("reservationStatus") == "RELEASED"
           and stock() == before, [e])

    before, paid_before = stock(), payment("ORD-1001")
    (e,) = upload("T8_duplicate_of_T1.json")
    p = payment("ORD-1001")
    record("T8", "Duplicate order submission (T1 content, new file name)", "T8_duplicate_of_T1.json",
           "DuplicateIgnored; no second payment, no second stock deduction",
           f"{e['status']} at {e.get('endState')}; payment attempts {p.get('attempts')}; "
           f"stock unchanged: {stock() == before}",
           e.get("endState") == "DuplicateIgnored" and p == paid_before and stock() == before, [e])

    # T9: physical stock must equal seed minus everything sold in CONFIRMED orders.
    confirmed = [o for o in ddb.Table(TABLES["orders"]).scan(ConsistentRead=True)["Items"]
                 if o["status"] == "CONFIRMED"]
    expected = {pid: v[0] for pid, v in seed_stock.items()}
    for o in confirmed:
        for i in o["items"]:
            expected[i["productId"]] -= int(i["quantity"])
    now = stock()
    ok = all(now[pid] == (expected[pid], expected[pid], 0) for pid in now)
    record("T9", "Inventory after successful orders (T1, T5, T6)", "-",
           "onHand = available = seed - sold, reserved = 0: " + ", ".join(f"{k} {v}" for k, v in expected.items()),
           ", ".join(f"{k} {v[0]}/{v[1]}/{v[2]}" for k, v in now.items()) + " (onHand/available/reserved)", ok, [])

    old_price = set_price("P100", "200")
    (e,) = upload("T10_after_price_change.json")
    o1, o10 = order("ORD-1001"), order("ORD-1010")
    p100_line = next(i for i in o1["items"] if i["productId"] == "P100")
    record("T10", f"Product price change after completion (P100 ${old_price} -> $200)", "T10_after_price_change.json",
           "ORD-1001 still $395 with P100 at $150; new ORD-1010 uses $200",
           f"ORD-1001 ${o1['totalAmount']} (P100 ${p100_line['unitPrice']}); ORD-1010 {summary(o10)}",
           o1["totalAmount"] == Decimal(395) and p100_line["unitPrice"] == Decimal(150)
           and o10.get("totalAmount") == Decimal(200), [e])

    execs = upload("T12a_last_unit.json", "T12b_last_unit.json")
    a, b = order("ORD-1201"), order("ORD-1202")
    statuses = sorted([a.get("status"), b.get("status")])
    loser = a if a.get("status") == "REJECTED" else b
    record("T12", "Extra: two orders for the last P300 at the same time", "T12a_last_unit.json, T12b_last_unit.json",
           "exactly one CONFIRMED, the other rejected; P300 0/0/0, never negative",
           f"ORD-1201 {summary(a)}; ORD-1202 {summary(b)}; P300 {stock()['P300']}",
           statuses == ["CONFIRMED", "REJECTED"] and stock()["P300"] == (0, 0, 0)
           and loser.get("rejectionReason") in ("OUT_OF_STOCK", "INSUFFICIENT_STOCK"), execs)

    (e,) = upload("T13_notification_failure.json")
    o, p = order("ORD-1301"), payment("ORD-1301")
    record("T13", "Extra: notification failure", "T13_notification_failure.json",
           "CONFIRMED, notificationStatus FAILED, payment taken once",
           f"{summary(o)}; notification {o.get('notificationStatus')}; payment attempts {p.get('attempts')}",
           o.get("status") == "CONFIRMED" and o.get("notificationStatus") == "FAILED" and p.get("attempts") == 1, [e])


def run_report_scenario(use_scheduler: bool, run_started: datetime) -> dict:
    """T11: a report is generated and its numbers match the database for the same window."""
    if use_scheduler:
        start = datetime.now(timezone.utc)
        scheduler.set_state("ENABLED")
        try:
            arn = None
            while not arn and (datetime.now(timezone.utc) - start).seconds < 420:
                time.sleep(10)
                arn = next((x["executionArn"] for x in
                            sfn.list_executions(stateMachineArn=scheduler.state_machine_arn(), maxResults=10)["executions"]
                            if not x["name"].startswith("manual-") and x["startDate"] >= start), None)
        finally:
            scheduler.set_state("DISABLED")
        how = "EventBridge Scheduler (automatic)"
    else:
        minutes = int((datetime.now(timezone.utc) - run_started).total_seconds() // 60) + 2
        arn = sfn.start_execution(stateMachineArn=scheduler.state_machine_arn(), name=f"manual-{int(time.time())}",
                                  input=json.dumps({"windowMinutes": minutes}))["executionArn"]
        how = "reporting workflow started by the script (scheduler not enabled)"

    if not arn:
        record("T11", "Scheduled workflow execution", "-", "report generated automatically", "no execution", False, [])
        return {}
    while (d := sfn.describe_execution(executionArn=arn))["status"] == "RUNNING":
        time.sleep(1)
    out = json.loads(d["output"])
    report = json.loads(session().client("s3").get_object(Bucket=reports_bucket(), Key=out["s3Key"])["Body"].read())

    in_window = [o for o in ddb.Table(TABLES["orders"]).scan(ConsistentRead=True)["Items"]
                 if o["status"] in ("CONFIRMED", "REJECTED")
                 and report["periodStart"] <= o.get("processedAt", "") < report["periodEnd"]]
    ok_db = [o for o in in_window if o["status"] == "CONFIRMED"]
    db_view = (len(in_window), len(ok_db), len(in_window) - len(ok_db), sum(o["totalAmount"] for o in ok_db))
    rep_view = (report["totalProcessedOrders"], report["successfulOrders"], report["rejectedOrders"],
                Decimal(str(report["totalRevenue"])))
    record("T11", f"Scheduled workflow execution - {how}", "-",
           "report in S3; total / successful / rejected / revenue equal the DB for the same window",
           f"s3://…/{out['s3Key']}: {rep_view[0]} / {rep_view[1]} / {rep_view[2]} / ${rep_view[3]} "
           f"(DB: {db_view[0]} / {db_view[1]} / {db_view[2]} / ${db_view[3]})",
           d["status"] == "SUCCEEDED" and rep_view == db_view, [{"arn": arn}])
    return report


# ---------------------------------------------------------------- output
def write_results(report: dict, started: datetime) -> None:
    order_of = {f"T{i}": i for i in range(1, 14)}
    lines = [
        "# Test Scenarios and Results",
        "",
        f"Run: {started:%Y-%m-%d %H:%M} UTC, region eu-north-1, generated by `scripts/run_scenarios.py`.",
        "Every order was submitted by uploading its file to `s3://<orders-bucket>/incoming/`; EventBridge started",
        "the workflow. Expected and actual results are checked against DynamoDB, not only the execution status.",
        "Input files: [`tests/orders/`](orders/). Seed data: [`db/seed/`](../db/seed/).",
        "",
        f"**{sum(r['ok'] for r in rows)} / {len(rows)} passed.**",
        "",
        "| # | Scenario | Input | Expected | Actual | Result | Execution |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in sorted(rows, key=lambda r: order_of[r["test"]]):
        lines.append(f"| {r['test']} | {r['scenario']} | {r['files']} | {r['expected']} | {r['actual']} | "
                     f"{'✅ PASS' if r['ok'] else '❌ FAIL'} | {r['executions']} |")
    if report:
        lines += ["", "## T11 report stored in S3", "", "```json", json.dumps(report, indent=2), "```"]
    RESULTS.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nWrote {RESULTS.relative_to(ROOT)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scheduler", action="store_true", help="T11 waits for the real scheduler tick")
    args = parser.parse_args()

    started = datetime.now(timezone.utc)
    for name in TABLES.values():        # same as reset_db.py --yes
        clear_table(name)
    seed()
    run_order_scenarios()
    report = run_report_scenario(args.scheduler, started)
    write_results(report, started)


if __name__ == "__main__":
    main()
