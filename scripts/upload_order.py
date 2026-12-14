"""Upload order files to s3://<orders-bucket>/incoming/ and follow the executions they trigger.

This is the real entry point of the system: the script only uploads; EventBridge
starts the workflow. It then looks for the execution whose input points at the
uploaded key, waits for it and prints the result.

    .venv/bin/python scripts/upload_order.py tests/orders/T1_valid.json [more files...]
    .venv/bin/python scripts/upload_order.py --no-wait tests/orders/T12a_last_unit.json tests/orders/T12b_last_unit.json

Negative checks (no execution should start; the script reports that after the timeout):

    .venv/bin/python scripts/upload_order.py --key notes/T1_valid.json tests/orders/T1_valid.json
    .venv/bin/python scripts/upload_order.py --key incoming/T1_valid.txt tests/orders/T1_valid.json
"""
import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from botocore.config import Config

from aws_env import PREFIX, TABLES, account_id, orders_bucket, session

# Polling several executions at once can hit Step Functions API throttling;
# adaptive retries back off instead of crashing.
sfn = session().client("stepfunctions", config=Config(retries={"mode": "adaptive", "max_attempts": 10}))
s3 = session().client("s3")
ddb = session().resource("dynamodb")


def state_machine_arn() -> str:
    return f"arn:aws:states:{session().region_name}:{account_id()}:stateMachine:{PREFIX}-order-processing"


def failed_state(execution_arn: str) -> str | None:
    """Name of the last state that was entered (for the summary line)."""
    events = sfn.get_execution_history(executionArn=execution_arn, reverseOrder=True, maxResults=60)["events"]
    for e in events:
        details = e.get("stateEnteredEventDetails")
        if details:
            return details["name"]
    return None


def order_record(file: str) -> dict | None:
    """The order's DynamoDB record (INVALID-<file name> when the file has no readable orderId)."""
    try:
        oid = json.loads(Path(file).read_text()).get("orderId")
    except ValueError:
        oid = f"INVALID-{Path(file).stem}"
    item = ddb.Table(TABLES["orders"]).get_item(Key={"orderId": oid}, ConsistentRead=True).get("Item")
    if not item:
        return None
    keys = ("orderId", "status", "rejectionReason", "failedStep", "totalAmount", "reservationStatus",
            "notificationStatus")
    return {k: (str(item[k]) if k in item else None) for k in keys}

FIND_TIMEOUT = 30   # seconds to wait for EventBridge to start the execution


def find_execution(sm_arn: str, bucket: str, key: str, since: datetime) -> str | None:
    """Return the ARN of the execution started for s3://bucket/key after `since`, or None."""
    deadline = time.time() + FIND_TIMEOUT
    seen: set[str] = set()
    while time.time() < deadline:
        for status in ("RUNNING", "SUCCEEDED", "FAILED"):
            page = sfn.list_executions(stateMachineArn=sm_arn, statusFilter=status, maxResults=50)
            for e in page["executions"]:
                if e["startDate"] < since or e["executionArn"] in seen:
                    continue
                seen.add(e["executionArn"])
                source = json.loads(sfn.describe_execution(executionArn=e["executionArn"])["input"])["source"]
                if source["bucket"] == bucket and source["key"] == key:
                    return e["executionArn"]
        time.sleep(1)
    return None


def upload_and_follow(path: str, key: str, sm_arn: str, bucket: str, wait: bool) -> dict:
    since = datetime.now(timezone.utc) - timedelta(seconds=2)
    s3.upload_file(path, bucket, key)
    result = {"file": Path(path).name, "key": key}
    if not wait:
        return result
    arn = find_execution(sm_arn, bucket, key, since)
    if not arn:
        return {**result, "status": f"NO EXECUTION within {FIND_TIMEOUT}s"}
    while (d := sfn.describe_execution(executionArn=arn))["status"] == "RUNNING":
        time.sleep(1)
    return {**result, "arn": arn, "status": d["status"], "error": d.get("error"),
            "cause": d.get("cause"), "endState": failed_state(arn)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("files", nargs="+")
    parser.add_argument("--key", help="custom S3 key (single file only), e.g. for negative checks")
    parser.add_argument("--no-wait", action="store_true", help="upload only, do not follow executions")
    args = parser.parse_args()
    if args.key and len(args.files) != 1:
        parser.error("--key works with exactly one file")

    sm_arn, bucket = state_machine_arn(), orders_bucket()
    keys = [args.key] if args.key else [f"incoming/{Path(f).name}" for f in args.files]
    with ThreadPoolExecutor(len(args.files)) as pool:
        results = list(pool.map(lambda fk: upload_and_follow(fk[0], fk[1], sm_arn, bucket, not args.no_wait),
                                zip(args.files, keys)))

    for path, r in zip(args.files, results):
        print(f"\n{r['file']} -> s3://{bucket}/{r['key']}")
        if "status" not in r:
            print("  uploaded (not followed)")
            continue
        print(f"  {r['status']}" + (f"  (last state: {r['endState']})" if r.get("endState") else ""))
        if r.get("error"):
            print(f"  error: {r['error']}\n  cause: {(r['cause'] or '')[:300]}")
        if r.get("arn"):
            print(f"  order: {order_record(path)}")
            print(f"  execution: {r['arn']}")


if __name__ == "__main__":
    main()
