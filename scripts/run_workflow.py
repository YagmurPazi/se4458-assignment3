"""Start the order workflow manually for one or more order files (Faz 3, before EventBridge).

Uploads each file to s3://<orders-bucket>/manual/<file name> (NOT incoming/, so the
EventBridge rule added in Faz 4 never fires for these), starts an execution with the
same input EventBridge will send, waits for it and prints the result and the order
record from DynamoDB.

    .venv/bin/python scripts/run_workflow.py tests/orders/T1_valid.json [more files...]
    .venv/bin/python scripts/run_workflow.py --parallel tests/orders/T12a_last_unit.json tests/orders/T12b_last_unit.json
"""
import json
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from aws_env import PREFIX, TABLES, account_id, orders_bucket, session

sfn = session().client("stepfunctions")
s3 = session().client("s3")
ddb = session().resource("dynamodb")


def state_machine_arn() -> str:
    region = session().region_name
    return f"arn:aws:states:{region}:{account_id()}:stateMachine:{PREFIX}-order-processing"


def failed_state(execution_arn: str) -> str | None:
    """Name of the last state that was entered before the failure (for the summary line)."""
    events = sfn.get_execution_history(executionArn=execution_arn, reverseOrder=True, maxResults=60)["events"]
    for e in events:
        details = e.get("stateEnteredEventDetails")
        if details:
            return details["name"]
    return None


def run(path: str, sm_arn: str, bucket: str) -> dict:
    file = Path(path)
    key = f"manual/{file.name}"
    s3.upload_file(str(file), bucket, key)
    payload = {"source": {"bucket": bucket, "key": key, "eventId": f"manual-{uuid.uuid4()}",
                          "eventTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}}
    name = f"manual-{file.stem[:40]}-{uuid.uuid4().hex[:6]}"
    arn = sfn.start_execution(stateMachineArn=sm_arn, name=name, input=json.dumps(payload))["executionArn"]
    while True:
        d = sfn.describe_execution(executionArn=arn)
        if d["status"] != "RUNNING":
            break
        time.sleep(1)
    return {"file": file.name, "arn": arn, "status": d["status"], "error": d.get("error"),
            "cause": d.get("cause"), "endState": failed_state(arn)}


def order_record(file: str) -> dict | None:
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


def main() -> None:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    sm_arn, bucket = state_machine_arn(), orders_bucket()
    if "--parallel" in sys.argv:
        with ThreadPoolExecutor(len(args)) as pool:
            results = list(pool.map(lambda f: run(f, sm_arn, bucket), args))
    else:
        results = [run(f, sm_arn, bucket) for f in args]
    for path, r in zip(args, results):
        print(f"\n{r['file']}: {r['status']}  (last state: {r['endState']})")
        if r["error"]:
            print(f"  error: {r['error']}\n  cause: {(r['cause'] or '')[:300]}")
        print(f"  order: {order_record(path)}")
        print(f"  execution: {r['arn']}")


if __name__ == "__main__":
    main()
