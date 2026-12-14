"""Control the report schedule and run the reporting workflow (Faz 5).

    .venv/bin/python scripts/scheduler.py status        # schedule state + last reporting executions
    .venv/bin/python scripts/scheduler.py on            # enable (for the demo / T11)
    .venv/bin/python scripts/scheduler.py off           # disable again (do this after the demo!)
    .venv/bin/python scripts/scheduler.py run [--window 5]   # start the workflow now and print the report

on/off change the deployed schedule directly. The template default is DISABLED,
so the next `sam deploy` always switches it off again (safe by default).
"""
import argparse
import json
import time
from datetime import datetime, timezone

from aws_env import PREFIX, account_id, reports_bucket, session

SCHEDULE = f"{PREFIX}-report-schedule"
scheduler = session().client("scheduler")
sfn = session().client("stepfunctions")
s3 = session().client("s3")

# Fields update_schedule needs back; everything else in get_schedule is read-only metadata.
UPDATABLE = ("Name", "GroupName", "ScheduleExpression", "ScheduleExpressionTimezone", "StartDate",
             "EndDate", "Description", "FlexibleTimeWindow", "Target", "KmsKeyArn", "ActionAfterCompletion")


def state_machine_arn() -> str:
    return f"arn:aws:states:{session().region_name}:{account_id()}:stateMachine:{PREFIX}-reporting"


def set_state(state: str) -> None:
    current = scheduler.get_schedule(Name=SCHEDULE)
    params = {k: current[k] for k in UPDATABLE if k in current}
    scheduler.update_schedule(**params, State=state)
    print(f"{SCHEDULE}: {state}")


def status() -> None:
    s = scheduler.get_schedule(Name=SCHEDULE)
    print(f"{SCHEDULE}: {s['State']}  {s['ScheduleExpression']} ({s.get('ScheduleExpressionTimezone', 'UTC')})")
    print(f"  input: {s['Target']['Input']}")
    for e in sfn.list_executions(stateMachineArn=state_machine_arn(), maxResults=5)["executions"]:
        print(f"  {e['startDate']:%Y-%m-%d %H:%M:%S}  {e['status']:9}  {e['name']}")


def run(window: int) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    arn = sfn.start_execution(stateMachineArn=state_machine_arn(), name=f"manual-{int(time.time())}",
                              input=json.dumps({"scheduledTime": now, "windowMinutes": window}))["executionArn"]
    while (d := sfn.describe_execution(executionArn=arn))["status"] == "RUNNING":
        time.sleep(1)
    print(f"{d['status']}  {arn}")
    if d["status"] != "SUCCEEDED":
        print(f"  {d.get('error')}: {d.get('cause')}")
        return
    key = json.loads(d["output"])["s3Key"]
    body = s3.get_object(Bucket=reports_bucket(), Key=key)["Body"].read()
    print(f"s3://{reports_bucket()}/{key}\n{json.dumps(json.loads(body), indent=2)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["status", "on", "off", "run"])
    parser.add_argument("--window", type=int, default=5, help="minutes covered by a manual run (default 5)")
    args = parser.parse_args()
    if args.command == "status":
        status()
    elif args.command == "run":
        run(args.window)
    else:
        set_state("ENABLED" if args.command == "on" else "DISABLED")


if __name__ == "__main__":
    main()
