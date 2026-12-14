"""Remove every AWS resource of this project (Faz 9). Run only AFTER the demo video is recorded.

    .venv/bin/python scripts/cleanup.py --dry-run     # list what would be deleted, change nothing
    .venv/bin/python scripts/cleanup.py               # delete (asks you to type the stack name)
    .venv/bin/python scripts/cleanup.py --keep-sam-bucket   # keep SAM's deployment bucket / stack

Order:
  1. disable the report schedule (no new executions while deleting)
  2. empty the orders and reports buckets (CloudFormation cannot delete non-empty buckets)
  3. delete the stack se4458-order-processing and wait (tables, functions, workflows, rule,
     scheduler, queue, dashboard, log groups ... everything in template.yaml)
  4. empty SAM's versioned deployment bucket and delete the aws-sam-cli-managed-default stack
  5. delete leftovers that live outside the stack, then list anything that still exists

The AWS Budget is kept (it costs nothing and keeps watching the account).
"""
import argparse

from botocore.exceptions import ClientError

from aws_env import PREFIX, orders_bucket, reports_bucket, session

STACK = f"{PREFIX}-order-processing"
SAM_STACK = "aws-sam-cli-managed-default"
LOG_PREFIXES = (f"/aws/lambda/{PREFIX}-", f"/aws/vendedlogs/states/{PREFIX}-")

s = session()
cfn, s3, logs = s.client("cloudformation"), s.client("s3"), s.client("logs")
lam, sched = s.client("lambda"), s.client("scheduler")


def stack_exists(name: str) -> bool:
    try:
        return cfn.describe_stacks(StackName=name)["Stacks"][0]["StackStatus"] != "DELETE_COMPLETE"
    except ClientError:
        return False


def sam_bucket() -> str | None:
    if not stack_exists(SAM_STACK):
        return None
    res = cfn.describe_stack_resource(StackName=SAM_STACK, LogicalResourceId="SamCliSourceBucket")
    return res["StackResourceDetail"]["PhysicalResourceId"]


def empty_bucket(bucket: str, dry_run: bool) -> None:
    """Delete every object and every object version (the SAM bucket is versioned)."""
    try:
        pages = s3.get_paginator("list_object_versions").paginate(Bucket=bucket)
        keys = [{"Key": v["Key"], "VersionId": v["VersionId"]}
                for page in pages for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
    except ClientError as err:
        if err.response["Error"]["Code"] == "NoSuchBucket":
            print(f"  s3://{bucket}: does not exist")
            return
        raise
    print(f"  s3://{bucket}: {len(keys)} objects/versions {'would be' if dry_run else ''} deleted")
    if not dry_run:
        for i in range(0, len(keys), 1000):
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[i:i + 1000], "Quiet": True})


def delete_stack(name: str, dry_run: bool) -> None:
    if not stack_exists(name):
        print(f"  stack {name}: does not exist")
        return
    count = len(cfn.list_stack_resources(StackName=name)["StackResourceSummaries"])
    if dry_run:
        print(f"  stack {name}: would be deleted ({count}+ resources)")
        return
    print(f"  stack {name}: deleting ({count}+ resources), this takes a few minutes ...")
    cfn.delete_stack(StackName=name)
    cfn.get_waiter("stack_delete_complete").wait(StackName=name, WaiterConfig={"Delay": 10, "MaxAttempts": 90})
    print(f"  stack {name}: deleted")


def leftovers(dry_run: bool) -> list[str]:
    """Resources that can survive the stack: auto-created log groups and old layer versions."""
    found = []
    for prefix in LOG_PREFIXES:
        for page in logs.get_paginator("describe_log_groups").paginate(logGroupNamePrefix=prefix):
            for g in page["logGroups"]:
                found.append(f"log group {g['logGroupName']}")
                if not dry_run:
                    logs.delete_log_group(logGroupName=g["logGroupName"])
    for v in lam.list_layer_versions(LayerName=f"{PREFIX}-shared").get("LayerVersions", []):
        found.append(f"layer {PREFIX}-shared:{v['Version']}")
        if not dry_run:
            lam.delete_layer_version(LayerName=f"{PREFIX}-shared", VersionNumber=v["Version"])
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="only list what would be deleted")
    parser.add_argument("--keep-sam-bucket", action="store_true", help="keep SAM's deployment bucket and stack")
    args = parser.parse_args()
    dry = args.dry_run

    if not dry:
        answer = input(f"This permanently deletes the stack {STACK}, all its data, both buckets and their "
                       f"files. Type the stack name to continue: ")
        if answer.strip() != STACK:
            print("Aborted, nothing deleted.")
            return

    print("1. Report schedule")
    try:
        state = sched.get_schedule(Name=f"{PREFIX}-report-schedule")["State"]
        print(f"  {PREFIX}-report-schedule: {state}" + (" -> DISABLED" if state == "ENABLED" and not dry else ""))
        if state == "ENABLED" and not dry:
            import scheduler
            scheduler.set_state("DISABLED")
    except ClientError:
        print("  schedule does not exist")

    print("2. Project buckets")
    for bucket in (orders_bucket(), reports_bucket()):
        empty_bucket(bucket, dry)

    print("3. Project stack")
    delete_stack(STACK, dry)

    print("4. SAM deployment bucket")
    if args.keep_sam_bucket:
        print("  kept (--keep-sam-bucket)")
    elif bucket := sam_bucket():
        empty_bucket(bucket, dry)
        delete_stack(SAM_STACK, dry)
    else:
        print(f"  stack {SAM_STACK}: does not exist")

    print("5. Outside the stack")
    found = leftovers(dry)
    if dry:
        print("  (log groups and layer versions are normally deleted with the stack; listed here because the stack still exists)")
    for item in found:
        print(f"  {item}: {'would be deleted' if dry else 'deleted'}")
    if not found:
        print("  nothing left")

    print("\nDry run finished, nothing was changed." if dry else
          "\nDone. Check Billing -> Bills in the console over the next days for any remaining charge.")


if __name__ == "__main__":
    main()
