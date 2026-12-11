"""Return the database to its seed state before a test run or the demo recording.

Deletes every item in all four tables (Orders, Payments, Customers, Products),
then loads the seed data again. Tables themselves are not touched.

    .venv/bin/python scripts/reset_db.py          # asks for confirmation
    .venv/bin/python scripts/reset_db.py --yes    # no prompt (used by run_scenarios.py)
"""
import sys

from aws_env import TABLES, session
from seed_db import seed


def clear_table(table_name: str) -> int:
    table = session().resource("dynamodb").Table(table_name)
    key_names = [k["AttributeName"] for k in table.key_schema]
    deleted = 0
    scan_kwargs = {"ProjectionExpression": ", ".join(f"#k{i}" for i in range(len(key_names))),
                   "ExpressionAttributeNames": {f"#k{i}": k for i, k in enumerate(key_names)}}
    with table.batch_writer() as batch:
        while True:
            page = table.scan(**scan_kwargs)
            for item in page["Items"]:
                batch.delete_item(Key={k: item[k] for k in key_names})
                deleted += 1
            if "LastEvaluatedKey" not in page:
                break
            scan_kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    return deleted


def main() -> None:
    if "--yes" not in sys.argv:
        answer = input(f"This deletes ALL items in {', '.join(TABLES.values())}. Continue? [y/N] ")
        if answer.strip().lower() != "y":
            print("Aborted.")
            return
    print("Clearing tables:")
    for name in TABLES.values():
        print(f"  {name}: {clear_table(name)} items deleted")
    seed()


if __name__ == "__main__":
    main()
