"""Load customers and products from db/seed/*.json into DynamoDB.

Existing items with the same key are overwritten, so the script is safe to re-run.

    .venv/bin/python scripts/seed_db.py
"""
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from aws_env import TABLES, session

SEED_DIR = Path(__file__).resolve().parent.parent / "db" / "seed"


def load_seed(name: str) -> list[dict]:
    # parse_float=Decimal: DynamoDB rejects Python floats, and money must stay exact.
    with open(SEED_DIR / f"{name}.json", encoding="utf-8") as f:
        return json.load(f, parse_float=Decimal)


def put_all(table_name: str, items: list[dict]) -> None:
    table = session().resource("dynamodb").Table(table_name)
    with table.batch_writer() as batch:
        for item in items:
            batch.put_item(Item=item)
    print(f"  {table_name}: {len(items)} items written")


def seed() -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    customers = load_seed("customers")
    products = load_seed("products")
    for p in products:
        assert p["onHandQuantity"] == p["availableQuantity"] + p["reservedQuantity"], p["productId"]
        p["updatedAt"] = now
    print("Seeding DynamoDB:")
    put_all(TABLES["customers"], customers)
    put_all(TABLES["products"], products)


if __name__ == "__main__":
    seed()
