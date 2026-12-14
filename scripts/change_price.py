"""Change a product's unit price in DynamoDB (used by T10: price change after an order).

    .venv/bin/python scripts/change_price.py P100 200

reset_db.py restores the seed prices.
"""
import sys
from datetime import datetime, timezone
from decimal import Decimal

from aws_env import TABLES, session


def set_price(product_id: str, price: str) -> Decimal:
    """Set the new price and return the old one."""
    table = session().resource("dynamodb").Table(TABLES["products"])
    old = table.update_item(
        Key={"productId": product_id},
        UpdateExpression="SET unitPrice = :p, updatedAt = :now",
        ConditionExpression="attribute_exists(productId)",
        ExpressionAttributeValues={":p": Decimal(price),
                                   ":now": datetime.now(timezone.utc).isoformat(timespec="seconds")},
        ReturnValues="UPDATED_OLD",
    )["Attributes"]["unitPrice"]
    return old


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: change_price.py <productId> <newPrice>")
    previous = set_price(sys.argv[1], sys.argv[2])
    print(f"{sys.argv[1]}: {previous} -> {sys.argv[2]}")
