"""DynamoDB access helpers. Table names come from environment variables set by template.yaml."""
import os
from functools import lru_cache

import boto3
from botocore.exceptions import ClientError

from shared.errors import TransactionConflictError

# Statuses -----------------------------------------------------------------
PROCESSING = "PROCESSING"
CONFIRMED = "CONFIRMED"
REJECTED = "REJECTED"

RESERVED = "RESERVED"
COMMITTED = "COMMITTED"
RELEASED = "RELEASED"

# Cancellation codes that mean "try again later", not "business rule violated".
RETRYABLE_CANCEL_CODES = {"TransactionConflict", "ThrottlingError", "ProvisionedThroughputExceeded"}


@lru_cache(maxsize=1)
def _resource():
    return boto3.resource("dynamodb")


def table(env_var: str):
    return _resource().Table(os.environ[env_var])


def customers():
    return table("CUSTOMERS_TABLE")


def products():
    return table("PRODUCTS_TABLE")


def orders():
    return table("ORDERS_TABLE")


def payments():
    return table("PAYMENTS_TABLE")


def client():
    """Low-level client that still accepts/returns native Python types.

    The resource's client has boto3's DynamoDB type (de)serialisation attached,
    so transact_write_items can take plain dicts with Decimal / int / str values.
    """
    return _resource().meta.client


def is_conditional_failure(err: ClientError) -> bool:
    return err.response["Error"]["Code"] == "ConditionalCheckFailedException"


def transact_write(items: list[dict]) -> list[str] | None:
    """Run TransactWriteItems.

    Returns None on success. If the transaction is cancelled because a condition
    failed, returns the per-item cancellation codes (same order as `items`) so the
    caller can decide what the failure means. Retryable cancellations raise
    TransactionConflictError (Step Functions retries it).
    """
    try:
        client().transact_write_items(TransactItems=items)
        return None
    except ClientError as err:
        code = err.response["Error"]["Code"]
        if code == "TransactionCanceledException":
            codes = [r.get("Code", "None") for r in err.response.get("CancellationReasons", [])]
            if any(c in RETRYABLE_CANCEL_CODES for c in codes):
                raise TransactionConflictError(f"Transaction cancelled, retryable: {codes}") from err
            return codes
        if code in ("TransactionConflictException", "ThrottlingException",
                    "ProvisionedThroughputExceededException", "TransactionInProgressException"):
            raise TransactionConflictError(f"{code}: {err}") from err
        raise


def get_order(order_id: str) -> dict | None:
    return orders().get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item")
