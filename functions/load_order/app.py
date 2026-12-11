"""load-order: read the uploaded order file from S3 and parse it.

Input : {"bucket": "...", "key": "incoming/ORD-1001.json"}
Output: the parsed order object (unchanged)
Raises: InvalidOrderFileError if the object is empty, too large or not a JSON object.
        The workflow catches it and rejects the order as INVALID_FORMAT (assumption A2).
"""
import json
from urllib.parse import unquote_plus

import boto3

from shared.errors import InvalidOrderFileError
from shared.log import get_logger

log = get_logger("LoadOrder")
s3 = boto3.client("s3")

# Step Functions state payloads are limited to 256 KB; an order is a few hundred bytes.
MAX_BYTES = 200_000


def _get_object(bucket: str, key: str):
    try:
        return s3.get_object(Bucket=bucket, Key=key)
    except s3.exceptions.NoSuchKey:
        decoded = unquote_plus(key)          # S3 event keys may arrive URL-encoded
        if decoded == key:
            raise
        return s3.get_object(Bucket=bucket, Key=decoded)


def handler(event, context):
    bucket, key = event["bucket"], event["key"]
    obj = _get_object(bucket, key)

    size = obj["ContentLength"]
    if size == 0:
        raise InvalidOrderFileError(f"s3://{bucket}/{key} is empty")
    if size > MAX_BYTES:
        raise InvalidOrderFileError(f"s3://{bucket}/{key} is {size} bytes (max {MAX_BYTES})")

    raw = obj["Body"].read()
    try:
        order = json.loads(raw.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidOrderFileError(f"s3://{bucket}/{key} is not valid JSON: {exc}") from exc
    if not isinstance(order, dict):
        raise InvalidOrderFileError(f"s3://{bucket}/{key} must contain a JSON object")

    log.info("Order file loaded", extra={"orderId": order.get("orderId"), "bucket": bucket, "key": key})
    return order
