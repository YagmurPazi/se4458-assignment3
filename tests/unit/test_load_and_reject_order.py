"""load-order: unreadable files; reject-order: who may overwrite an order record."""
import io

import pytest
from botocore.exceptions import ClientError
from conftest import load_function

from shared.errors import InvalidOrderFileError

load_order = load_function("load_order")
reject_order = load_function("reject_order")


def load(monkeypatch, body: bytes):
    monkeypatch.setattr(load_order, "_get_object",
                        lambda bucket, key: {"ContentLength": len(body), "Body": io.BytesIO(body)})
    return load_order.handler({"bucket": "b", "key": "incoming/x.json"}, None)


def test_readable_file_is_returned_unchanged(monkeypatch):
    assert load(monkeypatch, '\ufeff{"orderId": "ORD-1", "note": "sipariş 🎁"}'.encode()) == {
        "orderId": "ORD-1", "note": "sipariş 🎁"}


@pytest.mark.parametrize("body", [
    b"", b"[1, 2]", b'{"orderId": ', b"\xff\xfe",
    b'{"customerId": "\\ud800"}',               # lone surrogate: not valid Unicode text
    b'{"note": NaN}', b'{"note": 1e999}',       # not valid JSON numbers
    b'{"note": ' + b"9" * 5000 + b"}",          # over Python's integer length limit
    b'{"note": ' + b"[" * 2000 + b"]" * 2000 + b"}",  # deeper than Step Functions can read
])
def test_unreadable_file_is_an_invalid_order_file(monkeypatch, body):
    with pytest.raises(InvalidOrderFileError):
        load(monkeypatch, body)


class FakeOrders:
    """Orders table with one record; applies the ownership rule of the conditional write."""

    def __init__(self, record):
        self.record, self.condition = record, None

    def update_item(self, **kwargs):
        self.condition = kwargs["ConditionExpression"]
        values = kwargs["ExpressionAttributeValues"]
        if self.record and not (self.record["status"] == values[":processing"]
                                and self.record["executionArn"] == values[":exec"]):
            raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "UpdateItem")


@pytest.mark.parametrize("record, persisted", [
    (None, True),
    ({"status": "PROCESSING", "executionArn": "mine"}, True),
    ({"status": "PROCESSING", "executionArn": "other"}, False),
    ({"status": "CONFIRMED", "executionArn": "other"}, False),
])
def test_only_the_owning_execution_can_reject_an_order(monkeypatch, record, persisted):
    table = FakeOrders(record)
    monkeypatch.setattr(reject_order.db, "orders", lambda: table)
    monkeypatch.setattr(reject_order.db, "get_order", lambda order_id: record)
    result = reject_order.handler({"order": {"orderId": "ORD-1"}, "source": {}, "executionArn": "mine",
                                   "rejection": {"reason": "INVALID_ORDER"}}, None)
    assert result["persisted"] is persisted
    assert table.condition == ("attribute_not_exists(orderId) OR "
                               "(#status = :processing AND executionArn = :exec)")
