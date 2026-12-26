"""refund-payment: a paid order is refunded only when it was not confirmed."""
from types import SimpleNamespace

import pytest
from conftest import load_function

refund = load_function("refund_payment")


@pytest.mark.parametrize("codes, payment, expected", [
    (None, "SUCCEEDED", ("REFUNDED", False, False)),
    (["ConditionalCheckFailed", "None"], "REFUNDED", ("REFUNDED", True, False)),       # replay
    (["ConditionalCheckFailed", "None"], "DECLINED", ("NOT_REQUIRED", True, False)),   # never charged
    (["None", "ConditionalCheckFailed"], "SUCCEEDED", ("NOT_REQUIRED", True, True)),   # order confirmed
])
def test_refund_outcomes(monkeypatch, codes, payment, expected):
    sent = []
    monkeypatch.setattr(refund.db, "orders", lambda: SimpleNamespace(name="Orders"))
    monkeypatch.setattr(refund.db, "payments", lambda: SimpleNamespace(
        name="Payments", get_item=lambda **_: {"Item": {"status": payment}}))
    monkeypatch.setattr(refund.db, "transact_write", lambda items: sent.append(items) or codes)
    r = refund.handler({"orderId": "ORD-1"}, None)
    assert (r["refundStatus"], r["noop"], r["orderConfirmed"]) == expected
    assert sent[0][1]["ConditionCheck"]["TableName"] == "Orders"     # both checks in one transaction
