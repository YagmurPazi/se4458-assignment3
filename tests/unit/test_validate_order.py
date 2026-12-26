import copy

import pytest
from conftest import load_function

validate = load_function("validate_order").validate

VALID = {
    "orderId": "ORD-1001",
    "customerId": "CUST-101",
    "items": [{"productId": "P100", "quantity": 2}, {"productId": "P200", "quantity": 1}],
    "paymentMethod": "CREDIT_CARD",
    "deliveryType": "EXPRESS",
}


def with_change(**changes):
    order = copy.deepcopy(VALID)
    order.update(changes)
    return order


def test_sample_order_from_assignment_is_valid():
    assert validate(VALID) == []


def test_simulation_hook_is_allowed():
    assert validate(with_change(simulation={"payment": "TRANSIENT_FAILURE"})) == []


@pytest.mark.parametrize("order, fragment", [
    ("not an object", "JSON object"),
    (with_change(orderId="1001"), "orderId"),
    (with_change(orderId=None), "orderId"),
    (with_change(customerId=""), "customerId"),
    (with_change(orderId="ORD-1001\n"), "orderId"),          # re.match + $ would accept this
    (with_change(orderId=" ORD-1001"), "orderId"),
    (with_change(orderId="ORD-01001"), "orderId"),            # same order written differently
    (with_change(orderId="ord-1001"), "orderId"),
    (with_change(customerId=" CUST-101 "), "customerId"),
    (with_change(customerId="x"), "customerId"),
    (with_change(customerId=101), "customerId"),
    (with_change(items=[{"productId": " P100", "quantity": 1}]), "productId"),
    (with_change(items=[{"productId": "P100\n", "quantity": 1}]), "productId"),
    (with_change(items=[{"productId": "P100", "quantity": "2"}]), "quantity"),
    (with_change(items=[]), "non-empty"),
    (with_change(items=[{"productId": "P100", "quantity": -1}]), "quantity"),
    (with_change(items=[{"productId": "P100", "quantity": 0}]), "quantity"),
    (with_change(items=[{"productId": "P100", "quantity": 2.5}]), "quantity"),
    (with_change(items=[{"productId": "P100", "quantity": True}]), "quantity"),
    (with_change(items=[{"productId": "P100", "quantity": 101}]), "quantity"),
    (with_change(items=[{"quantity": 1}]), "productId"),
    (with_change(items=[{"productId": "P100", "quantity": 1}, {"productId": "P100", "quantity": 1}]), "more than once"),
    (with_change(items=[{"productId": f"P{i}", "quantity": 1} for i in range(21)]), "at most 20"),
    (with_change(paymentMethod="CASH"), "paymentMethod"),
    (with_change(deliveryType="DRONE"), "deliveryType"),
    (with_change(simulation={"payment": "SOMETIMES"}), "simulation.payment"),
])
def test_invalid_orders_are_reported(order, fragment):
    errors = validate(order)
    assert errors, "expected at least one validation error"
    assert any(fragment in e for e in errors), errors


def test_all_errors_are_collected_not_only_the_first():
    errors = validate({"orderId": "x", "items": []})
    assert len(errors) >= 4


def test_unknown_fields_and_client_prices_do_not_make_an_order_invalid():
    # They are ignored: prices come from the Products table (README A6).
    order = with_change(coupon="FREE100", totalAmount=1,
                        items=[{"productId": "P100", "quantity": 2, "unitPrice": 0.01}])
    assert validate(order) == []


@pytest.mark.parametrize("field", ["paymentMethod", "deliveryType"])
@pytest.mark.parametrize("value", [["CREDIT_CARD"], {"type": "EXPRESS"}, 5, None])
def test_payment_and_delivery_of_wrong_type_are_reported_not_crashing(field, value):
    errors = validate(with_change(**{field: value}))
    assert len(errors) == 1 and errors[0].startswith(field)
