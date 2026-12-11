from decimal import Decimal

from conftest import load_function

compute = load_function("calculate_total").compute


def item(pid, price, qty):
    return {"productId": pid, "name": pid, "unitPrice": price, "requestedQuantity": qty}


def test_t1_sample_order_express_no_discount():
    # 2 x 150 + 1 x 80 = 380 (<= 500, no discount) + 15 express = 395
    p = compute([item("P100", 150, 2), item("P200", 80, 1)], "EXPRESS")
    assert p["subtotal"] == Decimal("380.00")
    assert p["discount"] == Decimal("0.00")
    assert p["deliveryCharge"] == Decimal("15.00")
    assert p["totalAmount"] == Decimal("395.00")


def test_t5_discount_then_express_charge():
    # 300 + 80 + 1200 = 1580 -> -158 -> 1422 + 15 = 1437
    p = compute([item("P100", 150, 2), item("P200", 80, 1), item("P400", 1200, 1)], "EXPRESS")
    assert p["subtotal"] == Decimal("1580.00")
    assert p["discount"] == Decimal("158.00")
    assert p["totalAmount"] == Decimal("1437.00")


def test_exactly_500_gets_no_discount():
    p = compute([item("P", 250, 2)], "STANDARD")
    assert p["discount"] == Decimal("0.00")
    assert p["totalAmount"] == Decimal("500.00")


def test_just_above_500_gets_discount_with_half_up_rounding():
    # 500.05 * 0.10 = 50.005 -> 50.01 (HALF_UP)
    p = compute([item("P", "500.05", 1)], "STANDARD")
    assert p["discount"] == Decimal("50.01")
    assert p["totalAmount"] == Decimal("450.04")


def test_express_charge_is_not_discounted():
    p = compute([item("P", 600, 1)], "EXPRESS")
    assert p["totalAmount"] == Decimal("555.00")   # 600 - 60 + 15


def test_float_prices_do_not_lose_cents():
    p = compute([item("P", 0.1, 3)], "STANDARD")
    assert p["subtotal"] == Decimal("0.30")


def test_line_items_keep_price_snapshot():
    p = compute([item("P100", 150, 2)], "STANDARD")
    assert p["items"] == [{"productId": "P100", "name": "P100", "quantity": 2,
                           "unitPrice": Decimal("150.00"), "lineTotal": Decimal("300.00")}]
