from datetime import datetime, timezone
from decimal import Decimal

from conftest import load_function

payment = load_function("process_payment")
report = load_function("generate_report")
reject = load_function("reject_order")
notify = load_function("send_notification")


# --- payment simulation (T6, T7) ---------------------------------------------
def test_no_simulation_succeeds_first_time():
    assert payment.decide_outcome(None, 0) == "SUCCEEDED"


def test_transient_failure_recovers_on_third_attempt():
    assert [payment.decide_outcome("TRANSIENT_FAILURE", n) for n in range(3)] == \
        ["TRANSIENT", "TRANSIENT", "SUCCEEDED"]


def test_permanent_failure_never_succeeds():
    assert all(payment.decide_outcome("PERMANENT_FAILURE", n) == "DECLINED" for n in range(5))


# --- reporting window and summary (T11) ---------------------------------------
def test_window_is_half_open_and_ends_at_scheduled_time():
    start, end = report.window("2026-12-12T10:05:00Z", 5)
    assert start == datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)
    assert end == datetime(2026, 12, 12, 10, 5, tzinfo=timezone.utc)


def test_window_crossing_midnight_queries_two_days():
    start, end = report.window("2026-12-13T00:02:00Z", 5)
    assert report.days_between(start, end) == ["2026-12-12", "2026-12-13"]


def test_summary_counts_and_revenue():
    orders = [
        {"status": "CONFIRMED", "totalAmount": Decimal("395.00")},
        {"status": "CONFIRMED", "totalAmount": Decimal("1437.00")},
        {"status": "REJECTED", "rejectionReason": "CUSTOMER_BLOCKED", "totalAmount": Decimal("0")},
        {"status": "REJECTED", "rejectionReason": "PAYMENT_DECLINED", "totalAmount": Decimal("395.00")},
    ]
    s = report.summarise(orders)
    assert s["totalProcessedOrders"] == 4
    assert s["successfulOrders"] == 2
    assert s["rejectedOrders"] == 2
    assert s["totalRevenue"] == Decimal("1832.00")     # rejected amounts are not revenue
    assert s["rejectionsByReason"] == {"CUSTOMER_BLOCKED": 1, "PAYMENT_DECLINED": 1}


def test_empty_period_gives_zero_summary():
    s = report.summarise([])
    assert (s["totalProcessedOrders"], s["totalRevenue"]) == (0, Decimal("0.00"))


# --- rejected order identity (A2) ---------------------------------------------
def test_reject_uses_order_id_when_present():
    assert reject.resolve_order_id({"orderId": "ORD-1002"}, {"key": "incoming/x.json"}) == "ORD-1002"


def test_reject_generates_id_for_unreadable_file():
    assert reject.resolve_order_id(None, {"key": "incoming/broken order.json"}) == "INVALID-broken_order"


def test_reject_ignores_non_string_order_id():
    assert reject.resolve_order_id({"orderId": 42}, {"key": "incoming/t2.json"}) == "INVALID-t2"


# --- notification text --------------------------------------------------------
def test_confirmation_message_has_total():
    msg = notify.build_message("ORD-1001", "CONFIRMED", "Ayşe Demir", 395, None)
    assert "ORD-1001" in msg and "$395.00" in msg and "Ayşe Demir" in msg


def test_report_reads_every_page_and_excludes_the_window_end(monkeypatch):
    pages = [
        {"Items": [{"status": "CONFIRMED", "totalAmount": Decimal("10"), "processedAt": "2026-12-12T10:01:00.000Z"}],
         "LastEvaluatedKey": {"orderId": "x"}},
        {"Items": [{"status": "REJECTED", "processedAt": "2026-12-12T10:02:00.000Z"},
                   {"status": "CONFIRMED", "totalAmount": Decimal("99"), "processedAt": "2026-12-12T10:05:00.000Z"}]},
    ]
    table = type("Orders", (), {"query": lambda self, **kwargs: pages[1 if "ExclusiveStartKey" in kwargs else 0]})()
    monkeypatch.setattr(report.db, "orders", lambda: table)
    s = report.summarise(report.fetch_orders(*report.window("2026-12-12T10:05:00Z", 5)))
    assert (s["successfulOrders"], s["rejectedOrders"], s["totalRevenue"]) == (1, 1, Decimal("10.00"))
