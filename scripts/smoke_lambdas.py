"""Faz 2 smoke test: invoke every deployed Lambda directly, in workflow order,
against the real DynamoDB tables, and check the results.

No state machine is involved yet; this proves each function works on its own
(including idempotent replays, the last-unit race and compensation steps).
The database is reset to the seed state before and after the run.

    .venv/bin/python scripts/smoke_lambdas.py
"""
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from aws_env import PREFIX, TABLES, orders_bucket, session
from reset_db import clear_table
from seed_db import seed

ROOT = Path(__file__).resolve().parent.parent
lam = session().client("lambda")
ddb = session().resource("dynamodb")
s3 = session().client("s3")
failures: list[str] = []


def invoke(fn: str, payload) -> tuple[dict | None, str | None]:
    """Returns (result, errorType)."""
    r = lam.invoke(FunctionName=f"{PREFIX}-{fn}", Payload=json.dumps(payload).encode())
    body = json.loads(r["Payload"].read() or b"null")
    if "FunctionError" in r:
        print(f"         ({fn} raised {body.get('errorType')}: {str(body.get('errorMessage'))[:140]})")
        return None, body.get("errorType")
    return body, None


def check(cond: bool, label: str) -> None:
    print(f"  {'PASS' if cond else 'FAIL'}  {label}")
    if not cond:
        failures.append(label)


def product(pid: str) -> dict:
    i = ddb.Table(TABLES["products"]).get_item(Key={"productId": pid}, ConsistentRead=True)["Item"]
    return {k: int(i[k]) for k in ("onHandQuantity", "availableQuantity", "reservedQuantity")}


def order_item(oid: str) -> dict:
    return ddb.Table(TABLES["orders"]).get_item(Key={"orderId": oid}, ConsistentRead=True).get("Item") or {}


def mk_order(oid, items, customer="CUST-101", **extra):
    return {"orderId": oid, "customerId": customer, "paymentMethod": "CREDIT_CARD",
            "deliveryType": "STANDARD", "items": [{"productId": p, "quantity": q} for p, q in items], **extra}


def reset():
    for name in TABLES.values():
        clear_table(name)
    seed()


def main() -> int:
    bucket = orders_bucket()
    print("== Reset database"); reset()

    print("\n== T1 happy path: load -> validate -> register -> checks -> price -> reserve -> pay -> commit -> notify")
    s3.upload_file(str(ROOT / "tests/orders/T1_valid.json"), bucket, "smoke/T1.json")
    source = {"bucket": bucket, "key": "smoke/T1.json"}
    order, err = invoke("load-order", source)
    check(err is None and order["orderId"] == "ORD-1001", "load-order reads and parses the S3 file")
    v, _ = invoke("validate-order", order)
    check(v == {"valid": True, "errors": []}, "validate-order accepts the sample order")
    reg, _ = invoke("register-order", {"order": order, "source": source, "executionArn": "smoke-test"})
    check(reg["isDuplicate"] is False and order_item("ORD-1001").get("status") == "PROCESSING",
          "register-order creates a PROCESSING record")
    cust, _ = invoke("check-customer", {"customerId": "CUST-101"})
    check(cust["eligible"] is True and cust["email"], "check-customer: CUST-101 eligible")
    items = [invoke("check-product", i)[0] for i in order["items"]]
    check(all(i["available"] for i in items) and items[0]["unitPrice"] == 150, "check-product: price + stock from DB")
    pricing, _ = invoke("calculate-total", {"orderId": "ORD-1001", "items": items, "deliveryType": "EXPRESS"})
    check(pricing["totalAmount"] == 395, f"calculate-total = 395 (got {pricing['totalAmount']})")
    res, _ = invoke("reserve-inventory", {"orderId": "ORD-1001", "items": pricing["items"]})
    check(res["reservationStatus"] == "RESERVED", "reserve-inventory reserves")
    check(product("P100") == {"onHandQuantity": 100, "availableQuantity": 98, "reservedQuantity": 2},
          "after reserve: P100 available 98, reserved 2, onHand unchanged")
    res2, _ = invoke("reserve-inventory", {"orderId": "ORD-1001", "items": pricing["items"]})
    check(res2["idempotentReplay"] is True and product("P100")["availableQuantity"] == 98,
          "reserve replay does not reserve twice")
    pay, _ = invoke("process-payment", {"orderId": "ORD-1001", "amount": 395, "paymentMethod": "CREDIT_CARD",
                                        "simulation": None, "retryCount": 0})
    check(pay["status"] == "SUCCEEDED", "process-payment succeeds")
    pay2, _ = invoke("process-payment", {"orderId": "ORD-1001", "amount": 395, "paymentMethod": "CREDIT_CARD",
                                         "simulation": None, "retryCount": 0})
    check(pay2["idempotentReplay"] is True and pay2["paymentId"] == pay["paymentId"],
          "payment replay returns the same paymentId (no double charge)")
    com, _ = invoke("commit-order", {"orderId": "ORD-1001", "pricing": pricing, "payment": pay})
    check(com["status"] == "CONFIRMED", "commit-order confirms")
    check(product("P100") == {"onHandQuantity": 98, "availableQuantity": 98, "reservedQuantity": 0},
          "after commit: P100 onHand 98, reserved 0 (T9)")
    com2, _ = invoke("commit-order", {"orderId": "ORD-1001", "pricing": pricing, "payment": pay})
    check(com2["idempotentReplay"] is True and product("P100")["onHandQuantity"] == 98,
          "commit replay does not deduct twice")
    o = order_item("ORD-1001")
    check(o.get("status") == "CONFIRMED" and int(o["totalAmount"]) == 395 and int(o["items"][0]["unitPrice"]) == 150,
          "order stored with totals and price snapshot")
    n, _ = invoke("send-notification", {"orderId": "ORD-1001", "outcome": "CONFIRMED", "customer": cust,
                                        "totalAmount": 395})
    check(n["notificationStatus"] == "SENT" and order_item("ORD-1001").get("notificationStatus") == "SENT",
          "send-notification records SENT on the order")

    print("\n== T8 duplicate")
    dup, _ = invoke("register-order", {"order": order, "source": {"bucket": bucket, "key": "smoke/T1-copy.json"},
                                       "executionArn": "smoke-test-2"})
    check(dup["isDuplicate"] is True and dup["existingStatus"] == "CONFIRMED", "register-order detects duplicate")

    print("\n== T3 / T4 checks")
    blocked, _ = invoke("check-customer", {"customerId": "CUST-102"})
    check(blocked["eligible"] is False and blocked["reason"] == "CUSTOMER_BLOCKED", "CUST-102 is blocked")
    unknown, _ = invoke("check-customer", {"customerId": "CUST-999"})
    check(unknown["reason"] == "CUSTOMER_NOT_FOUND", "unknown customer")
    short, _ = invoke("check-product", {"productId": "P300", "quantity": 5})
    check(short["available"] is False and short["reason"] == "INSUFFICIENT_STOCK", "P300 x5 insufficient")
    missing, _ = invoke("check-product", {"productId": "P999", "quantity": 1})
    check(missing["reason"] == "PRODUCT_NOT_FOUND", "unknown product")

    print("\n== T12 race for the last unit of P300 (two reservations at the same time)")
    for oid in ("ORD-9201", "ORD-9202"):
        invoke("register-order", {"order": mk_order(oid, [("P300", 1)]), "source": {}, "executionArn": "smoke"})
    line = [{"productId": "P300", "quantity": 1}]
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda oid: invoke("reserve-inventory", {"orderId": oid, "items": line}),
                                ["ORD-9201", "ORD-9202"]))
    outcomes = sorted("RESERVED" if r else e for r, e in results)
    check(outcomes == ["OutOfStockError", "RESERVED"], f"exactly one wins: {outcomes}")
    check(product("P300") == {"onHandQuantity": 1, "availableQuantity": 0, "reservedQuantity": 1},
          "P300 never goes negative")
    winner = "ORD-9201" if results[0][0] else "ORD-9202"
    rel, _ = invoke("release-inventory", {"orderId": winner, "items": line})
    check(rel["reservationStatus"] == "RELEASED" and product("P300")["availableQuantity"] == 1,
          "release-inventory gives the unit back")
    rel2, _ = invoke("release-inventory", {"orderId": winner, "items": line})
    check(rel2["noop"] is True and product("P300")["availableQuantity"] == 1, "release replay is a no-op")

    print("\n== T6 temporary payment failure, then refund + release (compensation)")
    invoke("register-order", {"order": mk_order("ORD-9301", [("P100", 1)]), "source": {}, "executionArn": "smoke"})
    invoke("reserve-inventory", {"orderId": "ORD-9301", "items": [{"productId": "P100", "quantity": 1}]})
    sim = {"payment": "TRANSIENT_FAILURE"}
    attempts = [invoke("process-payment", {"orderId": "ORD-9301", "amount": 150, "paymentMethod": "CREDIT_CARD",
                                           "simulation": sim, "retryCount": n}) for n in range(3)]
    check([e for _, e in attempts[:2]] == ["TransientPaymentError"] * 2, "attempts 1-2 fail temporarily")
    check(attempts[2][0] and attempts[2][0]["status"] == "SUCCEEDED" and attempts[2][0]["attempts"] == 3,
          "attempt 3 succeeds, attempts = 3")
    ref, _ = invoke("refund-payment", {"orderId": "ORD-9301"})
    check(ref["refundStatus"] == "REFUNDED", "refund-payment refunds")
    ref2, _ = invoke("refund-payment", {"orderId": "ORD-9301"})
    check(ref2["noop"] is True, "refund replay is a no-op")
    invoke("release-inventory", {"orderId": "ORD-9301", "items": [{"productId": "P100", "quantity": 1}]})
    check(product("P100")["availableQuantity"] == 98, "P100 availability restored after release")

    print("\n== T7 permanent payment failure -> release -> reject")
    invoke("register-order", {"order": mk_order("ORD-9401", [("P200", 1)]), "source": {}, "executionArn": "smoke"})
    invoke("reserve-inventory", {"orderId": "ORD-9401", "items": [{"productId": "P200", "quantity": 1}]})
    _, e = invoke("process-payment", {"orderId": "ORD-9401", "amount": 80, "paymentMethod": "CREDIT_CARD",
                                      "simulation": {"payment": "PERMANENT_FAILURE"}, "retryCount": 0})
    check(e == "PaymentDeclinedError", "permanent failure raises PaymentDeclinedError")
    invoke("release-inventory", {"orderId": "ORD-9401", "items": [{"productId": "P200", "quantity": 1}]})
    rj, _ = invoke("reject-order", {"order": mk_order("ORD-9401", [("P200", 1)]), "source": {},
                                    "executionArn": "smoke",
                                    "rejection": {"reason": "PAYMENT_DECLINED", "failedStep": "ProcessPayment"}})
    o = order_item("ORD-9401")
    check(rj["persisted"] and o.get("status") == "REJECTED" and o.get("failedStep") == "ProcessPayment",
          "reject-order stores REJECTED + failedStep")
    check(product("P200")["onHandQuantity"] == 49 and product("P200")["availableQuantity"] == 49,
          "P200: only ORD-1001's unit is gone, declined order left stock unchanged")

    print("\n== T2 invalid input")
    s3.put_object(Bucket=bucket, Key="smoke/broken.json", Body=b"{ this is not json")
    _, e = invoke("load-order", {"bucket": bucket, "key": "smoke/broken.json"})
    check(e == "InvalidOrderFileError", "load-order rejects a non-JSON file")
    rj, _ = invoke("reject-order", {"order": None, "source": {"bucket": bucket, "key": "smoke/broken.json"},
                                    "rejection": {"reason": "INVALID_FORMAT", "failedStep": "LoadOrder"}})
    check(rj["orderId"] == "INVALID-broken" and order_item("INVALID-broken").get("status") == "REJECTED",
          "unreadable file stored as INVALID-<file name>")
    bad, _ = invoke("validate-order", mk_order("ORD-1002", [("P100", -1)]))
    check(bad["valid"] is False, "validate-order rejects quantity -1")
    keep, _ = invoke("reject-order", {"order": {"orderId": "ORD-1001"}, "source": {},
                                      "rejection": {"reason": "INVALID_ORDER", "failedStep": "ValidateOrder"}})
    check(keep["persisted"] is False and order_item("ORD-1001").get("status") == "CONFIRMED",
          "a bad re-submission cannot overwrite a CONFIRMED order")

    print("\n== T13 notification failure")
    _, e = invoke("send-notification", {"orderId": "ORD-1001", "outcome": "CONFIRMED",
                                        "simulation": {"notification": "FAILURE"}})
    check(e == "NotificationError", "simulated notification failure raises NotificationError")

    print("\n== T11 report")
    time.sleep(2)   # GSI is eventually consistent
    t = (datetime.now(timezone.utc) + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rep, _ = invoke("generate-report", {"scheduledTime": t, "windowMinutes": 60})
    r = rep["report"]
    check((r["totalProcessedOrders"], r["successfulOrders"], r["rejectedOrders"], r["totalRevenue"]) == (3, 1, 2, 395),
          f"report counts finalised orders only: {r['totalProcessedOrders']}/{r['successfulOrders']}/"
          f"{r['rejectedOrders']}/{r['totalRevenue']}")
    check(rep["s3Key"].startswith("reports/"), f"report key {rep['s3Key']}")

    print("\n== Cleanup")
    for key in ("smoke/T1.json", "smoke/broken.json"):
        s3.delete_object(Bucket=bucket, Key=key)
    reset()

    print(f"\n{'ALL PASSED' if not failures else f'{len(failures)} FAILED: ' + '; '.join(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
