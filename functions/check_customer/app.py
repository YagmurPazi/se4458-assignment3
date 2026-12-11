"""check-customer: customer eligibility from the Customers table (runs in the Parallel state).

Input : {"customerId": "CUST-101"}
Output: {"customerId", "name", "email", "status", "eligible": bool, "reason": str | null}
        reason: CUSTOMER_NOT_FOUND | CUSTOMER_BLOCKED | CUSTOMER_NOT_ELIGIBLE
"""
from shared import db
from shared.log import get_logger

log = get_logger("CheckCustomer")


def handler(event, context):
    customer_id = event["customerId"]
    item = db.customers().get_item(Key={"customerId": customer_id}, ConsistentRead=True).get("Item")

    if item is None:
        result = {"customerId": customer_id, "name": None, "email": None, "status": None,
                  "eligible": False, "reason": "CUSTOMER_NOT_FOUND"}
    else:
        status = item.get("status")
        eligible = status == "ACTIVE"
        reason = None if eligible else ("CUSTOMER_BLOCKED" if status == "BLOCKED" else "CUSTOMER_NOT_ELIGIBLE")
        result = {"customerId": customer_id, "name": item.get("name"), "email": item.get("email"),
                  "status": status, "eligible": eligible, "reason": reason}

    log.info("Customer checked", extra={"customerId": customer_id, "eligible": result["eligible"],
                                        "reason": result["reason"]})
    return result
