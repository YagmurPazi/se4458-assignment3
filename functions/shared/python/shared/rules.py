"""Business rules shared by several Lambdas (see the assumptions in README section 5)."""
from decimal import Decimal

# Order validation (A1)
# IDs are matched with re.fullmatch (no surrounding spaces or trailing newline). The order number
# has no leading zero, so one order cannot be resubmitted as "ORD-01001" to bypass the duplicate check.
ORDER_ID_PATTERN = r"ORD-[1-9][0-9]{0,9}"
CUSTOMER_ID_PATTERN = r"CUST-[0-9]{1,10}"
PRODUCT_ID_PATTERN = r"P[0-9]{1,10}"
MAX_ITEMS = 20                 # also keeps transactions (items + 1) far below DynamoDB's 100-action limit
MIN_QUANTITY = 1
MAX_QUANTITY = 100
PAYMENT_METHODS = {"CREDIT_CARD", "DEBIT_CARD", "BANK_TRANSFER"}
DELIVERY_TYPES = {"STANDARD", "EXPRESS"}

# Test hooks (A17)
PAYMENT_SIMULATIONS = {"TRANSIENT_FAILURE", "PERMANENT_FAILURE"}
NOTIFICATION_SIMULATIONS = {"FAILURE"}
TRANSIENT_FAILURES_BEFORE_SUCCESS = 2   # fail attempts 1 and 2, succeed on attempt 3

# Pricing (A4, A5)
DISCOUNT_THRESHOLD = Decimal("500.00")  # strictly greater than
DISCOUNT_RATE = Decimal("0.10")
DELIVERY_CHARGES = {"STANDARD": Decimal("0.00"), "EXPRESS": Decimal("15.00")}
CURRENCY = "USD"
