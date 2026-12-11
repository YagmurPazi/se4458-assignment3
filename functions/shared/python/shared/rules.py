"""Business rules shared by several Lambdas (see PLAN.md §8 / README assumptions)."""
from decimal import Decimal

# Order validation (A1)
ORDER_ID_PATTERN = r"^ORD-[0-9]{1,10}$"
MAX_ITEMS = 20                 # also keeps transactions (items + 1) far below DynamoDB's 100-action limit
MIN_QUANTITY = 1
MAX_QUANTITY = 100
PAYMENT_METHODS = {"CREDIT_CARD", "DEBIT_CARD", "BANK_TRANSFER"}
DELIVERY_TYPES = {"STANDARD", "EXPRESS"}

# Test hooks (A15)
PAYMENT_SIMULATIONS = {"TRANSIENT_FAILURE", "PERMANENT_FAILURE"}
NOTIFICATION_SIMULATIONS = {"FAILURE"}
TRANSIENT_FAILURES_BEFORE_SUCCESS = 2   # fail attempts 1 and 2, succeed on attempt 3

# Pricing (A4, A5)
DISCOUNT_THRESHOLD = Decimal("500.00")  # strictly greater than
DISCOUNT_RATE = Decimal("0.10")
DELIVERY_CHARGES = {"STANDARD": Decimal("0.00"), "EXPRESS": Decimal("15.00")}
CURRENCY = "USD"
