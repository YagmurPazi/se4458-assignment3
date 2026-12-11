"""Exact money arithmetic. All amounts are USD, 2 decimals, ROUND_HALF_UP."""
from decimal import ROUND_HALF_UP, Decimal

CENT = Decimal("0.01")


def to_money(value) -> Decimal:
    """Convert int / float / str / Decimal to a 2-decimal Decimal.

    Floats are converted through str() so 395.1 does not become 395.0999999...
    """
    if isinstance(value, Decimal):
        d = value
    else:
        d = Decimal(str(value))
    return d.quantize(CENT, rounding=ROUND_HALF_UP)
