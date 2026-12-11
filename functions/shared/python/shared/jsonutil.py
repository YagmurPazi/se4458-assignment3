"""Make DynamoDB results JSON-serialisable for Lambda / Step Functions output."""
from decimal import Decimal


def to_jsonable(obj):
    """Recursively convert Decimal to int (if integral) or float."""
    if isinstance(obj, Decimal):
        return int(obj) if obj == obj.to_integral_value() else float(obj)
    if isinstance(obj, dict):
        return {k: to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [to_jsonable(v) for v in obj]
    return obj
