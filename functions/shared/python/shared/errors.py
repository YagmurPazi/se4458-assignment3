"""Business and technical error types.

Step Functions sees the exception class name as the error name, so these names are
referenced directly in the Retry / Catch blocks of the state machine (ErrorEquals).
Do not rename them without updating statemachines/*.asl.json.
"""


class InvalidOrderFileError(Exception):
    """The uploaded S3 object is not a readable JSON order (permanent -> reject)."""


class OutOfStockError(Exception):
    """Reservation failed: not enough sellable stock at reservation time (permanent -> reject)."""


class TransactionConflictError(Exception):
    """DynamoDB transaction conflict or throttling (temporary -> retry)."""


class TransientPaymentError(Exception):
    """Temporary payment provider failure, e.g. timeout (temporary -> retry)."""


class PaymentDeclinedError(Exception):
    """Permanent payment failure, e.g. card declined (permanent -> reject)."""


class NotificationError(Exception):
    """Notification channel failed (temporary -> retry, then mark FAILED)."""


class OrderStateError(Exception):
    """The order is not in the state this step expects (unexpected -> compensation path)."""
