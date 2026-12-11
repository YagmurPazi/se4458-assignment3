"""Logging helper.

Lambda's advanced logging controls (LoggingConfig.LogFormat = JSON in template.yaml)
turn every record into a JSON line; keys passed with `extra=` become JSON fields,
so CloudWatch Logs Insights can filter by orderId / step.
"""
import logging


def get_logger(step: str) -> logging.LoggerAdapter:
    logger = logging.getLogger(f"se4458.{step}")
    logger.setLevel(logging.INFO)
    # merge_extra (Python 3.13+): per-call extra={...} is merged with {"step": ...}
    return logging.LoggerAdapter(logger, {"step": step}, merge_extra=True)
