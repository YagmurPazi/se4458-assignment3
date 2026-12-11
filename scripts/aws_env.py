"""Shared helpers for local scripts: AWS session and resource names.

Credentials come from `aws login --profile se4458`; nothing secret is stored here.
Override with the AWS_PROFILE / SE4458_PREFIX environment variables if needed.
"""
import os

import boto3

PROFILE = os.getenv("AWS_PROFILE", "se4458")
REGION = os.getenv("AWS_REGION", "eu-north-1")
PREFIX = os.getenv("SE4458_PREFIX", "se4458")

TABLES = {
    "customers": f"{PREFIX}-Customers",
    "products": f"{PREFIX}-Products",
    "orders": f"{PREFIX}-Orders",
    "payments": f"{PREFIX}-Payments",
}


def session() -> boto3.Session:
    return boto3.Session(profile_name=PROFILE, region_name=REGION)


def account_id() -> str:
    return session().client("sts").get_caller_identity()["Account"]


def orders_bucket() -> str:
    return f"{PREFIX}-orders-{account_id()}"


def reports_bucket() -> str:
    return f"{PREFIX}-reports-{account_id()}"
