"""Bridge Lambda: copy new raw files from S3 into the Databricks raw volume (ADR-0009).

Runs hourly (EventBridge Scheduler). Same copy logic as s3_to_volume.bridge(); talks to Databricks
through the standard-library FilesClient, so no dependency packaging is needed.

Environment variables:
    BUCKET              raw bucket (default delhi-bus-raw-ravisingh)
    VOLUME_ROOT         default /Volumes/transit/raw/landing
    DATABRICKS_HOST     workspace URL (configuration, not a secret)
    TOKEN_PARAM         SSM SecureString holding the Databricks token (default /delhi-bus/databricks-token)
    LOOKBACK_HOURS      default 26; a manual test event {"lookback_hours": N} overrides it (1 to 336)
    SOURCES             default vehicle_positions,poll_log
    COPY_WORKERS        parallel copies, default 8 (1 to 16)
"""
import json
import os
from datetime import datetime, timezone

import boto3

import databricks_files
import s3_to_volume

SAFETY_MARGIN_MS = 60_000            # stop starting new copies with a minute left before the timeout

s3 = boto3.client("s3")
ssm = boto3.client("ssm")
_token = None                        # cached for the life of the container


class BridgeFailed(Exception):
    """Raised after logging, so failed copies count in Lambda's Errors metric."""


def get_token():
    global _token
    if _token is None:
        name = os.environ.get("TOKEN_PARAM", "/delhi-bus/databricks-token")
        _token = ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"].strip()
    return _token


def lookback_from(event):
    raw = (event or {}).get("lookback_hours") or os.environ.get("LOOKBACK_HOURS") or 26
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise ValueError("lookback_hours must be a number") from None
    if not 1 <= value <= 14 * 24:
        raise ValueError("lookback_hours must be between 1 and 336 (S3 keeps 14 days)")
    return value


def workers_from_env():
    raw = os.environ.get("COPY_WORKERS") or s3_to_volume.DEFAULT_WORKERS
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise ValueError("COPY_WORKERS must be a whole number") from None
    if not 1 <= value <= 16:
        raise ValueError("COPY_WORKERS must be between 1 and 16")
    return value


def lambda_handler(event, context):
    global _token
    lookback = lookback_from(event)
    workers = workers_from_env()
    sources = [s.strip() for s in os.environ.get("SOURCES", s3_to_volume.DEFAULT_SOURCES).split(",") if s.strip()]
    files = databricks_files.FilesClient(os.environ["DATABRICKS_HOST"], get_token())
    should_stop = (lambda: context.get_remaining_time_in_millis() < SAFETY_MARGIN_MS) if context else None
    now = datetime.now(timezone.utc)
    try:
        summary = s3_to_volume.bridge(
            s3, files,
            os.environ.get("BUCKET", "delhi-bus-raw-ravisingh"),
            os.environ.get("VOLUME_ROOT", "/Volumes/transit/raw/landing").rstrip("/"),
            lookback, now, sources, databricks_files, should_stop, workers,
        )
    except databricks_files.ApiError as e:
        if "HTTP 401" in str(e) or "HTTP 403" in str(e):
            _token = None                                   # re-read next time, in case the token was rotated
        print(json.dumps({"lookback_hours": lookback, "error": str(e)}))
        raise BridgeFailed(str(e)) from None
    print(json.dumps({"lookback_hours": lookback, **summary}))
    if summary["failed"]:
        raise BridgeFailed(f"{summary['failed']} file(s) failed to copy")
    return summary
