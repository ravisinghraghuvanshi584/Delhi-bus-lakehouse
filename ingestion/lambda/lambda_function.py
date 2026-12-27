"""Delhi GTFS-RT position poller (AWS Lambda, Python 3.12).

Runs every minute (EventBridge Scheduler). Fetches the VehiclePositions feed with the
API key in the x-api-key header, lands the response bytes unchanged in S3, and writes
one poll-log object per invocation. Decoding happens later, in bronze.

Environment variables:
    RT_URL       feed URL (configuration, not a secret)
    BUCKET       raw bucket name
    PARAM_NAME   SSM SecureString holding the API key (default /delhi-bus/rt-api-key)
"""
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3

IST = timezone(timedelta(hours=5, minutes=30))
RETRY_STATUS = {429, 500, 502, 503, 504}
FETCH_TIMEOUT_S = 20
RETRY_DELAY_S = 5

s3 = boto3.client("s3")
ssm = boto3.client("ssm")
_api_key = None                      # cached for the life of the container


class PollFailed(Exception):
    """Raised after logging, so the failed poll counts in Lambda's Errors metric."""


def get_api_key():
    global _api_key
    if _api_key is None:
        param = os.environ.get("PARAM_NAME", "/delhi-bus/rt-api-key")
        _api_key = ssm.get_parameter(Name=param, WithDecryption=True)["Parameter"]["Value"].strip()
    return _api_key


def fetch(url, key):
    """One attempt. Returns (http_status, body, error, retryable). Never puts the URL or key in an error."""
    req = urllib.request.Request(url, headers={"x-api-key": key, "User-Agent": "delhi-bus-lakehouse/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT_S) as r:
            return r.status, r.read(), None, False
    except urllib.error.HTTPError as e:
        body = e.read()[:150].decode("utf-8", "replace") if e.fp else ""
        return e.code, b"", f"HTTP {e.code}: {body!r}", e.code in RETRY_STATUS
    except TimeoutError:
        return None, b"", f"timeout after {FETCH_TIMEOUT_S} s", True
    except urllib.error.URLError as e:
        reason = e.reason
        if isinstance(reason, TimeoutError) or "timed out" in str(reason):
            return None, b"", f"timeout after {FETCH_TIMEOUT_S} s", True
        return None, b"", f"connection failed ({type(reason).__name__})", True
    except Exception as e:                                   # never leak details that might contain the URL
        return None, b"", f"unexpected {type(e).__name__}", False


def lambda_handler(event, context):
    global _api_key
    bucket, url = os.environ["BUCKET"], os.environ["RT_URL"]
    started = datetime.now(IST)
    stamp = f"{started:%Y%m%dT%H%M%S}"
    day = f"dt={started:%Y-%m-%d}"
    attempts, raw_file = [], None

    for attempt in (1, 2):
        t0 = time.monotonic()
        status, body, error, retryable = fetch(url, get_api_key())
        row = {"poll_started_at": started.isoformat(timespec="seconds"), "attempt": attempt,
               "status": "error", "http_status": status, "bytes": 0, "duration_ms": 0,
               "raw_file": None, "error": error}
        if status == 200 and body:
            raw_file = f"raw/vehicle_positions/{day}/vp_{stamp}.pb"
            s3.put_object(Bucket=bucket, Key=raw_file, Body=body, ContentType="application/x-protobuf")
            row.update(status="ok", bytes=len(body), raw_file=raw_file, error=None)
        elif status == 200:
            row.update(error="empty body")
            retryable = True
        elif status in (401, 403):
            row.update(status="fatal")
            _api_key = None                                  # re-read next time, in case the key was rotated
        elif not retryable:
            row.update(status="fatal")
        row["duration_ms"] = round((time.monotonic() - t0) * 1000)
        attempts.append(row)
        if row["status"] != "error" or not retryable or attempt == 2:
            break
        time.sleep(RETRY_DELAY_S)

    log_key = f"raw/poll_log/{day}/poll_{stamp}.json"
    s3.put_object(Bucket=bucket, Key=log_key, ContentType="application/json",
                  Body="\n".join(json.dumps(a) for a in attempts).encode())
    print(json.dumps({"poll": stamp, "attempts": len(attempts), "final_status": attempts[-1]["status"],
                      "bytes": attempts[-1]["bytes"], "error": attempts[-1]["error"]}))

    if raw_file is None:
        raise PollFailed(f"poll {stamp} saved no snapshot: {attempts[-1]['error']}")
    return {"status": "ok", "raw_file": raw_file, "attempts": len(attempts)}
