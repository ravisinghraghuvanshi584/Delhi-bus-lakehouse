"""Tests for ingestion/bridge/lambda_function.py: moto for S3 and SSM, a fake Databricks files client.
Run from the repo root:  python tests/test_bridge_lambda.py
"""
import contextlib, importlib, io, json, os, sys
from datetime import datetime, timezone
from pathlib import Path
import boto3
from moto import mock_aws

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion" / "bridge"))
TOKEN = "dapiSECRETTOKEN123"
os.environ.update(AWS_DEFAULT_REGION="ap-south-1", AWS_ACCESS_KEY_ID="x", AWS_SECRET_ACCESS_KEY="x",
                  DATABRICKS_HOST="https://dbc-test.cloud.databricks.com")
BUCKET, ROOT = "delhi-bus-raw-ravisingh", "/Volumes/transit/raw/landing"
FAILED = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f": {detail}" if detail else ""))
    if not cond: FAILED.append(name)


class Ctx:
    def __init__(s, remaining): s.remaining = list(remaining)
    def get_remaining_time_in_millis(s): return s.remaining.pop(0) if len(s.remaining) > 1 else s.remaining[0]


def scenario(name, event=None, ctx=None, fail_names=(), auth_error=False, expect_raise=None, check_fn=None, env=None):
    saved = {k: os.environ.get(k) for k in (env or {})}
    os.environ.update(env or {})
    try:
        _scenario(name, event, ctx, fail_names, auth_error, expect_raise, check_fn)
    finally:
        for k, v in saved.items():
            os.environ.pop(k, None)
            if v is not None: os.environ[k] = v


def _scenario(name, event, ctx, fail_names, auth_error, expect_raise, check_fn):
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        boto3.client("ssm").put_parameter(Name="/delhi-bus/databricks-token", Value=f" {TOKEN} ", Type="SecureString")
        day = datetime.now(timezone.utc).astimezone(__import__("s3_to_volume").IST).date().isoformat()
        for i in range(3):
            s3.put_object(Bucket=BUCKET, Key=f"raw/vehicle_positions/dt={day}/vp_{i}.pb", Body=b"x" * (10 + i))
        s3.put_object(Bucket=BUCKET, Key=f"raw/poll_log/dt={day}/poll_0.json", Body=b"{}")

        import databricks_files as dbf, lambda_function as lf
        importlib.reload(lf)
        store, seen_tokens = {}, []

        class FakeFiles:
            def __init__(self, host, token):
                seen_tokens.append(token)
            def list_directory_contents(self, d):
                if auth_error: raise dbf.ApiError("HTTP 401 on GET /api/2.0/fs/directories: bad token")
                if not any(p.startswith(d + "/") for p in store): raise dbf.NotFound(d)
                return [dbf.Entry(p.rsplit("/", 1)[1], len(v), False) for p, v in store.items() if p.rsplit("/", 1)[0] == d]
            def create_directory(self, d): pass
            def upload(self, path, contents, overwrite=None):
                if path.rsplit("/", 1)[1] in fail_names: raise dbf.ApiError("HTTP 500 on PUT")
                store[path] = contents.read()

        lf.databricks_files.FilesClient = FakeFiles
        out, raised, result = io.StringIO(), None, None
        with contextlib.redirect_stdout(out):
            try: result = lf.lambda_handler(event if event is not None else {}, ctx)
            except Exception as e: raised = e
        logs = out.getvalue()
        ok = (type(raised).__name__ == expect_raise if expect_raise else raised is None) and TOKEN not in logs + str(raised)
        if ok and check_fn: ok = check_fn(result, store, logs, seen_tokens, lf)
        check(name, ok, f"raised={type(raised).__name__ if raised else None} result={result} log={logs.strip()[:160]}")


scenario("normal run copies all, token read from SSM and trimmed", ctx=Ctx([900_000]),
         check_fn=lambda r, st, lg, tk, lf: r["copied"] == 4 and tk == [TOKEN] and len(st) == 4 and '"lookback_hours": 26.0' in lg)
scenario("manual event overrides lookback", event={"lookback_hours": 12}, ctx=Ctx([900_000]),
         check_fn=lambda r, st, lg, tk, lf: '"lookback_hours": 12.0' in lg)
scenario("lookback out of range rejected", event={"lookback_hours": 999}, expect_raise="ValueError")
scenario("lookback not a number rejected", event={"lookback_hours": "3; rm -rf /"}, expect_raise="ValueError")
scenario("near the timeout: stops and defers, no failure", ctx=Ctx([900_000, 900_000, 30_000]),
         check_fn=lambda r, st, lg, tk, lf: r["deferred"] >= 1 and r["failed"] == 0)
scenario("failed copy: summary logged, then BridgeFailed", ctx=Ctx([900_000]), fail_names={"vp_1.pb"}, expect_raise="BridgeFailed",
         check_fn=lambda r, st, lg, tk, lf: '"failed": 1' in lg and len(st) == 3)
scenario("401 from Databricks: BridgeFailed, cached token cleared", ctx=Ctx([900_000]), auth_error=True, expect_raise="BridgeFailed",
         check_fn=lambda r, st, lg, tk, lf: lf._token is None and "HTTP 401" in lg)

scenario("COPY_WORKERS=1 still copies everything", ctx=Ctx([900_000]), env={"COPY_WORKERS": "1"},
         check_fn=lambda r, st, lg, tk, lf: r["copied"] == 4 and len(st) == 4)
scenario("COPY_WORKERS out of range rejected", env={"COPY_WORKERS": "64"}, expect_raise="ValueError")
scenario("COPY_WORKERS not a number rejected", env={"COPY_WORKERS": "8; rm -rf /"}, expect_raise="ValueError")

total = 10
print(f"\n{total - len(FAILED)} of {total} passed")
sys.exit(1 if FAILED else 0)
