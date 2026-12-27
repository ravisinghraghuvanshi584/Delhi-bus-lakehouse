"""Tests for the Lambda poller (ingestion/lambda/lambda_function.py).

Fakes S3 and Parameter Store with moto and the Delhi API with a stub, so no network
or AWS account is needed. Run from the repo root:  python tests/test_lambda_poller.py
"""
import io, json, os, sys, importlib, urllib.error, contextlib
from pathlib import Path
import boto3
from moto import mock_aws

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion" / "lambda"))

KEY = "SECRETKEY123"
URL = "https://example.test/api/get-file?agency=delhi-buses&filename=VehiclePositions.pb"
os.environ.update(AWS_DEFAULT_REGION="ap-south-1", AWS_ACCESS_KEY_ID="x", AWS_SECRET_ACCESS_KEY="x",
                  BUCKET="delhi-bus-raw-ravisingh", RT_URL=URL)

FAILED = []

class Resp:
    def __init__(s, status, body): s.status, s._b = status, body
    def read(s): return s._b
    def __enter__(s): return s
    def __exit__(s, *a): return False

def http_error(code, body=b'{"detail":"bad"}'):
    return urllib.error.HTTPError(URL + "&key=" + KEY, code, "x", {}, io.BytesIO(body))

def run(name, script, expect_raise=False, check=None):
    with mock_aws():
        s3 = boto3.client("s3"); s3.create_bucket(Bucket="delhi-bus-raw-ravisingh",
              CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        boto3.client("ssm").put_parameter(Name="/delhi-bus/rt-api-key", Value=" " + KEY + " ", Type="SecureString")
        import lambda_function as lf; importlib.reload(lf)
        calls, sleeps, seq = [], [], list(script)
        def fake_urlopen(req, timeout=None):
            calls.append((req.full_url, dict(req.header_items())))
            r = seq.pop(0) if len(seq) > 1 else seq[0]
            if isinstance(r, Exception): raise r
            return r
        lf.urllib.request.urlopen = fake_urlopen
        lf.time.sleep = lambda s: sleeps.append(s)
        out, raised, result = io.StringIO(), None, None
        with contextlib.redirect_stdout(out):
            try: result = lf.lambda_handler({}, None)
            except Exception as e: raised = e
        objs = {o["Key"]: s3.get_object(Bucket="delhi-bus-raw-ravisingh", Key=o["Key"])["Body"].read()
                for o in s3.list_objects_v2(Bucket="delhi-bus-raw-ravisingh").get("Contents", [])}
        logs = [json.loads(l) for k, v in objs.items() if "poll_log" in k for l in v.decode().splitlines()]
        text = out.getvalue() + json.dumps(logs) + str(raised) + str(result)
        hdr_ok = all(h.get("X-api-key") == KEY and "key=" not in u for u, h in calls)
        ok = (raised is not None) == expect_raise and KEY not in text and hdr_ok and (check(objs, logs, calls, sleeps, lf) if check else True)
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: calls={len(calls)} statuses={[l['status'] for l in logs]} files={sorted(objs)} raised={type(raised).__name__ if raised else None}")
        if not ok:
            FAILED.append(name)
            print("   ", out.getvalue(), logs, raised)

PB = b"\x0a\x05\x0a\x032.0" * 50
run("ok first try", [Resp(200, PB)], check=lambda o, l, c, s, lf: any(k.startswith("raw/vehicle_positions/dt=") and k.endswith(".pb") for k in o) and l[0]["bytes"] == len(PB) and not s)
run("timeout then ok (in-slot retry)", [urllib.error.URLError(TimeoutError("timed out")), Resp(200, PB)],
    check=lambda o, l, c, s, lf: [x["status"] for x in l] == ["error", "ok"] and s == [5] and l[0]["error"].startswith("timeout"))
run("connection error twice -> raise", [urllib.error.URLError(ConnectionRefusedError(f"{URL}&key={KEY}"))], expect_raise=True,
    check=lambda o, l, c, s, lf: len(c) == 2 and not any(k.endswith(".pb") for k in o) and l[1]["error"].startswith("connection failed"))
run("503 then ok", [http_error(503, b"busy"), Resp(200, PB)], check=lambda o, l, c, s, lf: [x["status"] for x in l] == ["error", "ok"])
run("401 fatal, no retry, key cache cleared", [http_error(401)], expect_raise=True,
    check=lambda o, l, c, s, lf: len(c) == 1 and l[0]["status"] == "fatal" and lf._api_key is None)
run("404 fatal, no retry", [http_error(404, b"nf")], expect_raise=True, check=lambda o, l, c, s, lf: len(c) == 1 and l[0]["status"] == "fatal")
run("200 empty body retried", [Resp(200, b""), Resp(200, PB)], check=lambda o, l, c, s, lf: [x["error"] for x in l][0] == "empty body" and l[1]["status"] == "ok")
run("raw TimeoutError", [TimeoutError(), Resp(200, PB)], check=lambda o, l, c, s, lf: l[0]["error"].startswith("timeout"))
run("weird exception not retried, raise", [ValueError(f"boom {URL}&key={KEY}")], expect_raise=True,
    check=lambda o, l, c, s, lf: len(c) == 1 and l[0]["error"] == "unexpected ValueError")
run("garbage bytes still landed (bronze decides)", [Resp(200, b"\xff\xfe not protobuf")], check=lambda o, l, c, s, lf: any(k.endswith(".pb") for k in o))

print(f"\n{10 - len(FAILED)} of 10 passed")
sys.exit(1 if FAILED else 0)
