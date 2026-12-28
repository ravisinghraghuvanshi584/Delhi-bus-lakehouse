"""Tests for ingestion/bridge/databricks_files.py (the standard-library Files API client).
A fake urlopen stands in for Databricks. Run from the repo root:  python tests/test_databricks_files.py
"""
import io, json, sys, urllib.error
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion" / "bridge"))
import databricks_files as dbf

TOKEN, HOST = "dapiSECRETTOKEN123", "https://dbc-test.cloud.databricks.com"
FAILED = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f": {detail}" if detail else ""))
    if not cond: FAILED.append(name)


class Resp:
    def __init__(s, body=b""): s._b = body
    def read(s): return s._b
    def __enter__(s): return s
    def __exit__(s, *a): return False


def http_error(code, body=b'{"error_code":"X"}'):
    return urllib.error.HTTPError("u", code, "x", {}, io.BytesIO(body))


def client_with(script):
    calls, seq = [], list(script)
    def fake_urlopen(req, timeout=None):
        calls.append(req)
        r = seq.pop(0) if len(seq) > 1 else seq[0]
        if isinstance(r, Exception): raise r
        return r
    dbf.urllib.request.urlopen = fake_urlopen
    dbf.time.sleep = lambda s: None
    return dbf.FilesClient(HOST + "/", TOKEN), calls


page1 = json.dumps({"contents": [{"path": "/Volumes/a/b/c/x.pb", "name": "x.pb", "file_size": 10, "is_directory": False},
                                 {"path": "/Volumes/a/b/c/sub", "name": "sub", "is_directory": True}],
                    "next_page_token": "T2"}).encode()
page2 = json.dumps({"contents": [{"path": "/Volumes/a/b/c/y.pb", "file_size": "20", "is_directory": False}]}).encode()
c, calls = client_with([Resp(page1), Resp(page2)])
entries = list(c.list_directory_contents("/Volumes/a/b/c/dt=2026-12-28"))
check("list follows pagination", [e.name for e in entries] == ["x.pb", "sub", "y.pb"] and "page_token=T2" in calls[1].full_url)
check("list parses sizes (string or int) and directories", entries[2].file_size == 20 and entries[1].is_directory)
check("path is URL-encoded like the SDK (= becomes %3D), host trailing slash removed",
      calls[0].full_url == HOST + "/api/2.0/fs/directories/Volumes/a/b/c/dt%3D2026-12-28")
check("bearer token sent in the header, never in the URL",
      calls[0].get_header("Authorization") == f"Bearer {TOKEN}" and TOKEN not in calls[0].full_url)

c, calls = client_with([http_error(404)])
try: list(c.list_directory_contents("/Volumes/missing")); check("404 raises NotFound", False)
except dbf.NotFound: check("404 raises NotFound", True)

c, calls = client_with([Resp()])
c.upload("/Volumes/a/b/c/dt=1/f.pb", io.BytesIO(b"abc"), overwrite=False)
r = calls[0]
check("upload: PUT, raw bytes, octet-stream, overwrite=false in query",
      r.get_method() == "PUT" and r.data == b"abc" and r.get_header("Content-type") == "application/octet-stream"
      and r.full_url.endswith("/api/2.0/fs/files/Volumes/a/b/c/dt%3D1/f.pb?overwrite=false"))

c, calls = client_with([http_error(409)])
try: c.upload("/Volumes/x", io.BytesIO(b"1"), overwrite=False); check("409 raises AlreadyExists", False)
except dbf.AlreadyExists: check("409 raises AlreadyExists", True)

c, calls = client_with([http_error(503), http_error(429), Resp()])
c.create_directory("/Volumes/a/b/c/dt=1")
check("503 and 429 retried, then succeeds", len(calls) == 3 and calls[0].get_method() == "PUT")

c, calls = client_with([http_error(401, f'{{"message":"bad token"}}'.encode())])
try: c.create_directory("/Volumes/x"); check("401 raises ApiError without the token", False)
except dbf.ApiError as e: check("401 raises ApiError without the token", "HTTP 401" in str(e) and TOKEN not in str(e) and len(calls) == 1)

c, calls = client_with([urllib.error.URLError(ConnectionRefusedError(f"{HOST}?t={TOKEN}"))])
try: c.create_directory("/Volumes/x"); check("connection errors retried, then ApiError without details", False)
except dbf.ApiError as e: check("connection errors retried, then ApiError without details", len(calls) == 3 and TOKEN not in str(e))

for host, token, msg in [("http://insecure", TOKEN, "https"), (HOST, "", "empty")]:
    try: dbf.FilesClient(host, token); check(f"rejects bad config ({msg})", False)
    except ValueError as e: check(f"rejects bad config ({msg})", msg in str(e))

total = 12
print(f"\n{total - len(FAILED)} of {total} passed")
sys.exit(1 if FAILED else 0)
