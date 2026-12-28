"""Tests for ingestion/bridge/s3_to_volume.py: moto for S3, an in-memory fake for the Databricks volume.
Run from the repo root:  python tests/test_bridge.py
"""
import contextlib, io, os, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
import boto3
from moto import mock_aws

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion" / "bridge"))
import s3_to_volume as b
import databricks_files as errors

os.environ.update(AWS_DEFAULT_REGION="ap-south-1", AWS_ACCESS_KEY_ID="x", AWS_SECRET_ACCESS_KEY="x")
BUCKET, ROOT = "delhi-bus-raw-ravisingh", "/Volumes/transit/raw/landing"
FAILED = []


class Entry:
    def __init__(s, name, size, is_dir=False): s.name, s.file_size, s.is_directory = name, size, is_dir


class FakeFiles:
    def __init__(s, fail_names=(), race_names=()):
        s.store, s.dirs, s.uploads = {}, set(), []
        s.fail_names, s.race_names = set(fail_names), set(race_names)
    def list_directory_contents(s, d):
        if d not in s.dirs: raise errors.NotFound("no dir")
        return [Entry(p.rsplit("/", 1)[1], len(v)) for p, v in s.store.items() if p.rsplit("/", 1)[0] == d]
    def create_directory(s, d): s.dirs.add(d)
    def upload(s, path, contents, overwrite=None):
        name = path.rsplit("/", 1)[1]
        if name in s.fail_names: raise ConnectionError("network")
        if name in s.race_names or (path in s.store and not overwrite): raise errors.AlreadyExists("exists")
        if path.rsplit("/", 1)[0] not in s.dirs: raise errors.NotFound("parent missing")
        s.store[path] = contents.read(); s.uploads.append((path, overwrite))


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f": {detail}" if detail else ""))
    if not cond: FAILED.append(name)


def run(s3, files, now, lookback=3, should_stop=None):
    with contextlib.redirect_stdout(io.StringIO()):
        return b.bridge(s3, files, BUCKET, ROOT, lookback, now, ["vehicle_positions", "poll_log"], errors, should_stop)


# Pure function: IST dates across midnight
utc = lambda *a: datetime(*a, tzinfo=timezone.utc)
check("ist_dates spans midnight IST", b.ist_dates(utc(2026, 12, 27, 17, 0), utc(2026, 12, 27, 20, 0)) == ["2026-12-27", "2026-12-28"])
check("ist_dates single day", b.ist_dates(utc(2026, 12, 27, 3, 0), utc(2026, 12, 27, 6, 0)) == ["2026-12-27"])
check("ist_dates 14-day backfill", len(b.ist_dates(utc(2026, 12, 13, 12, 0), utc(2026, 12, 27, 12, 0))) == 15)

with mock_aws():
    s3 = boto3.client("s3")
    s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
    now = datetime.now(timezone.utc)
    day = now.astimezone(b.IST).date().isoformat()
    keys = [f"raw/vehicle_positions/dt={day}/vp_{i}.pb" for i in range(3)] + [f"raw/poll_log/dt={day}/poll_0.json"]
    for i, k in enumerate(keys):
        s3.put_object(Bucket=BUCKET, Key=k, Body=b"x" * (100 + i))
    s3.put_object(Bucket=BUCKET, Key="other/ignored.txt", Body=b"no")          # outside raw/ sources

    f = FakeFiles()
    s = run(s3, f, now)
    check("fresh run copies all 4, creates dirs", s["copied"] == 4 and s["failed"] == 0 and f"{ROOT}/vehicle_positions/dt={day}" in f.dirs, str(s))
    check("volume paths drop the raw/ prefix", f"{ROOT}/vehicle_positions/dt={day}/vp_0.pb" in f.store)
    check("bytes copied exactly", f.store[f"{ROOT}/poll_log/dt={day}/poll_0.json"] == b"x" * 103)

    s = run(s3, f, now)
    check("second run is idempotent (copies nothing)", s["copied"] == 0 and s["present"] == 4 and len(f.uploads) == 4, str(s))

    f.store[f"{ROOT}/vehicle_positions/dt={day}/vp_1.pb"] = b"trunc"
    s = run(s3, f, now)
    check("damaged copy (size differs) is repaired with overwrite", s["repaired"] == 1 and f.uploads[-1][1] is True, str(s))

    s = run(s3, FakeFiles(), now + timedelta(hours=4), lookback=3)
    check("files older than the lookback are not copied", s["listed"] == 0, str(s))
    s = run(s3, FakeFiles(), now + timedelta(hours=4), lookback=5)
    check("larger lookback (backfill) picks them up", s["copied"] == 4, str(s))

    s = run(s3, FakeFiles(fail_names={"vp_2.pb"}), now)
    check("one failed upload: others copied, failure counted", s["copied"] == 3 and s["failed"] == 1, str(s))

    s = run(s3, FakeFiles(race_names={"vp_0.pb"}), now)
    check("AlreadyExists race counted as present, not failure", s["present"] == 1 and s["failed"] == 0, str(s))

    calls = iter([False, False, True, True])
    s = run(s3, FakeFiles(), now, should_stop=lambda: next(calls))
    check("time budget: stops cleanly, rest deferred (not failed)", s["copied"] == 2 and s["deferred"] == 2 and s["failed"] == 0, str(s))

    s = run(s3, FakeFiles(), now)
    check("S3 never modified (bridge is read-only)", len(s3.list_objects_v2(Bucket=BUCKET)["Contents"]) == 5)

# main(): configuration validation
for env, msg in [({}, "DATABRICKS_HOST is not set"),
                 ({"DATABRICKS_HOST": "https://x", "DATABRICKS_TOKEN": "t", "LOOKBACK_HOURS": "500"}, "between 1 and 336")]:
    saved = {k: os.environ.pop(k, None) for k in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "LOOKBACK_HOURS")}
    os.environ.update(env)
    try:
        b.main(); check(f"main rejects: {msg}", False)
    except SystemExit as e:
        check(f"main rejects: {msg}", msg in str(e.code))
    for k in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "LOOKBACK_HOURS"):
        os.environ.pop(k, None)
        if saved[k] is not None: os.environ[k] = saved[k]

total = 16
print(f"\n{total - len(FAILED)} of {total} passed")
sys.exit(1 if FAILED else 0)
