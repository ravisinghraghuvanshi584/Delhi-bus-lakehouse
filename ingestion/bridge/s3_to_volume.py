"""Bridge: copy new raw files from S3 into the Databricks raw volume.

Runs hourly in AWS Lambda (lambda_function.py, ADR-0009). Looks back LOOKBACK_HOURS
(default 26) and copies, several files in parallel, only files that are missing from the volume, or whose size differs
(a damaged earlier copy). The overlap catches late files and recovers missed runs; skipping
existing files keeps it idempotent. Never deletes anything: S3 retention is a lifecycle rule.

Talks to Databricks through databricks_files.FilesClient (standard library only).
Credentials are never printed.
"""
import io
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_SOURCES = "vehicle_positions,poll_log"
DEFAULT_WORKERS = 8      # parallel copies; each copy is one S3 GET and one Databricks PUT, so time is network latency


def ist_dates(start_utc, end_utc):
    """Every IST calendar date touched by [start_utc, end_utc], oldest first."""
    d, last = start_utc.astimezone(IST).date(), end_utc.astimezone(IST).date()
    out = []
    while d <= last:
        out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def list_s3(s3, bucket, prefix, cutoff):
    """{key: size} for objects under prefix modified at or after cutoff."""
    found = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["LastModified"] >= cutoff and not obj["Key"].endswith("/"):
                found[obj["Key"]] = obj["Size"]
    return found


def list_volume(files, directory, not_found):
    """{file name: size} already in a volume directory; empty if the directory does not exist."""
    try:
        return {e.name: e.file_size for e in files.list_directory_contents(directory) if not e.is_directory}
    except not_found:
        return {}


def bridge(s3, files, bucket, volume_root, lookback_hours, now_utc, sources, errors, should_stop=None,
           workers=DEFAULT_WORKERS):
    """Copy missing files. Returns a summary dict; summary['failed'] > 0 means the run must fail.
    Up to `workers` copies run at once (the clients are thread-safe; counts are kept in this thread).
    should_stop() is checked before each copy starts; when it returns True the rest is counted as deferred
    (left for the next run, which picks it up because copying is idempotent)."""
    cutoff = now_utc - timedelta(hours=lookback_hours)
    summary = {"listed": 0, "present": 0, "copied": 0, "repaired": 0, "deferred": 0, "failed": 0}

    def copy_one(key, target, existing):
        if should_stop and should_stop():
            return "deferred"
        try:
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            files.upload(target, io.BytesIO(body), overwrite=existing is not None)
            return "repaired" if existing is not None else "copied"
        except errors.AlreadyExists:
            return "present"                     # another run copied it meanwhile
        except Exception as e:                   # keep going; report and fail the run at the end
            print(f"FAILED {key}: {type(e).__name__}")
            return "failed"

    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as pool:
        for source in sources:
            for day in ist_dates(cutoff, now_utc):
                prefix = f"raw/{source}/dt={day}/"
                directory = f"{volume_root}/{source}/dt={day}"
                in_s3 = list_s3(s3, bucket, prefix, cutoff)
                if not in_s3:
                    continue
                in_volume = list_volume(files, directory, errors.NotFound)
                if not in_volume:
                    try:
                        files.create_directory(directory)
                    except errors.AlreadyExists:
                        pass
                jobs = []
                for key, size in sorted(in_s3.items()):
                    summary["listed"] += 1
                    name = key.rsplit("/", 1)[1]
                    existing = in_volume.get(name)
                    if existing == size:
                        summary["present"] += 1
                    else:
                        jobs.append(pool.submit(copy_one, key, f"{directory}/{name}", existing))
                for job in jobs:
                    summary[job.result()] += 1
            print(f"{source}: done")
    return summary


def main():
    """Manual/local run (needs AWS credentials for S3). Hourly runs use lambda_function.py."""
    import boto3
    import databricks_files as errors

    for var in ("DATABRICKS_HOST", "DATABRICKS_TOKEN"):
        if not os.environ.get(var):
            sys.exit(f"{var} is not set")
    bucket = os.environ.get("BUCKET", "delhi-bus-raw-ravisingh")
    volume_root = os.environ.get("VOLUME_ROOT", "/Volumes/transit/raw/landing").rstrip("/")
    lookback = float(os.environ.get("LOOKBACK_HOURS") or 26)
    if not 1 <= lookback <= 14 * 24:
        sys.exit("LOOKBACK_HOURS must be between 1 and 336 (S3 keeps 14 days)")
    sources = [s.strip() for s in os.environ.get("SOURCES", DEFAULT_SOURCES).split(",") if s.strip()]
    workers = os.environ.get("COPY_WORKERS") or str(DEFAULT_WORKERS)
    workers = int(workers) if workers.isdigit() else 0
    if not 1 <= workers <= 16:
        sys.exit("COPY_WORKERS must be between 1 and 16")

    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "ap-south-1"))
    files = errors.FilesClient(os.environ["DATABRICKS_HOST"], os.environ["DATABRICKS_TOKEN"])
    now = datetime.now(timezone.utc)
    print(f"Bridge run at {now.astimezone(IST):%Y-%m-%d %H:%M} IST, lookback {lookback:g} h, sources {sources}")
    summary = bridge(s3, files, bucket, volume_root, lookback, now, sources, errors, workers=workers)
    print("Summary:", summary)
    if summary["failed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
