"""Local GTFS-RT poller for the discovery spike.

Fetches the Delhi VehiclePositions feed at a fixed rate and lands each response
unchanged in data/raw/rt_snapshots/dt=YYYY-MM-DD/, with one row per poll in
poll_log.csv. Prototype of the Lambda poller (ADR-0003).

Usage (from the repo root, with .venv active):
    python ingestion/poll_local.py --minutes 120
    python ingestion/poll_local.py --once
"""
import argparse
import csv
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import dotenv_values
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

IST = timezone(timedelta(hours=5, minutes=30))
RETRY_STATUS = {429, 500, 502, 503, 504}
LOG_FIELDS = ["poll_started_at", "status", "http_status", "bytes", "entity_count",
              "header_ts", "duration_ms", "file", "error"]

log = logging.getLogger("poller")


def find_repo_root(start: Path) -> Path:
    for p in [start, *start.parents]:
        if (p / ".git").exists():
            return p
    raise SystemExit(f"No Git repo found above {start}. Run this script from inside the repo.")


def load_config(root: Path) -> tuple[str, str]:
    env_file = root / ".env"
    if not env_file.exists():
        raise SystemExit(f".env not found at {env_file}")
    env = dotenv_values(env_file)

    def secret(name):
        value = (env.get(name) or os.getenv(name) or "").strip().strip('"').strip("'").strip()
        if not value:
            raise SystemExit(f"{name} is missing or empty in .env")
        return value

    url, key = secret("DELHI_RT_URL"), secret("DELHI_RT_KEY")
    if not url.lower().startswith("https://"):
        raise SystemExit("DELHI_RT_URL must start with https://")
    if "key=" in url.lower():
        raise SystemExit("DELHI_RT_URL contains 'key='. Remove it: the key is sent as a header.")
    return url, key


def write_atomic(path: Path, data: bytes) -> None:
    """Write to a temp file, then rename: a reader never sees a half-written file."""
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def append_log(log_path: Path, row: dict) -> None:
    new = not log_path.exists()
    with log_path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=LOG_FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)


def poll_once(session: requests.Session, url: str, key: str, out_root: Path, timeout: int = 30) -> dict:
    """One poll: fetch, land the raw bytes, return a poll-log row.
    status: ok | parse_error | error (temporary, keep polling) | fatal (retrying won't help, stop)."""
    started = datetime.now(IST)
    t0 = time.monotonic()
    row = {"poll_started_at": started.isoformat(timespec="seconds"), "status": "error", "http_status": "",
           "bytes": 0, "entity_count": "", "header_ts": "", "duration_ms": "", "file": "", "error": ""}
    try:
        try:
            r = session.get(url, headers={"x-api-key": key}, timeout=timeout)
        except requests.Timeout:
            row["error"] = f"timeout after {timeout} s"
            return row
        except requests.ConnectionError:
            row["error"] = "connection failed"
            return row
        except requests.RequestException as e:
            row["error"] = type(e).__name__
            return row

        row["http_status"] = r.status_code
        if r.status_code != 200:
            if r.status_code in RETRY_STATUS:
                row["error"] = f"HTTP {r.status_code}"
            else:
                row.update(status="fatal", error=f"HTTP {r.status_code}: {r.text[:150]!r}")
            return row
        if not r.content:
            row["error"] = "empty body"
            return row

        # Land the raw bytes first, whatever they contain (bronze is faithful)
        day_dir = out_root / f"dt={started:%Y-%m-%d}"
        day_dir.mkdir(parents=True, exist_ok=True)
        path = day_dir / f"vp_{started:%Y%m%dT%H%M%S}.pb"
        n = 1
        while path.exists():                       # two polls in the same second: never overwrite
            path = day_dir / f"vp_{started:%Y%m%dT%H%M%S}_{n}.pb"
            n += 1
        write_atomic(path, r.content)
        row.update(bytes=len(r.content), file=path.relative_to(out_root).as_posix())

        # Then try to decode, only to record metadata
        feed = gtfs_realtime_pb2.FeedMessage()
        try:
            feed.ParseFromString(r.content)
        except DecodeError:
            row.update(status="parse_error", error="not valid GTFS-RT protobuf")
            return row
        row.update(status="ok", entity_count=len(feed.entity), header_ts=feed.header.timestamp or "")
        return row
    finally:
        row["duration_ms"] = round((time.monotonic() - t0) * 1000)


def run(url: str, key: str, out_root: Path, minutes: float, interval: int, once: bool) -> int:
    log_path = out_root / "poll_log.csv"
    out_root.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    start = time.monotonic()
    deadline = start + minutes * 60
    slot = 0
    counts = {"ok": 0, "parse_error": 0, "error": 0, "fatal": 0, "skipped_slots": 0}
    log.info("Polling every %s s for %s min. Ctrl+C to stop.", interval, "1 poll" if once else minutes)
    try:
        while True:
            row = poll_once(session, url, key, out_root)
            append_log(log_path, row)
            counts[row["status"]] += 1
            log.info("%-11s http=%-4s bytes=%-7s entities=%-5s %sms %s", row["status"], row["http_status"],
                     row["bytes"], row["entity_count"], row["duration_ms"], row["error"])
            if row["status"] == "fatal":
                log.error("Stopping: retrying will not fix this (check the key and URL in .env).")
                return 2
            if once:
                break
            # Fixed-rate schedule: next slot is start + k * interval; skip slots we already missed
            slot += 1
            now = time.monotonic()
            next_t = start + slot * interval
            if now > next_t:
                missed = int((now - next_t) // interval) + 1
                counts["skipped_slots"] += missed
                slot += missed
                next_t = start + slot * interval
                log.warning("Poll overran; skipped %d slot(s)", missed)
            if next_t >= deadline:
                break
            time.sleep(next_t - now)
    except KeyboardInterrupt:
        log.info("Stopped by user.")
    finally:
        session.close()
        log.info("Summary: %s | log: %s", counts, log_path)
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Poll the Delhi GTFS-RT feed and land raw snapshots.")
    p.add_argument("--minutes", type=float, default=120, help="how long to run (default 120)")
    p.add_argument("--interval", type=int, default=60, help="seconds between polls (default 60, minimum 30)")
    p.add_argument("--once", action="store_true", help="poll once and exit (smoke test)")
    a = p.parse_args(argv)
    if a.interval < 30:
        p.error("--interval must be at least 30 s, to respect the provider's API")
    if a.minutes <= 0:
        p.error("--minutes must be positive")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                        datefmt="%H:%M:%S")
    root = find_repo_root(Path(__file__).resolve().parent)
    url, key = load_config(root)
    return run(url, key, root / "data" / "raw" / "rt_snapshots", a.minutes, a.interval, a.once)

if __name__ == "__main__":
    sys.exit(main())