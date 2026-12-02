"""Run the incremental API collection every 24 hours.

Each run calls run_incremental, the same code as a manual run. If a run fails, the
high-water mark does not move, so the next run tries the same dates again. The scheduler
keeps running and logs every run in data/raw/cfpb/api/scheduler_log.jsonl.

First run (no high-water mark yet):
    python -m ingestion.scheduler --start-date 2026-11-20
One run only:
    python -m ingestion.scheduler --once

Settings can also be set in .env: INGEST_INTERVAL_HOURS, INGEST_OVERLAP_DAYS, INGEST_START_DATE.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

if __package__:
    from . import incremental_api, run_incremental, upload_raw
else:  # Support `python ingestion\scheduler.py`.
    import incremental_api
    import run_incremental
    import upload_raw

LOG_PATH = incremental_api.ROOT / "scheduler_log.jsonl"


def utc_now():
    return datetime.now(timezone.utc)


def current_mark():
    """Restore the shared checkpoint from Silo if possible, then read the local one."""
    try:
        upload_raw.download_high_water_mark()
    except Exception as exc:  # Silo unavailable: the runner will report it properly.
        print(f"Could not restore the high-water mark from Silo: {exc}", file=sys.stderr)
    mark = incremental_api.load_high_water_mark()
    return mark.isoformat() if mark else None


def append_log(entry, path=LOG_PATH):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(entry) + "\n")


def run_cycle(start_date=None, overlap_days=1, runner=run_incremental.main, log_path=LOG_PATH):
    """Run one collection; return the log entry. Never raises for a failed collection."""
    started_at = utc_now()
    mark_before = current_mark()
    argv = ["--overlap-days", str(overlap_days)]
    if mark_before is None:
        if not start_date:
            entry = {
                "started_at_utc": started_at.isoformat(),
                "completed_at_utc": utc_now().isoformat(),
                "argv": argv,
                "outcome": "skipped",
                "error": "No high-water mark exists yet; set --start-date or INGEST_START_DATE for the first run",
                "high_water_mark_before": None,
                "high_water_mark_after": None,
            }
            append_log(entry, log_path)
            return entry
        argv += ["--start-date", start_date]

    outcome, error = "success", None
    try:
        runner(argv)
    except SystemExit as exc:  # run_incremental reports failures with sys.exit(message)
        if exc.code not in (None, 0):
            outcome, error = "failed", str(exc.code)
    except Exception as exc:
        outcome, error = "failed", f"{exc.__class__.__name__}: {exc}"

    mark_after = incremental_api.load_high_water_mark()
    entry = {
        "started_at_utc": started_at.isoformat(),
        "completed_at_utc": utc_now().isoformat(),
        "argv": argv,
        "outcome": outcome,
        "error": error,
        "high_water_mark_before": mark_before,
        "high_water_mark_after": mark_after.isoformat() if mark_after else None,
    }
    append_log(entry, log_path)
    return entry


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--interval-hours", type=float,
                        default=float(os.getenv("INGEST_INTERVAL_HOURS", "24")),
                        help="Hours between cycles (default 24, or INGEST_INTERVAL_HOURS)")
    parser.add_argument("--overlap-days", type=int,
                        default=int(os.getenv("INGEST_OVERLAP_DAYS", "1")),
                        help="Days replayed before the high-water mark to catch late records (default 1)")
    parser.add_argument("--start-date", default=os.getenv("INGEST_START_DATE") or None,
                        help="First-run start date, YYYY-MM-DD; ignored once a high-water mark exists")
    parser.add_argument("--once", action="store_true", help="Run one cycle and exit")
    args = parser.parse_args(argv)
    if args.interval_hours <= 0:
        parser.error("--interval-hours must be positive")

    while True:
        entry = run_cycle(args.start_date, args.overlap_days)
        print(json.dumps(entry), flush=True)
        if args.once:
            return 0 if entry["outcome"] == "success" else 1
        next_run = utc_now() + timedelta(hours=args.interval_hours)
        print(f"Next collection at {next_run.isoformat()}", flush=True)
        time.sleep(args.interval_hours * 3600)


if __name__ == "__main__":
    sys.exit(main())
