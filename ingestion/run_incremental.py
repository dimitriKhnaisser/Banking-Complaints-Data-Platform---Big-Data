"""Collect one incremental window, upload it, then publish the high-water mark."""
import argparse
import os
import sys
from datetime import date, datetime, timedelta, timezone

if __package__:
    from . import incremental_api, upload_raw
else:  # Support the documented `python ingestion\run_incremental.py` command.
    import incremental_api
    import upload_raw


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", help="Inclusive YYYY-MM-DD; required for the first run")
    parser.add_argument("--end-date", default=datetime.now(timezone.utc).date().isoformat(),
                        help="Inclusive YYYY-MM-DD (default: today UTC)")
    parser.add_argument("--overlap-days", type=int, default=0,
                        help="Replay this many days before the saved date (default: 0; the saved date is included)")
    parser.add_argument("--page-size", type=int, default=incremental_api.DEFAULT_PAGE_SIZE)
    parser.add_argument("--force", action="store_true", help="Replace existing MinIO objects with different checksums")
    args = parser.parse_args(argv)
    try:
        end_date = date.fromisoformat(args.end_date)
        # Silo is the shared checkpoint source. Restore it before selecting the
        # next date window; if it is unavailable, fail before calling CFPB.
        upload_raw.download_high_water_mark()
        mark = incremental_api.load_high_water_mark()
        if args.start_date:
            start_date = date.fromisoformat(args.start_date)
        elif mark:
            start_date = mark - timedelta(days=args.overlap_days)
        else:
            raise ValueError("First run requires --start-date")

        try:
            manifest, run_dir = incremental_api.collect(
                start_date, end_date, args.overlap_days, args.page_size, advance_watermark=False
            )
        except Exception as exc:
            # Preserve the failure manifest and any raw pages in Silo, but never
            # advance the checkpoint for an incomplete collection.
            failure_dir = getattr(exc, "run_dir", None)
            failed_run_id = getattr(exc, "run_id", None)
            failed_ingest_date = getattr(exc, "ingest_date", None)
            if failure_dir and failed_run_id and failed_ingest_date:
                try:
                    upload_raw.upload_incremental_run(failed_ingest_date, failed_run_id)
                    print(f"Uploaded failed-run diagnostics for {failed_run_id}", file=sys.stderr)
                except Exception as upload_error:
                    print(f"Could not upload failed-run diagnostics: {upload_error}", file=sys.stderr)
            raise
        print(f"Collected run {manifest['run_id']} to {run_dir}")
        # Publish the complete raw run first; only then mark its end date as successful.
        upload_raw.upload_incremental_run(manifest["ingest_date"], manifest["run_id"], force=args.force)
        state_path = incremental_api.STATE_PATH
        candidate_path = state_path.with_name("high_water_mark.candidate.json")
        candidate_state = incremental_api.build_high_water_mark(
            manifest, run_dir, args.overlap_days
        )
        try:
            incremental_api.write_json_atomic(candidate_path, candidate_state)
            # Publish shared state before replacing local state. If this upload
            # fails, the local checkpoint remains unchanged and the run is safe to replay.
            upload_raw.upload_high_water_mark(force=True, path=candidate_path)
            os.replace(candidate_path, state_path)
        finally:
            candidate_path.unlink(missing_ok=True)
        print(f"Uploaded raw run and high-water mark ({state_path})")
    except Exception as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
