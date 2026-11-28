"""Read Part 2's published Spark output from Silo (MinIO).

Part 2 (``processing.curate --publish``) uploads each run to
``<bucket>/cfpb/processing/run_id=<UTC timestamp>/`` with ``curated/``, ``aggregates/``,
``quarantine/`` and ``quality_report.json``. This module finds a run (the latest by default),
downloads its ``curated/`` files and ``quality_report.json`` into a temporary folder, and returns
that folder so ``database.load`` can read it exactly like a local Part 2 output folder.
"""
import re
import tempfile
from pathlib import Path

from database.config import get_s3_client, s3_bucket

DEFAULT_PREFIX = "cfpb/processing"
RUN_PATTERN = re.compile(r"run_id=([^/]+)/")


def list_objects(client, bucket, prefix):
    keys, token = [], None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        page = client.list_objects_v2(**kwargs)
        keys.extend(item["Key"] for item in page.get("Contents", []))
        if not page.get("IsTruncated"):
            return keys
        token = page.get("NextContinuationToken")


def list_runs(client, bucket, prefix=DEFAULT_PREFIX):
    """Return published run IDs that contain a quality report, oldest first.
    Run IDs are UTC timestamps, so text order is time order."""
    runs = set()
    for key in list_objects(client, bucket, prefix.strip("/") + "/"):
        match = RUN_PATTERN.search(key)
        if match and key.endswith("/quality_report.json"):
            runs.add(match.group(1))
    return sorted(runs)


def download_run(client=None, bucket=None, prefix=DEFAULT_PREFIX, run_id=None, target_dir=None):
    """Download one published run (latest if run_id is None). Returns (local_folder, s3_uri, run_id)."""
    client = client or get_s3_client()
    bucket = s3_bucket(bucket)
    runs = list_runs(client, bucket, prefix)
    if not runs:
        raise FileNotFoundError(f"No published Part 2 run found under s3://{bucket}/{prefix}/ "
                                "(run Part 2 with --publish first)")
    if run_id is None:
        run_id = runs[-1]
    elif run_id not in runs:
        raise FileNotFoundError(f"Run {run_id} not found; available: {', '.join(runs[-5:])}")

    run_prefix = f"{prefix.strip('/')}/run_id={run_id}/"
    folder = Path(target_dir or tempfile.mkdtemp(prefix="database_silo_"))
    wanted = [key for key in list_objects(client, bucket, run_prefix)
              if key.endswith("quality_report.json") or "/curated/" in key]
    for key in wanted:
        relative = key[len(run_prefix):]
        destination = folder / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(bucket, key, str(destination))
    return folder, f"s3://{bucket}/{run_prefix}", run_id
