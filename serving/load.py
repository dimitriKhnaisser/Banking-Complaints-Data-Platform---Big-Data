"""Load Part 2's curated Parquet output into MongoDB.

Steps, in order:
1. Read ``quality_report.json`` next to the curated data. Stop if Spark marked the run as failed.
2. Read the curated Parquet in batches and upsert each complaint by Complaint ID (ReplaceOne,
   upsert=True), so reruns never create duplicates.
3. Remove complaints that are no longer in the curated snapshot (unless --no-prune), so MongoDB
   holds exactly the curated set.
4. Rebuild the aggregate collection and create indexes.
5. Reconcile counts: Spark retained_count = Parquet rows read = MongoDB documents = aggregate total.
6. Record the run (counts, checks, serving refresh time) in ``load_runs`` and a local JSON report.

Run:  python -m serving.load --curated data/curated/cfpb
Exit code 0 = loaded and reconciled, 2 = reconciliation or quality gate failed.
"""
import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds
from pymongo import ReplaceOne
from pymongo.errors import CollectionInvalid

from serving.aggregates import rebuild_stats
from serving.config import COMPLAINTS, LOAD_RUNS, get_db
from serving.indexes import ensure_indexes
from serving.schema import COMPLAINT_VALIDATOR, to_document

BATCH_SIZE = 5000


class LoadError(RuntimeError):
    """Raised when the input is not safe to load."""


def utc_now():
    return datetime.now(timezone.utc)


def read_quality_report(curated_dir):
    path = Path(curated_dir) / "quality_report.json"
    if not path.exists():
        raise LoadError(f"quality_report.json not found in {curated_dir}; run Part 2 first")
    return json.loads(path.read_text(encoding="utf-8"))


def iter_curated_rows(curated_dir, batch_size=BATCH_SIZE):
    path = Path(curated_dir) / "curated"
    if not path.exists():
        raise LoadError(f"Curated Parquet folder not found: {path}")
    dataset = ds.dataset(str(path), format="parquet")
    for batch in dataset.to_batches(batch_size=batch_size):
        yield batch.to_pylist()


def ensure_collection(db):
    """Create the complaint collection with its schema validator, or update the validator."""
    try:
        db.create_collection(COMPLAINTS, validator=COMPLAINT_VALIDATOR, validationLevel="moderate")
    except CollectionInvalid:
        db.command("collMod", COMPLAINTS, validator=COMPLAINT_VALIDATOR, validationLevel="moderate")


def upsert_batch(collection, docs):
    if not docs:
        return 0, 0, 0
    result = collection.bulk_write(
        [ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in docs], ordered=False
    )
    inserted = result.upserted_count
    updated = result.modified_count
    unchanged = result.matched_count - result.modified_count
    return inserted, updated, unchanged


def prune_missing(collection, loaded_ids, chunk=5000):
    """Delete documents whose Complaint ID is not in the curated snapshot just loaded."""
    stale = [doc["_id"] for doc in collection.find({}, {"_id": 1}) if doc["_id"] not in loaded_ids]
    removed = 0
    for start in range(0, len(stale), chunk):
        removed += collection.delete_many({"_id": {"$in": stale[start:start + chunk]}}).deleted_count
    return removed


def load(db, curated_dir, prune=True, allow_failed_quality=False, batch_size=BATCH_SIZE):
    """Run one load and return the run record (also stored in ``load_runs``)."""
    started_at = utc_now()
    run_id = started_at.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    report = read_quality_report(curated_dir)
    quality_status = report.get("status")
    if quality_status == "fail" and not allow_failed_quality:
        raise LoadError("Part 2 quality report status is 'fail'; fix the Spark run or pass "
                        "--allow-failed-quality to load it anyway for inspection")

    ensure_collection(db)
    collection = db[COMPLAINTS]
    seen_ids = set()
    rows_read = inserted = updated = unchanged = 0
    duplicate_ids_in_input = 0

    for rows in iter_curated_rows(curated_dir, batch_size):
        docs = []
        for row in rows:
            doc = to_document(row)
            rows_read += 1
            if doc["_id"] in seen_ids:
                duplicate_ids_in_input += 1
                continue
            seen_ids.add(doc["_id"])
            docs.append(doc)
        i, u, n = upsert_batch(collection, docs)
        inserted, updated, unchanged = inserted + i, updated + u, unchanged + n

    pruned = prune_missing(collection, seen_ids) if prune else 0
    ensure_indexes(db)
    aggregate_total = rebuild_stats(db)
    ensure_indexes(db)  # creates the aggregate indexes on the first run, after $out made the collection
    collection_count = collection.count_documents({})
    retained_count = report.get("retained_count")

    checks = {
        "spark_retained_equals_rows_read": retained_count == rows_read,
        "no_duplicate_ids_in_curated_input": duplicate_ids_in_input == 0,
        "mongodb_count_equals_curated_ids": (collection_count == len(seen_ids)) if prune
                                            else collection_count >= len(seen_ids),
        "aggregate_total_equals_mongodb_count": aggregate_total == collection_count,
    }
    finished_at = utc_now()
    record = {
        "_id": run_id,
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "serving_refresh_utc": finished_at,
        "curated_dir": str(Path(curated_dir)),
        "quality_report_generated_at_utc": report.get("generated_at_utc"),
        "quality_status": quality_status,
        "latest_date_received": (report.get("freshness") or {}).get("latest_date_received"),
        "counts": {
            "spark_retained_count": retained_count,
            "rows_read": rows_read,
            "duplicate_ids_in_input": duplicate_ids_in_input,
            "inserted": inserted,
            "updated": updated,
            "unchanged": unchanged,
            "pruned": pruned,
            "mongodb_count": collection_count,
            "aggregate_total": aggregate_total,
        },
        "pruning": prune,
        "checks": checks,
        "status": "pass" if all(checks.values()) else "fail",
    }
    db[LOAD_RUNS].insert_one(record)
    return record


def _json_default(value):
    return value.isoformat() if isinstance(value, datetime) else str(value)


def write_local_report(record, report_dir="data/serving/load_reports"):
    path = Path(report_dir)
    path.mkdir(parents=True, exist_ok=True)
    target = path / f"load_{record['run_id']}.json"
    target.write_text(json.dumps(record, indent=2, default=_json_default) + "\n", encoding="utf-8")
    return target


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--curated", default="data/curated/cfpb",
                        help="Part 2 output folder containing curated/ and quality_report.json")
    parser.add_argument("--db", help="Database name (default: MONGO_DB or 'cfpb')")
    parser.add_argument("--no-prune", action="store_true",
                        help="Keep complaints that are no longer in the curated snapshot")
    parser.add_argument("--allow-failed-quality", action="store_true",
                        help="Load even if Part 2's quality report status is 'fail'")
    parser.add_argument("--report-dir", default="data/serving/load_reports")
    args = parser.parse_args(argv)

    try:
        db = get_db(args.db)
        db.client.admin.command("ping")
        record = load(db, args.curated, prune=not args.no_prune,
                      allow_failed_quality=args.allow_failed_quality)
    except LoadError as exc:
        print(f"LOAD STOPPED: {exc}", file=sys.stderr)
        return 2
    path = write_local_report(record, args.report_dir)
    print(json.dumps({"run_id": record["run_id"], "status": record["status"],
                      "counts": record["counts"], "checks": record["checks"]},
                     indent=2, default=_json_default))
    print(f"Load report saved to {path}")
    return 0 if record["status"] == "pass" else 2


if __name__ == "__main__":
    sys.exit(main())
