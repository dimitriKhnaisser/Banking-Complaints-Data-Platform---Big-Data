"""Curate CFPB historical CSV and incremental API observations with Spark."""
import argparse
import glob
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.client import Config
from dotenv import load_dotenv
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType


API_SCHEMA = StructType([
    StructField("hits", StructType([
        StructField("hits", ArrayType(StructType([
            StructField("_source", StructType([
                StructField("complaint_id", StringType(), True),
                StructField("date_received", StringType(), True),
                StructField("product", StringType(), True),
                StructField("sub_product", StringType(), True),
                StructField("issue", StringType(), True),
                StructField("sub_issue", StringType(), True),
                StructField("company", StringType(), True),
                StructField("state", StringType(), True),
                StructField("zip_code", StringType(), True),
                StructField("tags", StringType(), True),
                StructField("consumer_consent_provided", StringType(), True),
                StructField("submitted_via", StringType(), True),
                StructField("date_sent_to_company", StringType(), True),
                StructField("company_response_to_consumer", StringType(), True),
                StructField("company_response", StringType(), True),
                StructField("timely_response", StringType(), True),
                StructField("timely", StringType(), True),
                StructField("consumer_disputed", StringType(), True),
                StructField("consumer_complaint_narrative", StringType(), True),
                StructField("company_public_response", StringType(), True),
            ]), True),
        ])), True),
    ]), True),
])

ALIASES = {
    "date_received": {"date_received", "date_received_"},
    "product": {"product"},
    "sub_product": {"sub_product"},
    "issue": {"issue"},
    "sub_issue": {"sub_issue"},
    "company": {"company"},
    "state": {"state"},
    "zip_code": {"zip_code", "zip"},
    "tags": {"tags"},
    "consumer_consent_provided": {"consumer_consent_provided", "consumer_consent_provided_"},
    "submitted_via": {"submitted_via"},
    "date_sent_to_company": {"date_sent_to_company"},
    "company_response_to_consumer": {"company_response_to_consumer"},
    "timely_response": {"timely_response"},
    "consumer_disputed": {"consumer_disputed"},
    "consumer_complaint_narrative": {"consumer_complaint_narrative"},
    "company_public_response": {"company_public_response"},
    "complaint_id": {"complaint_id"},
}
CANONICAL_FIELDS = tuple(ALIASES)
MISSING_VALUES = ("", "na", "n/a", "null", "none")
REQUIRED_FIELDS = ("complaint_id", "date_received", "product", "issue")
STATE_CODES = tuple("AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC AS GU MP PR VI AA AE AP".split())
YES_NO_FIELDS = ("timely_response", "consumer_disputed")


def _column_name(name):
    return re.sub(r"_+", "_", re.sub(r"[^a-z0-9]+", "_", name.strip().lower())).strip("_")


def _canonicalize(frame):
    alias_to_name = {alias: name for name, aliases in ALIASES.items() for alias in aliases}
    for existing in frame.columns:
        canonical = alias_to_name.get(_column_name(existing))
        if canonical and canonical != existing:
            frame = frame.withColumnRenamed(existing, canonical)
    for name in CANONICAL_FIELDS:
        if name not in frame.columns:
            frame = frame.withColumn(name, F.lit(None).cast(StringType()))
    return frame


def _validate_columns(columns, source_name):
    alias_to_name = {alias: name for name, aliases in ALIASES.items() for alias in aliases}
    available = {alias_to_name.get(_column_name(name)) for name in columns}
    missing = set(REQUIRED_FIELDS) - available
    if missing:
        raise ValueError(f"{source_name} is missing required columns: {', '.join(sorted(missing))}")


def _expanded_paths(patterns):
    if isinstance(patterns, str):
        patterns = [patterns]
    return sorted({path for pattern in patterns for path in glob.glob(pattern, recursive=True)})


def _run_manifest(api_file):
    manifest_path = Path(api_file).parent / "manifest.json"
    if not manifest_path.exists():
        return None
    try:
        return json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"outcome": "unreadable"}


def _successful_api_files(api_files):
    """Drop pages from API runs whose manifest records a failure.

    Failed runs are kept in raw storage as diagnostics, but their pages may be incomplete, so they
    are not processed; the next successful run covers the same window. Pages without a manifest
    (for example a hand-made test fixture) are kept.
    """
    kept, skipped = [], []
    for api_file in api_files:
        manifest = _run_manifest(api_file)
        (skipped if manifest is not None and manifest.get("outcome") != "success" else kept).append(api_file)
    if skipped:
        runs = sorted({Path(path).parent.name for path in skipped})
        print(f"Skipping {len(skipped)} page(s) from {len(runs)} failed API run(s): {', '.join(runs)}")
    return kept


def _api_run_times(api_files):
    run_times = {}
    for api_file in api_files:
        match = re.search(r"run_id=([^/\\]+)", api_file)
        if not match:
            continue
        run_id = match.group(1)
        manifest_path = Path(api_file).parent / "manifest.json"
        if not manifest_path.exists():
            continue
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if manifest.get("outcome") == "success" and manifest.get("run_id") == run_id:
            run_times[run_id] = manifest.get("completed_at_utc", "")
    return run_times


def read_sources(spark, historical_paths, api_paths):
    """Read raw inputs, extracting API _source records without altering raw files."""
    historical_files = _expanded_paths(historical_paths)
    api_files = _successful_api_files(_expanded_paths(api_paths))
    if not historical_files and not api_files:
        raise FileNotFoundError("No historical CSV or incremental API page matched the input paths")

    frames = []
    if historical_files:
        historical = (spark.read.option("header", True).option("inferSchema", False)
                      .option("mode", "PERMISSIVE").option("multiLine", True)
                      .option("escape", '"').csv(historical_files))
        _validate_columns(historical.columns, "Historical CSV")
        historical = _canonicalize(historical).withColumn("source_file", F.input_file_name())
        historical = historical.withColumn("source_type", F.lit("historical"))
        historical = historical.withColumn("source_run_id", F.lit(None).cast(StringType()))
        historical = historical.withColumn(
            "ingest_date", F.regexp_extract("source_file", r"ingest_date=([^/]+)", 1)
        )
        historical = historical.withColumn("run_completed_at", F.lit(None).cast(StringType()))
        frames.append(historical)
    if api_files:
        api = (spark.read.option("multiLine", True).schema(API_SCHEMA)
               .json(api_files))
        api = api.withColumn("source_file", F.input_file_name())
        api = api.select(F.explode("hits.hits").alias("hit"), "source_file")
        api = api.select("hit._source.*", "source_file")
        api = (api.withColumn("company_response_to_consumer", F.coalesce(
            F.col("company_response_to_consumer"), F.col("company_response")))
               .withColumn("timely_response", F.coalesce(
                   F.col("timely_response"), F.col("timely")))
               .drop("company_response", "timely"))
        api = _canonicalize(api).withColumn("source_type", F.lit("incremental_api"))
        for field in CANONICAL_FIELDS:
            api = api.withColumn(field, F.col(field).cast(StringType()))
        api = api.withColumn("run_id", F.regexp_extract("source_file", r"run_id=([^/]+)", 1))
        api = api.withColumn("source_run_id", F.col("run_id"))
        api = api.withColumn(
            "ingest_date", F.regexp_extract("source_file", r"ingest_date=([^/]+)", 1)
        )
        run_times = _api_run_times(api_files)
        completed_at = F.lit(None).cast(StringType())
        for run_id, timestamp in run_times.items():
            completed_at = F.when(F.col("run_id") == run_id, F.lit(timestamp)).otherwise(completed_at)
        api = api.withColumn("run_completed_at", completed_at).drop("run_id")
        frames.append(api)

    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    return combined


def _clean_text(column):
    trimmed = F.regexp_replace(F.trim(column.cast("string")), r"\s+", " ")
    return F.when(F.lower(trimmed).isin(*MISSING_VALUES), F.lit(None).cast(StringType())).otherwise(trimmed)


def _parse_date(column):
    # API dates can include a UTC timestamp; retain the date component without
    # changing it through the Spark session's local timezone.
    value = F.when(
        column.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$"),
        F.substring(column, 1, 10),
    ).otherwise(column)
    return F.coalesce(
        F.to_date(value, "yyyy-MM-dd"),
        F.to_date(value, "M/d/yyyy"),
        F.to_date(value, "MM/dd/yyyy"),
    )


def _normalized_label(column):
    return F.lower(_clean_text(column))


def _quality_summary(frame, input_count, rejected_count, filtered_count,
                     duplicate_rows, duplicate_ids, conflict_ids, retained_count,
                     invalid_received_count, missing_received_count,
                     invalid_sent_count, missing_sent_count, negative_interval_count,
                     missing_id_count, invalid_id_count, product_filter):
    completeness = frame.agg(*[
        F.sum(F.when(F.col(field).isNotNull(), 1).otherwise(0)).alias(field)
        for field in CANONICAL_FIELDS
    ]).first().asDict()
    fields = {
        name: {
            "present": int(completeness.get(name) or 0),
            "missing": retained_count - int(completeness.get(name) or 0),
            "completeness": (float(completeness.get(name) or 0) / retained_count) if retained_count else 0.0,
        }
        for name in CANONICAL_FIELDS
    }
    max_received = frame.agg(F.max("date_received").alias("latest")).first()["latest"]
    freshness_lag = (datetime.now(timezone.utc).date() - max_received).days if max_received else None
    retained_duplicate_ids = (frame.groupBy("complaint_id").count()
                              .filter(F.col("count") > 1).count())
    total_reconciled = rejected_count + filtered_count + duplicate_rows + retained_count
    failures = []
    warnings = []
    if retained_duplicate_ids:
        failures.append("curated_complaint_ids_not_unique")
    if input_count and rejected_count / input_count > 0.05:
        failures.append("rejected_rate_exceeds_5_percent")
    if total_reconciled != input_count:
        failures.append("input_reconciliation_mismatch")
    if any(fields[name]["completeness"] < 0.8 for name in REQUIRED_FIELDS):
        warnings.append("required_field_completeness_below_80_percent")
    suspicious_count = frame.filter(F.col("suspicious_reason") != "").count()
    if suspicious_count:
        warnings.append("suspicious_records_present")
    if freshness_lag is not None and freshness_lag > 7:
        warnings.append("latest_complaint_is_older_than_7_days")
    invalid_values = {}
    for name, valid in [("state", STATE_CODES)] + [(name, ("Yes", "No")) for name in YES_NO_FIELDS]:
        invalid = frame.filter(F.col(name).isNotNull() & ~F.col(name).isin(*valid))
        examples = invalid.groupBy(name).count().orderBy(F.desc("count"), F.asc(name)).limit(10).collect()
        invalid_values[name] = {
            "count": invalid.count(),
            "examples": [{"value": row[name], "count": row["count"]} for row in examples],
        }
    category_examples = (frame.groupBy("product_source", "sub_product_source", "issue_source", "sub_issue")
                         .count().orderBy(F.desc("count")).limit(20).collect())
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_count": input_count,
        "rejected_count": rejected_count,
        "filtered_out_count": filtered_count,
        "eligible_before_deduplication_count": retained_count + duplicate_rows,
        "duplicate_row_count": duplicate_rows,
        "duplicate_complaint_id_count": duplicate_ids,
        "conflicting_complaint_id_count": conflict_ids,
        "retained_count": retained_count,
        "retained_duplicate_complaint_id_count": retained_duplicate_ids,
        "retained_ids_unique": retained_duplicate_ids == 0,
        "reconciliation": {
            "expected_input_count": input_count,
            "accounted_for_count": total_reconciled,
            "matches": total_reconciled == input_count,
        },
        "field_completeness": fields,
        "date_validity": {
            "missing_complaint_id_count": missing_id_count,
            "invalid_complaint_id_count": invalid_id_count,
            "invalid_date_received_count": invalid_received_count,
            "missing_date_received_count": missing_received_count,
            "invalid_date_sent_to_company_count": invalid_sent_count,
            "missing_date_sent_to_company_count": missing_sent_count,
            "negative_referral_interval_count": negative_interval_count,
        },
        "categorical_validity": invalid_values,
        "category_consistency": {
            "distinct_product_labels": frame.select("product").distinct().count(),
            "distinct_sub_product_labels": frame.select("sub_product").distinct().count(),
            "distinct_issue_labels": frame.select("issue").distinct().count(),
            "non_selected_product_retained_count": frame.filter(
                F.lower("product") != product_filter.strip().lower()).count(),
            "source_combination_examples": [row.asDict() for row in category_examples],
        },
        "freshness": {"latest_date_received": str(max_received) if max_received else None,
                      "lag_days": freshness_lag},
        "thresholds": {
            "failure": {"maximum_rejected_rate": 0.05, "retained_duplicate_ids": 0},
            "warning": {"minimum_required_field_completeness": 0.8, "maximum_freshness_lag_days": 7},
        },
        "failures": failures,
        "warnings": warnings,
        "status": "fail" if failures else ("warning" if warnings else "pass"),
    }


def curate(raw, product_filter="Student loan", sub_product_filters=None,
           issue_filters=None):
    """Clean, filter, validate, deduplicate and derive complaint-level records."""
    frame = _canonicalize(raw)
    source_columns = set(frame.columns)
    for field in ("product", "sub_product", "issue"):
        frame = frame.withColumn(f"{field}_source", F.col(field).cast(StringType()))
    frame = frame.withColumn("date_received_source", F.col("date_received").cast(StringType()))
    frame = frame.withColumn("date_sent_to_company_source", F.col("date_sent_to_company").cast(StringType()))
    for field in CANONICAL_FIELDS:
        frame = frame.withColumn(field, _clean_text(F.col(field)))
    frame = frame.withColumn("state", F.upper(F.col("state")))
    for field in YES_NO_FIELDS:
        frame = frame.withColumn(field, F.when(F.lower(F.col(field)) == "yes", "Yes")
                                 .when(F.lower(F.col(field)) == "no", "No")
                                 .otherwise(F.col(field)))
    frame = frame.withColumn("product", _normalized_label(F.col("product_source")))
    for field in ("sub_product", "issue"):
        frame = frame.withColumn(field, _clean_text(F.col(f"{field}_source")))
    frame = frame.withColumn("complaint_id", F.col("complaint_id").cast(StringType()))
    frame = frame.withColumn("date_received", _parse_date(F.col("date_received_source")))
    frame = frame.withColumn("date_sent_to_company", _parse_date(F.col("date_sent_to_company_source")))
    received_missing = _clean_text(F.col("date_received_source")).isNull()
    sent_missing = _clean_text(F.col("date_sent_to_company_source")).isNull()

    has_id = F.col("complaint_id").isNotNull() & (F.trim("complaint_id") != "")
    valid_id = F.col("complaint_id").rlike(r"^[0-9]+$")
    invalid_received = F.col("date_received").isNull()
    frame = frame.withColumn(
        "rejection_reason",
        F.concat_ws(";", F.filter(F.array(
            F.when(~has_id, F.lit("missing_complaint_id")),
            F.when(has_id & ~valid_id, F.lit("invalid_complaint_id")),
            F.when(invalid_received, F.lit("missing_or_invalid_date_received")),
        ), lambda reason: reason.isNotNull())),
    )
    rejected = frame.filter(F.col("rejection_reason") != "")
    valid = frame.filter(F.col("rejection_reason") == "")

    product_match = F.lower(F.col("product")) == product_filter.strip().lower()
    if sub_product_filters:
        product_match = product_match & F.lower(F.col("sub_product")).isin(
            *[value.strip().lower() for value in sub_product_filters])
    if issue_filters:
        product_match = product_match & F.lower(F.col("issue")).isin(
            *[value.strip().lower() for value in issue_filters])
    product_match = F.coalesce(product_match, F.lit(False))
    filtered_count = valid.filter(~product_match).count()
    eligible = valid.filter(product_match)

    payload_columns = [name for name in CANONICAL_FIELDS if name in eligible.columns]
    payload = F.to_json(F.struct(*[F.col(name) for name in payload_columns]))
    conflicts = (eligible.groupBy("complaint_id")
                 .agg(F.countDistinct(payload).alias("versions"))
                 .filter(F.col("versions") > 1).count())
    duplicate_ids = (eligible.groupBy("complaint_id").count()
                     .filter(F.col("count") > 1).count())
    eligible_count = eligible.count()
    duplicate_rows = eligible_count - eligible.select("complaint_id").distinct().count()

    if "source_type" not in source_columns:
        eligible = eligible.withColumn("source_type", F.lit("unknown"))
    if "source_file" not in source_columns:
        eligible = eligible.withColumn("source_file", F.lit(None).cast(StringType()))
    if "run_completed_at" not in source_columns:
        eligible = eligible.withColumn("run_completed_at", F.lit(None).cast(StringType()))
    eligible = eligible.withColumn(
        "_source_priority", F.when(F.col("source_type") == "incremental_api", 1).otherwise(0)
    )
    eligible = eligible.withColumn("_payload", payload)
    ordering = Window.partitionBy("complaint_id").orderBy(
        F.col("_source_priority").desc(), F.col("run_completed_at").desc_nulls_last(),
        F.col("source_file").desc_nulls_last(), F.col("_payload").desc(),
    )
    curated = eligible.withColumn("_rank", F.row_number().over(ordering)).filter(F.col("_rank") == 1)
    curated = curated.drop("_rank", "_source_priority", "_payload")

    curated = (curated
        .withColumn("year", F.year("date_received"))
        .withColumn("month", F.month("date_received"))
        .withColumn("year_month", F.date_format("date_received", "yyyy-MM"))
        .withColumn("days_to_company", F.datediff("date_sent_to_company", "date_received"))
        .withColumn("negative_referral_interval", F.col("days_to_company") < 0)
        .withColumn("missing_date_sent_to_company", F.col("date_sent_to_company").isNull())
        .withColumn("suspicious_reason", F.concat_ws(";", F.filter(F.array(
            F.when(F.col("date_sent_to_company_source").isNotNull() &
                     ~sent_missing &
                   F.col("date_sent_to_company").isNull(), F.lit("invalid_date_sent_to_company")),
            F.when(F.col("days_to_company") < 0, F.lit("negative_referral_interval")),
            F.when(F.col("state").isNotNull() & ~F.col("state").isin(*STATE_CODES), F.lit("invalid_state")),
            *[F.when(F.col(name).isNotNull() & ~F.col(name).isin("Yes", "No"),
                     F.lit(f"invalid_{name}")) for name in YES_NO_FIELDS],
        ), lambda reason: reason.isNotNull()))))

    # Keep rejected and suspicious rows visible to downstream reviewers.
    suspicious = curated.filter(F.col("suspicious_reason") != "")
    quarantine = rejected.withColumn("record_status", F.lit("rejected")).withColumn(
        "suspicious_reason", F.lit("")
    ).unionByName(suspicious.withColumn("record_status", F.lit("suspicious")), allowMissingColumns=True)

    input_count = frame.count()
    rejected_count = rejected.count()
    retained_count = curated.count()
    invalid_received_count = frame.filter(F.col("date_received").isNull() & ~received_missing).count()
    missing_received_count = frame.filter(received_missing).count()
    invalid_sent_count = frame.filter(F.col("date_sent_to_company").isNull() & ~sent_missing).count()
    missing_sent_count = frame.filter(sent_missing).count()
    negative_interval_count = curated.filter(F.col("days_to_company") < 0).count()
    report_frame = curated
    missing_id_count = frame.filter(
        F.col("complaint_id").isNull() | (F.trim("complaint_id") == "")
    ).count()
    invalid_id_count = frame.filter(
        F.col("complaint_id").isNotNull() & (F.trim("complaint_id") != "") & ~valid_id
    ).count()
    report = _quality_summary(report_frame, input_count, rejected_count, filtered_count,
                              duplicate_rows, duplicate_ids, conflicts, retained_count,
                              invalid_received_count, missing_received_count,
                              invalid_sent_count, missing_sent_count, negative_interval_count,
                              missing_id_count, invalid_id_count, product_filter)
    return curated, quarantine, report


def new_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def save_quality_report(report, output_dir, quality_dir):
    """Write the latest report next to the outputs and keep a copy per run.

    ``<output_dir>/quality_report.json`` is the latest run (read by the MongoDB loader);
    ``<quality_dir>/run_id=<id>/quality_report.json`` keeps every run's report for comparison.
    """
    text = json.dumps(report, indent=2) + "\n"
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    (output / "quality_report.json").write_text(text, encoding="utf-8")
    history = Path(quality_dir) / f"run_id={report['run_id']}"
    history.mkdir(parents=True, exist_ok=True)
    (history / "quality_report.json").write_text(text, encoding="utf-8")
    return history / "quality_report.json"


def run(spark, historical_paths, api_paths, output_dir, product_filter="Student loan",
        sub_product_filters=None, issue_filters=None, run_id=None, quality_dir="data/quality"):
    raw = read_sources(spark, historical_paths, api_paths)
    curated, quarantine, report = curate(raw, product_filter, sub_product_filters, issue_filters)
    report = {"run_id": run_id or new_run_id(), **report}
    manifest_times = []
    for path in _expanded_paths(historical_paths) + _expanded_paths(api_paths):
        manifest = Path(path).parent / "manifest.json"
        try:
            metadata = json.loads(manifest.read_text(encoding="utf-8"))
            if metadata.get("outcome") == "success":
                timestamp = metadata.get("completed_at_utc") or metadata.get("manifest_created_at_utc")
                if timestamp:
                    manifest_times.append(timestamp)
        except (OSError, json.JSONDecodeError):
            pass
    report["freshness"]["latest_successful_ingestion_utc"] = max(manifest_times, default=None)
    report["freshness"]["serving_refresh_utc"] = None  # Part 3 owns serving refreshes.
    output = Path(output_dir)
    curated.write.mode("overwrite").parquet(str(output / "curated"))
    quarantine.write.mode("overwrite").parquet(str(output / "quarantine"))
    aggregates = (curated.groupBy("year_month", "product", "sub_product", "issue", "state")
                  .agg(F.countDistinct("complaint_id").alias("complaint_count")))
    aggregates.write.mode("overwrite").parquet(str(output / "aggregates"))
    save_quality_report(report, output, quality_dir)
    return report


def run_from_minio(spark, output_dir, product_filter="Student loan",
                   sub_product_filters=None, issue_filters=None,
                   endpoint=None, bucket=None, prefix="cfpb", run_id=None, quality_dir="data/quality"):
    """Stage Part 1's raw CSV and API page objects locally, then process them."""
    load_dotenv()
    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError("Set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD in .env before reading MinIO")
    client = boto3.client(
        "s3",
        endpoint_url=endpoint or os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    bucket = bucket or os.getenv("S3_BUCKET", "raw")
    with tempfile.TemporaryDirectory(prefix="cfpb-spark-raw-") as temp_dir:
        root = Path(temp_dir)
        paginator = client.get_paginator("list_objects_v2")
        downloaded = []
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{prefix}/"):
            for item in page.get("Contents", []):
                key = item["Key"]
                is_csv = key.startswith(f"{prefix}/full_load/") and key.endswith("/complaints.csv")
                is_historical_manifest = (key.startswith(f"{prefix}/full_load/") and
                                          key.endswith("/manifest.json"))
                is_api_page = (key.startswith(f"{prefix}/api/") and
                               re.search(r"response_\d+\.json$", key) is not None)
                is_api_manifest = (key.startswith(f"{prefix}/api/") and
                                   key.endswith("/manifest.json"))
                if not (is_csv or is_historical_manifest or is_api_page or is_api_manifest):
                    continue
                destination = root / Path(key)
                destination.parent.mkdir(parents=True, exist_ok=True)
                client.download_file(bucket, key, str(destination))
                downloaded.append((key, destination))
        historical = [str(path) for key, path in downloaded if key.endswith("/complaints.csv")]
        api = [str(path) for key, path in downloaded if re.search(r"response_\d+\.json$", key)]
        if not historical and not api:
            raise FileNotFoundError(f"No raw CSV or API pages found in s3://{bucket}/{prefix}/")
        return run(spark, historical, api, output_dir, product_filter,
                   sub_product_filters, issue_filters, run_id, quality_dir)


def publish_outputs(output_dir, endpoint=None, bucket=None, prefix="cfpb/processing", run_id=None,
                    quality_prefix="cfpb/quality"):
    """Upload a versioned copy of the outputs to S3-compatible storage, plus the run's quality
    report under ``<quality_prefix>/run_id=<id>/quality_report.json``."""
    load_dotenv()
    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError("Set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD before publishing")
    client = boto3.client(
        "s3", endpoint_url=endpoint or os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=access_key, aws_secret_access_key=secret_key,
        region_name="us-east-1", config=Config(s3={"addressing_style": "path"}),
    )
    bucket = bucket or os.getenv("S3_BUCKET", "raw")
    run_id = run_id or new_run_id()
    destination = f"{prefix.strip('/')}/run_id={run_id}"
    root = Path(output_dir)
    for path in sorted(root.rglob("*")):
        if path.is_file() and not path.name.startswith((".", "_")):
            client.upload_file(str(path), bucket, f"{destination}/{path.relative_to(root).as_posix()}")
    report = root / "quality_report.json"
    if report.exists():
        client.upload_file(str(report), bucket,
                           f"{quality_prefix.strip('/')}/run_id={run_id}/quality_report.json")
    return f"s3://{bucket}/{destination}/"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--historical", action="append")
    parser.add_argument("--api", action="append")
    parser.add_argument("--output", default="data/curated/cfpb")
    parser.add_argument("--source", choices=("local", "minio"), default="local")
    parser.add_argument("--bucket")
    parser.add_argument("--endpoint")
    parser.add_argument("--prefix", default="cfpb")
    parser.add_argument("--product", default="Student loan")
    parser.add_argument("--sub-product", action="append")
    parser.add_argument("--issue", action="append")
    parser.add_argument("--publish", action="store_true", help="Upload outputs to a versioned Silo/MinIO prefix")
    parser.add_argument("--quality-dir", default="data/quality",
                        help="Folder that keeps one quality report per run (default data/quality)")
    args = parser.parse_args(argv)
    historical = args.historical or ["data/raw/cfpb/full_load/ingest_date=*/complaints.csv"]
    api = args.api or ["data/raw/cfpb/api/ingest_date=*/run_id=*/response_*.json"]
    run_id = new_run_id()
    spark = (SparkSession.builder.appName("cfpb-complaint-curation")
             .getOrCreate())
    try:
        if args.source == "minio":
            report = run_from_minio(spark, args.output, args.product,
                                    args.sub_product, args.issue,
                                    args.endpoint, args.bucket, args.prefix, run_id, args.quality_dir)
        else:
            report = run(spark, historical, api, args.output, args.product,
                         args.sub_product, args.issue, run_id, args.quality_dir)
        print(json.dumps(report, indent=2))
        print(f"Quality report kept at {Path(args.quality_dir) / f'run_id={run_id}' / 'quality_report.json'}")
        if args.publish:
            print("Published outputs:", publish_outputs(args.output, args.endpoint, args.bucket, run_id=run_id))
        if report["status"] == "fail":
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
