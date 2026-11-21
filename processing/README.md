# CFPB Spark Processing

This component reads Part 1's raw CFPB CSV and API response objects, produces complaint-level Parquet, a dashboard aggregate Parquet dataset, a quarantine Parquet dataset, and `quality_report.json`. It does not modify or delete raw inputs and does not write to MongoDB.

## Input contract

- Local historical CSV: `data/raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv`.
- Local API pages: `data/raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=.../response_00001.json` and subsequent page files.
- MinIO historical CSV: bucket `raw`, key prefix `cfpb/full_load/ingest_date=.../complaints.csv`.
- MinIO API pages: bucket `raw`, key prefix `cfpb/api/ingest_date=.../run_id=.../response_*.json`.
- Historical CSV headers are normalized from CFPB's labels, but `complaint_id`, `date_received`, `product`, and `issue` must be present. All CSV columns are initially read as strings. API page JSON uses an explicit schema for the CFPB `hits.hits[*]._source` envelope.
- A successful API run's adjacent `manifest.json` supplies `completed_at_utc` for source precedence. Page paths and run IDs are retained as lineage columns. The MinIO reader downloads extracted CSVs, API response pages, and API manifests into temporary local staging; ZIP archives and `high_water_mark.json` are not treated as complaint records.

## Transformations and policies

String fields are trimmed, repeated whitespace is collapsed, product/sub-product/issue values are case-folded in standardized columns, and common empty/null spellings become null. The original product, sub-product, and issue labels are retained in `*_source` fields. Dates accept `YYYY-MM-DD` and US slash-separated formats. Rows without a numeric complaint ID or with a missing/invalid receipt date are rejected with reasons. Invalid company referral dates and negative intervals are retained but flagged in the quarantine output; missing referral dates remain null and have no interval.

The default selected product is `Student loan`, matching the acquisition handoff. Optional `--sub-product` and `--issue` filters are exact case-insensitive label matches; the acquisition component does not define narrower team selections, so these remain user-configurable. Year, month, year-month, and days-to-company fields are derived after validation.

Deduplication is by `complaint_id`. An incremental API observation takes precedence over the historical snapshot; among successful API runs, the latest manifest `completed_at_utc` wins. A stable source-path and payload ordering resolves any remaining tie. Conflicting IDs are counted in the report. Each run reads the selected raw inputs as a whole and overwrites its output directories, so replaying the same input set does not append duplicate aggregates.

The report fails if retained IDs are not unique, reconciliation does not balance, or rejected records exceed 5% of input. It warns when required-field completeness is below 80%, suspicious rows exist, or the latest receipt date is over seven days old. These are initial operational thresholds and should be reviewed with the team against the actual source profile.

## Run

Install the pinned dependencies and use a Python environment supported by the repository (Python 3.10). Local Spark execution also requires a compatible Java runtime, such as Java 17.

```powershell
python -m pip install -r requirements.txt
python -m processing.curate --api tests/fixtures/sample_api_response.json --output data/curated/dev
python -m processing.curate --output data/curated/cfpb
python -m processing.curate --source minio --output data/curated/cfpb
python -m processing.curate --sub-product "Federal student loan servicing" --issue "Dealing with your lender or servicer"
python -m unittest discover -s tests -p test_processing.py -v
```

The first command is a small synthetic API fixture run. The default local command reads all matching Part 1 partitions. For MinIO, configure the same `.env` variables used by acquisition: `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, optional `S3_ENDPOINT`, and optional `S3_BUCKET` (default `raw`).

## Outputs

- `curated/`: unique complaint records in Parquet, including standardized fields, original category labels, dates, derived fields, source type, source path, ingest date, and API run ID where applicable.
- `aggregates/`: complaint counts by year-month, product, sub-product, issue, and state.
- `quarantine/`: rejected records and retained-but-suspicious records with reasons.
- `quality_report.json`: counts, completeness, date/category validity, freshness, thresholds, warnings/failures, and input reconciliation.