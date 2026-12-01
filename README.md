# Banking Complaints Data Platform

Data platform for the CFPB Consumer Complaint Database. The acquisition layer keeps the full historical source and incremental API responses in raw form; subject filtering and analytics belong in later processing stages.

## Architecture

```mermaid
flowchart LR
  CFPB[CFPB historical ZIP and search API] --> Python[Python acquisition]
  Python --> Local[data/raw/cfpb]
  Local --> MinIO[MinIO raw bucket]
  MinIO --> Spark[Spark processing, later stage]
  Spark --> MongoDB[MongoDB serving store, later stage]
  MongoDB --> Dashboard[Dashboard, later stage]
```

Historical files are downloaded as a stream and extracted/count-checked with streaming I/O. Incremental API results are kept as page-level JSON files with run manifests and a high-water mark. Both paths upload to the existing S3-compatible MinIO service.

## Quick start (Windows CMD)

```bat
py -3.10 -m venv .venv
.venv\Scripts\activate
python -m pip install -r requirements.txt
copy .env.example .env
```

Edit `.env` with local credentials before starting Docker. Existing `.env` files are private and must not be committed.

```bat
docker compose up -d minio mongodb
curl http://localhost:9000/minio/health/live
```

## Acquisition commands

Historical ingestion for a new date partition (the archive is about 366 MB; do not repeat it for routine testing):

```bat
python ingestion/full_load.py --ingest-date 2026-11-20
python ingestion/extract_manifest.py --ingest-date 2026-11-20
python ingestion/upload_raw.py --ingest-date 2026-11-20
```

If a complete historical partition has been copied into `data/raw/cfpb/full_load/`, upload it using `python ingestion/upload_raw.py --ingest-date YYYY-MM-DD` with its actual partition date. A Git checkout does not include the raw data. Uploads are checksum-aware: identical objects are skipped; a legacy or conflicting object without matching SHA-256 metadata stops unless `--force` is explicit and replacement is intended.

Incremental API ingestion (first run requires a starting date):

```bat
python ingestion/run_incremental.py --start-date 2026-11-19 --end-date 2026-11-19 --overlap-days 0
```

Subsequent runs read `data/raw/cfpb/api/high_water_mark.json` and start from the last successfully queried date by default. The checkpoint also records when the last API call succeeded and is updated only after the raw run uploads. The CFPB filter works by calendar date, so the saved boundary date is included and may be fetched again. Use `--overlap-days 7` when you want a wider late-arrival check; that intentionally repeats more raw records. Spark should deduplicate by complaint ID in curated data.

Run offline acquisition tests with `python -m unittest discover -s tests -v` (or `python -m pytest`).

See [the acquisition implementation guide](docs/acquisition/ACQUISITION_IMPLEMENTATION_GUIDE.md) for implementation details and [the acceptance test runbook](docs/acquisition/PERSON_1_ACCEPTANCE_TEST_RUNBOOK.md) for the plain-language handoff, current checkpoint, manual run steps and verified results.

## Spark processing

Part 2's PySpark job reads the historical CSV and incremental API page layouts produced by acquisition, then writes curated Parquet, aggregates, quarantine records and a JSON quality report. To run it in Docker and publish a versioned copy to Silo, start Docker Desktop and run `docker compose up -d minio` followed by `docker compose --profile processing run --rm processing`. See [the processing guide](processing/README.md) for prerequisites, inspecting results in Silo, a small demo, and filter options.

For a complete Windows walkthrough of a fresh environment, ingestion, processing and verification, see [the Parts 1 and 2 setup guide](docs/PART_1_AND_2_SETUP_GUIDE.md).

## MongoDB serving layer (Part 3)

Part 3 loads Part 2's curated student-loan complaints into MongoDB and serves them to the analysis and the dashboard. It creates a curated complaint collection (`complaints`, one document per Complaint ID), a dashboard aggregate collection (`complaint_stats_monthly`) and a run log (`load_runs`); creates indexes for the dashboard filters; provides the option 8 aggregation queries (federal vs private student loans); and measures query execution before and after indexing. The code is in `database/`.

The loader reads the latest run Part 2 published to Silo (`raw/cfpb/processing/run_id=.../`) or Part 2's local output folder. It stops if Part 2's quality report has status `fail`, upserts by Complaint ID so reruns never create duplicates, removes complaints that are no longer in the curated snapshot, rebuilds the aggregates, and checks that MongoDB holds exactly Part 2's `retained_count`. Each run is recorded in `load_runs` with its counts, checks and the serving refresh time used by the dashboard's freshness indicator.

Two team decisions are applied in this layer: federal-vs-private comparisons start in February 2016 (CFPB published no federal student-loan complaints before then), and `issue_group` merges issue labels that CFPB renamed over time while keeping the original labels.

```bat
python -m pip install -r database/requirements.txt
python -m database.load --source silo
python -m database.load --curated data/curated/cfpb
python -m database.queries
python -m database.benchmark --repeat 5
python -m database.export_evidence
python -m unittest discover -s tests -p test_database.py -v
```

Use `--source silo` after Part 2 has run with `--publish`, or `--curated` to load Part 2's local output. MongoDB tests need `docker compose up -d mongodb`.

See [the database guide](database/README.md) for the collections, schema, data types, indexes and queries; [the Part 3 operating and verification guide](docs/PART_3_DATABASE_GUIDE.md) for step-by-step checks of Parts 1–3 together, recovery and troubleshooting; and [the Part 3 evidence folder](docs/evidence/part3/README.md) for the recorded load runs, query results, index measurements and sample documents.

## Part 4 – Analytics

The analytics layer analyzes the curated CFPB student-loan complaints dataset to compare federal, private, and non-federal student-loan complaints. It generates descriptive statistics and comparative metrics for complaint volumes, trends, reported issues, company responses, timely responses, referral intervals, geographic distributions, and submission channels.

The analysis is implemented in `analytics/analysis.py` and reads the curated Parquet dataset from `data/curated/cfpb/curated/`. Python and Pandas are used to calculate the metrics and generate reproducible analytical outputs.

The analysis covers five main questions:

- How are complaints distributed across the three student-loan categories?
- How have complaint volumes changed over time?
- Which issues are most frequently reported?
- How do company response classifications differ?
- How do timely response rates, referral intervals, state distributions, and submission channels compare?

Generated CSV outputs are stored in `analytics/outputs/`:

```text
00_category_summary.csv
01_monthly_complaints.csv
02_issue_distribution.csv
03_company_responses.csv
04_timely_response.csv
05_referral_intervals.csv
06_state_distribution.csv
07_submission_channels.csv
```

Run the analytical workflow from the project root:

```bat
python analytics/analysis.py
```

Interpretation notes:

- Complaint counts do not represent complaint rates among all borrowers.
- Timely responses do not measure consumer satisfaction.
- Company response classifications do not establish complaint resolution.
- Receipt-to-referral intervals are not resolution times.
- Historical coverage differs across loan categories.
- Negative referral intervals and invalid state values are handled separately in the analysis.

## Part 5 – Visualization and Delivery

The visualization layer provides an interactive Streamlit dashboard for exploring CFPB student-loan complaints across federal, private, and non-federal categories.

The dashboard is implemented in `analytics/dashboard.py` and uses Streamlit, Pandas, and Plotly. It currently reads the curated Parquet dataset directly from `data/curated/cfpb/curated/`.

The dashboard provides the following views:

- Overview: total complaints, timely responses, untimely responses, and timely response percentage.
- Complaint trends: monthly complaint volumes by loan category.
- Issue composition: distribution of reported complaint issues.
- Geographic comparison: complaint distribution across states.
- Company responses: comparison of company response classifications.
- Timely responses: timely and untimely response comparisons.
- Submission channels: distribution of complaint submission methods.

Interactive filters are available for complaint receipt date, loan category, state, issue, submission channel, and company. Metrics and charts update according to the selected filters. Complaints with missing state values can be included or excluded.

The dashboard also displays data freshness and quality information, including the ingestion date, latest complaint date, invalid state records, and negative referral intervals.

Install the dashboard dependencies:

```bat
python -m pip install -r analytics/dashboard_requirements.txt
```

Run the dashboard from the project root:

```bat
python -m streamlit run analytics/dashboard.py
```

Open the local Streamlit URL displayed in the terminal, normally `http://localhost:8501`.

Dashboard files:

- `analytics/dashboard.py` – Streamlit dashboard.
- `analytics/dashboard_requirements.txt` – Dashboard dependencies.
- `analytics/analysis.py` – Analytical processing script.
- `analytics/outputs/` – Generated analytical CSV outputs.
- `data/curated/cfpb/curated/` – Curated Parquet dataset used by the dashboard.

The current dataset was ingested on 2026-11-30 and contains complaints received through 2026-11-24. November 2026 is therefore an incomplete reporting month.

The dashboard presents aggregated descriptive information. Complaint counts, timely responses, and company response classifications should not be interpreted as direct measures of borrower satisfaction or company service quality.

The dashboard currently reads Parquet directly; MongoDB remains a separate serving layer.
