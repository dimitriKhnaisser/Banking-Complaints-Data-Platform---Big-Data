# Banking Complaints Data Platform

Data platform for the CFPB Consumer Complaint Database. Our group compares federal and private student-loan complaints.

The platform downloads the full historical file and collects new complaints from the CFPB API every 24 hours. Raw files are stored in MinIO, cleaned with Spark, loaded into MongoDB and shown in a Streamlit dashboard.

## Architecture

```mermaid
flowchart LR
  CFPB[CFPB historical ZIP and search API] --> Python[Python acquisition, scheduled every 24 h]
  Python --> Local[data/raw/cfpb]
  Local --> MinIO[MinIO raw bucket]
  MinIO --> Spark[Spark processing and quality checks]
  Spark --> MongoDB[MongoDB serving store]
  MongoDB --> Dashboard[Streamlit dashboard]
  Spark --> Analysis[Analysis script and CSV outputs]
```

Historical files are downloaded as a stream and extracted/count-checked with streaming I/O. Incremental API results are kept as page-level JSON files with run manifests and a high-water mark. Both paths upload to the existing S3-compatible MinIO service.

## Running the platform with Docker

First copy `.env.example` to `.env` and fill in your local passwords.

Start MinIO, MongoDB, the dashboard and the MongoDB viewer with one command:

```bat
docker compose up -d
```

The dashboard opens at `http://localhost:8501` (the demo page for Parts 1 to 4 is in its left sidebar), the MinIO console at `http://localhost:9001` and the MongoDB viewer at `http://localhost:8081`.

The other steps are started only when needed:

| Step | Command |
|---|---|
| Run Spark processing (Part 2) | `docker compose --profile processing run --rm processing` |
| Load MongoDB from the latest Spark run (Part 3) | `docker compose --profile load run --rm loader` |
| Start the 24-hour API collection (Part 1) | `docker compose --profile scheduler up -d scheduler` |
| Stop everything | `docker compose --profile scheduler down` |
| Reset all data (deletes the MinIO and MongoDB volumes) | `docker compose --profile scheduler down -v` |

## Quick start (Windows CMD)

```bat
py -3.10 -m venv .venv
.venv\Scripts\activate
python -m pip install -r requirements.txt
copy .env.example .env
```

Edit `.env` with local credentials before starting Docker. Existing `.env` files are private and must not be committed. All settings are listed in [config/README.md](config/README.md).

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

### Scheduled collection

`ingestion/scheduler.py` calls the same incremental runner every 24 hours, with a 1-day overlap. A scheduled run and a manual run therefore use the same code.

If a run fails, the high-water mark does not move. The next run tries the same dates again, and the scheduler keeps running.

Each run is written to `data/raw/cfpb/api/scheduler_log.jsonl` with its start and end time, outcome, and the high-water mark before and after.

```bat
python -m ingestion.scheduler --once
python -m ingestion.scheduler --interval-hours 24
```

The very first run needs `--start-date YYYY-MM-DD` (or `INGEST_START_DATE` in `.env`), because no high-water mark exists yet. In Docker, start it with `docker compose --profile scheduler up -d scheduler`.

The historical download also resumes after a dropped connection. It keeps the part already downloaded and asks the server for the rest. This was added after the download failed several times on a slow connection.

## Tests

Run all tests with `python -m unittest discover -s tests -v` (or `python -m pytest`). Tests are skipped when a package or service they need is missing.

| Test file | What it checks | What it needs |
|---|---|---|
| `test_acquisition.py` | Historical download and resume, API paging, retries, checkpoints, uploads | Root `requirements.txt` |
| `test_scheduler.py` | Scheduled runs, first run, failed runs, run log | Root `requirements.txt` |
| `test_processing.py` | Spark parsing, validation, deduplication, failed API runs, quality report history | PySpark and Java (run it in the processing container) |
| `test_database.py` | MongoDB loading, upserts, indexes, queries | `database/requirements.txt` and MongoDB |
| `test_analytics.py` | Analysis outputs, loan types, invalid states, timely rate, intervals | pandas and `database/requirements.txt` |
| `test_dashboard.py` | Charts, empty filters, database down, empty database, reset button | `dashboard/requirements.txt` |

To run the Spark tests inside the processing container:

```bat
docker compose --profile processing run --rm --no-deps -v "%cd%/tests:/app/tests" --entrypoint python processing -m unittest discover -s tests -p test_processing.py -v
```

See [the acquisition implementation guide](docs/acquisition/ACQUISITION_IMPLEMENTATION_GUIDE.md) for implementation details and [the acceptance test runbook](docs/acquisition/PERSON_1_ACCEPTANCE_TEST_RUNBOOK.md) for the plain-language handoff, current checkpoint, manual run steps and verified results.

## Spark processing

Part 2's PySpark job reads the historical CSV and incremental API page layouts produced by acquisition, then writes curated Parquet, aggregates, quarantine records and a JSON quality report. Each run's quality report is also kept in `data/quality/run_id=.../` and in MinIO under `cfpb/quality/run_id=.../`. Pages from failed API runs are not processed. To run it in Docker and publish a versioned copy to Silo, start Docker Desktop and run `docker compose up -d minio` followed by `docker compose --profile processing run --rm processing`. See [the processing guide](processing/README.md) for prerequisites, inspecting results in Silo, a small demo, and filter options.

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

The analytics layer analyzes the curated CFPB student-loan complaints dataset to compare federal and private student-loan complaints. It generates descriptive statistics and comparative metrics for complaint volumes, trends, reported issues, company responses, timely responses, referral intervals, geographic distributions, and submission channels.

The analysis is implemented in `analytics/analysis.py` and reads the curated Parquet dataset from `data/curated/cfpb/curated/`. Python and Pandas are used to calculate the metrics and generate reproducible analytical outputs.

The analysis uses the same team rules as the MongoDB layer (Part 3), so the analysis, the database and the dashboard give the same numbers:

- "Non-federal student loan" is counted as Private (`loan_type`).
- CFPB issue labels that were renamed over time are grouped together (`issue_group`).
- Comparisons start in February 2016, because CFPB published no federal student-loan complaints before then.

The analysis covers five main questions:

- How are complaints distributed between federal and private student loans?
- How have complaint volumes changed over time?
- Which issues are most frequently reported?
- How do company response classifications differ?
- How do timely response rates, referral intervals, state distributions, and submission channels compare?

Generated CSV outputs are stored in `analytics/outputs/`. They are committed to Git as evidence, because they only contain totals and no individual complaints:

```text
00_category_summary.csv
01_monthly_complaints.csv
02_issue_distribution.csv
02b_issue_distribution_detailed.csv
03_company_responses.csv
04_timely_response.csv
05_referral_intervals.csv
06_state_distribution.csv
07_submission_channels.csv
```

Run the analytical workflow from the project root. It needs pandas and the Part 3 packages:

```bat
python -m pip install pandas -r database/requirements.txt
python analytics/analysis.py
```

Add `--full-history` to include complaints received before February 2016.

Interpretation notes:

- Complaint counts do not represent complaint rates among all borrowers.
- Timely responses do not measure consumer satisfaction.
- Company response classifications do not establish complaint resolution.
- Receipt-to-referral intervals are not resolution times.
- Historical coverage differs across loan types; federal complaints start in February 2016.
- Negative referral intervals and invalid state values are handled separately in the analysis.

## Part 5 – Visualization and Delivery

The visualization layer provides an interactive Streamlit dashboard for exploring CFPB student-loan complaints across federal and private student loans.

The dashboard is implemented in `dashboard/app.py` and uses Streamlit, Pandas, and Plotly. It reads its data from MongoDB (Part 3) and uses the queries in `database/queries.py`, so the dashboard and the database always show the same numbers.

Most charts read the `complaint_stats_monthly` collection. The company filter, the company table and the referral-interval table read the `complaints` collection.

The dashboard provides the following views:

- Overview: total complaints, timely responses, untimely responses, and timely response percentage.
- Complaint trends: monthly complaint volumes by loan type, with incomplete months marked, and year-on-year change.
- Issue composition: issue-group share within each loan type, with the original CFPB labels available.
- Geographic comparison: top 15 states, with missing and invalid state values counted separately.
- Company responses: response category shares by loan type.
- Timely responses: timely response rate by loan type.
- Processing lag: days from CFPB receipt to referral to the company.
- Submission channels: channel shares by loan type.
- Companies: companies with the most published complaints (not a quality ranking).

Interactive filters are available for the receipt period (by month), loan type, state, issue group, submission channel, and company. An empty filter means "all". Metrics and charts update according to the selected filters.

The dashboard also displays data freshness and quality information from the latest load in `load_runs`: the latest complaint date, when the database was last refreshed, the last raw ingestion, the Spark quality status and field completeness.

If MongoDB is not running or is empty, the dashboard shows a message explaining what to do instead of an error.

Start MongoDB and load the data first (see Part 3), then install the dashboard dependencies:

```bat
docker compose up -d mongodb
python -m database.load --curated data/curated/cfpb
python -m pip install -r dashboard/requirements.txt
```

Run the dashboard from the project root:

```bat
python -m streamlit run dashboard/app.py
```

Open the local Streamlit URL displayed in the terminal, normally `http://localhost:8501`. The dashboard uses the same `.env` MongoDB settings as Part 3.

The dashboard also starts in Docker with `docker compose up -d`.

### Demo page and viewers for the live demonstration

The dashboard has a second page, **Platform demo** (left sidebar), with one tab for each of Parts 1 to 4. It reads MinIO, MongoDB and `analytics/outputs/` directly, so after a new run you only need to click Refresh:

- Part 1: the historical file and its manifest, every API run and the high-water mark.
- Part 2: the latest Spark quality report, with the record counts, the reconciliation and field completeness.
- Part 3: the collections, the load history, the indexes and one aggregation.
- Part 4: the main results and the charts for our two demo questions.

Two other tools help to look inside the platform during the demonstration:

- **Mongo Express** at `http://localhost:8081` shows the MongoDB collections and documents. It starts with `docker compose up -d`, only accepts connections from your own computer, and asks for the `MONGO_ROOT_USER` and `MONGO_ROOT_PASSWORD` from `.env`. It is only a viewer: the platform does not need it.
- **The Spark UI** at `http://localhost:4040` only exists while a Spark job is running. To open it on the curated data without changing anything, run:

```bat
docker compose --profile processing run --rm -e SPARK_LOCAL_IP=0.0.0.0 -p 4040:4040 --entrypoint python processing -c "from pyspark.sql import SparkSession; s=SparkSession.builder.appName('cfpb-demo').getOrCreate(); df=s.read.parquet('data/curated/cfpb/curated'); print(df.count()); input('Spark UI at http://localhost:4040 - press Enter to stop')"
```

`SPARK_LOCAL_IP=0.0.0.0` is needed here because the processing service normally keeps Spark on the container's own address, which the browser cannot reach.

Dashboard files:

- `dashboard/app.py` – Streamlit dashboard.
- `dashboard/pages/1_Platform_demo.py` – Demo page for Parts 1 to 4.
- `dashboard/requirements.txt` – Dashboard dependencies.
- `dashboard/README.md` – Dashboard operating guide.

The dashboard presents aggregated descriptive information. Complaint counts, timely responses, and company response classifications should not be interpreted as direct measures of borrower satisfaction or company service quality.
