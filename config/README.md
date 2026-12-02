# Configuration

## 1. Overview

This folder describes the configuration of the Banking Complaints Data Platform.

Passwords and other environment-specific values are not stored in the code. They are read from a local `.env` file in the project root. Git ignores this file, so it is never uploaded.

The template [`.env.example`](../.env.example) is committed. It contains placeholders only.

## 2. Creating the `.env` file

From the project root:

```bat
copy .env.example .env
```

Then replace every placeholder with a local value.

Docker Compose reads `.env` automatically. The Python scripts load it with `python-dotenv`.

## 3. Settings

| Setting | Used by | Purpose | Default |
|---|---|---|---|
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | MinIO, Parts 1–3 | Raw storage login | required |
| `S3_ENDPOINT` | Parts 1–3 | Raw storage address. Docker services use `http://minio:9000` | `http://localhost:9000` |
| `S3_BUCKET` | Parts 1–3 | Raw storage bucket | `raw` |
| `MONGO_ROOT_USER`, `MONGO_ROOT_PASSWORD` | MongoDB, Parts 3–5 | Database login | required |
| `MONGO_HOST`, `MONGO_PORT` | Parts 3–5 | Database address. Docker services use `mongodb` | `localhost`, `27017` |
| `MONGO_URI` | Parts 3–5 | Full connection string. Replaces the four settings above | not set |
| `MONGO_DB` | Parts 3–5 | Database name | `cfpb` |
| `MONGO_TEST_DB` | Tests | Temporary database used by the MongoDB tests | `cfpb_test_database` |
| `INGEST_INTERVAL_HOURS` | Scheduler | Hours between API collections | `24` |
| `INGEST_OVERLAP_DAYS` | Scheduler | Days collected again before the high-water mark, to catch late complaints | `1` |
| `INGEST_START_DATE` | Scheduler | Start date (`YYYY-MM-DD`) for the very first run only | not set |

## 4. Fixed settings in the code

Some settings are team decisions or part of the shared cohort standard. They are kept in the code, so every environment uses the same values:

| Setting | Location | Value |
|---|---|---|
| Historical source URL | `ingestion/full_load.py` | `https://files.consumerfinance.gov/ccdb/complaints.csv.zip` |
| API endpoint | `ingestion/incremental_api.py` | CFPB complaint search API v1 |
| Product domain | `processing/curate.py` (`--product`) | `Student loan` |
| Quality failures | `processing/curate.py` | More than 5% rejected records, duplicate curated IDs, or counts that do not reconcile |
| Quality warnings | `processing/curate.py` | Required-field completeness below 80%, suspicious records, or latest complaint older than 7 days |
| Valid state codes | `processing/curate.py` (`STATE_CODES`) | US states, DC, territories and military codes |
| Loan types and issue groups | `database/schema.py` | Federal and Private; five issue groups |
| Comparison start | `database/queries.py` (`COMPARISON_START`) | February 2016 |
