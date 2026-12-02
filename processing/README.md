# CFPB Spark Processing

This component reads Part 1's raw CFPB CSV and API response objects, produces complaint-level Parquet, a dashboard aggregate Parquet dataset, a quarantine Parquet dataset, and `quality_report.json`. It does not modify or delete raw inputs and does not write to MongoDB.

## Input contract

- Local historical CSV: `data/raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv`.
- Local API pages: `data/raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=.../response_00001.json` and subsequent page files.
- MinIO historical CSV: bucket `raw`, key prefix `cfpb/full_load/ingest_date=.../complaints.csv`.
- MinIO API pages: bucket `raw`, key prefix `cfpb/api/ingest_date=.../run_id=.../response_*.json`.
- Historical CSV headers are normalized from CFPB's labels, but `complaint_id`, `date_received`, `product`, and `issue` must be present. All CSV columns are initially read as strings. API page JSON uses an explicit schema for the CFPB `hits.hits[*]._source` envelope.
- API complaint IDs are read as strings; API `timely` and `company_response` map to the same canonical fields as CSV `Timely response?` and `Company response to consumer`.
- Pages from failed API runs are skipped, and the job prints which runs were skipped. These pages stay in raw storage for diagnosis, but they may be incomplete. The next successful run collects the same dates again. Pages without a manifest, such as test fixtures, are still read.
- A successful API run's adjacent `manifest.json` supplies `completed_at_utc` for source precedence. Page paths and run IDs are retained as lineage columns. The MinIO reader downloads extracted CSVs, API response pages, and API manifests into temporary local staging; ZIP archives and `high_water_mark.json` are not treated as complaint records.

## Transformations and policies

String fields are trimmed, repeated whitespace is collapsed, product values are case-folded, and common empty/null spellings become null. Sub-product and issue labels retain their case. The original product, sub-product, and issue labels are retained in `*_source` fields. Dates accept `YYYY-MM-DD`, UTC API timestamps such as `YYYY-MM-DDTHH:mm:ss.sssZ`, and US slash-separated formats. Rows without a numeric complaint ID or with a missing/invalid receipt date are rejected with reasons. Invalid company referral dates and negative intervals are retained but flagged in the quarantine output; missing referral dates remain null and have no interval.

The default selected product is `Student loan`, matching the acquisition handoff. Optional `--sub-product` and `--issue` filters are exact case-insensitive label matches; the acquisition component does not define narrower team selections, so these remain user-configurable. Year, month, year-month, and days-to-company fields are derived after validation.

Deduplication is by `complaint_id`. An incremental API observation takes precedence over the historical snapshot; among successful API runs, the latest manifest `completed_at_utc` wins. A stable source-path and payload ordering resolves any remaining tie. Conflicting IDs are counted in the report. Each run reads the selected raw inputs as a whole and overwrites its output directories, so replaying the same input set does not append duplicate aggregates.

The report fails if retained IDs are not unique, reconciliation does not balance, or rejected records exceed 5% of input. It warns when required-field completeness is below 80%, suspicious rows exist, or the latest receipt date is over seven days old. These are initial operational thresholds and should be reviewed with the team against the actual source profile.

State codes are uppercased and checked against US states, DC, territories and military mail codes. Timely response and consumer disputed values are normalized to `Yes`/`No`; other non-null values are retained, counted and flagged for review, and must be excluded from a valid yes/no denominator. The report provides invalid-value counts and up to ten examples. Source product/sub-product/issue combinations are sampled in the report for manual review; missing sub-issue is reported as missing and is not automatically considered invalid or known to be inapplicable. There is no authoritative mapping of historical labels beyond case-insensitive exact filtering, so confirm the team's selected scope and review labels before interpreting results.

Freshness includes the latest complaint date and the latest successful source manifest timestamp when available. `serving_refresh_utc` remains null until Part 3 supplies its refresh metadata. Reconciliation ends at the retained count: Part 3 must compare that number with its loaded count. Source files downloaded from Silo use temporary staging paths; `source_run_id` and ingest date provide lineage, but `source_file` is not a persistent Silo URL.

## Run

### Docker and Silo

Start Docker Desktop and ensure Part 1 has uploaded its raw files to the configured Silo bucket. From the project directory run:

```powershell
docker compose up -d minio
docker compose --profile processing run --rm processing
```

The processing image includes Python, Java and Spark. It reads raw data from Silo, writes results to `data/curated/cfpb` on your computer, and uploads a timestamped copy to the same bucket under `cfpb/processing/run_id=.../`. Open http://localhost:9001, sign in using the Silo credentials in your `.env`, and browse that prefix. Download `quality_report.json` to inspect the counts and any warnings; the datasets are Parquet files. The command prints the exact S3 path. It exits with code 2 when the quality report fails, while preserving and publishing the outputs for inspection. Existing local output in `data/curated/cfpb` is overwritten on each run; uploaded runs have separate prefixes.

To process the small included fixture without Silo raw data:

```powershell
docker compose --profile processing run --rm -v "${PWD}/tests/fixtures:/fixtures:ro" processing --api /fixtures/sample_api_response.json --output data/curated/demo --publish
```

This demo still needs a running Silo instance and an existing bucket named by `S3_BUCKET`. For actual data, use the default command above.

For a more illustrative demo with historical and API data, an invalid receipt date, an excluded product, and a duplicate complaint:

```powershell
docker compose --profile processing run --rm -v "${PWD}/tests/fixtures:/fixtures:ro" processing --historical /fixtures/demo_historical.txt --api /fixtures/sample_api_response.json --output data/curated/feature-demo --publish
docker compose --profile processing run --rm --entrypoint python processing -m processing.inspect --output data/curated/feature-demo --rows 5
```

The demo deliberately rejects one of four inputs, so the rejection rate exceeds the 5% threshold and the command exits with code 2 after writing and publishing the results. Its `fail` status is expected and demonstrates the quality gate. The synthetic inputs are not real acquisition data.

After a successful run, inspect the quality report, schema and sample rows in the terminal:

```powershell
docker compose --profile processing run --rm --entrypoint python processing -m processing.inspect --output data/curated/cfpb --rows 5
```

To make a local browser view of the run counts (using the actual selected product as the scope):

```powershell
python -m processing.report_view --output data/curated/cfpb --scope "Student loan"
```

Open `data/curated/cfpb/quality_overview.html` in a browser. To include the overview in Silo, generate it before calling `publish_outputs` or upload the file to the corresponding run prefix.

For the fixture, replace the output path with `data/curated/demo`. The `curated` dataset is the complaint-level handoff to Part 3; `aggregates` provides precomputed counts; `quarantine` contains rejected rows and retained suspicious rows, so it must not be appended to the curated records. Read the report's `status`, counts and reconciliation before passing a run on. A warning does not necessarily mean the run failed; inspect its `warnings` list. The printed schema is the authoritative contract for the run, including Spark types. Timestamps in paths and temporary local source paths are lineage metadata, not stable object URLs.

### Local Python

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
- `quality_report.json`: counts, completeness, date/category validity, freshness, thresholds, warnings/failures, and input reconciliation for the latest run, with its `run_id`.
- `data/quality/run_id=<id>/quality_report.json`: a copy of each run's report, so runs can be compared over time. `--quality-dir` changes this folder. With `--publish`, the report is also uploaded to `cfpb/quality/run_id=<id>/` with the same run ID as the outputs.
