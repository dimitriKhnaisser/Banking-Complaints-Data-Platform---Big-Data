# Part 3: MongoDB serving layer (`database/`)

Loads Part 2's curated student-loan complaints (option 8: federal vs private student loans) into
MongoDB, builds the dashboard aggregate collection, creates indexes for the dashboard filters,
provides the analysis queries and measures query execution before and after indexing.

It only reads Part 2's output (`curated/` + `quality_report.json`), either from Silo or from the
local folder. It never changes raw data, Spark code or Part 2 outputs.

```mermaid
flowchart LR
  P1[Part 1: raw CSV + API pages in Silo] --> P2[Part 2: Spark]
  P2 -->|publish| SILO[(Silo: raw/cfpb/processing/run_id=...)]
  P2 --> LOCAL[data/curated/cfpb]
  SILO -->|--source silo| L[database.load]
  LOCAL -->|--curated| L
  L --> C[(complaints)]
  C -->|$group + $out| S[(complaint_stats_monthly)]
  L --> R[(load_runs)]
  S --> D[Dashboard / analysis]
  C --> D
  R -->|freshness, completeness| D
```

## Files

| File | Purpose |
|---|---|
| `load.py` | Loader: quality gate, bulk upserts, pruning, aggregate rebuild, indexes, reconciliation, run record |
| `silo.py` | Finds and downloads a run that Part 2 published to Silo |
| `schema.py` | Parquet row → MongoDB document, `loan_type` and `issue_group` mappings, `$jsonSchema` validator |
| `aggregates.py` | Builds `complaint_stats_monthly` |
| `indexes.py` | Index definitions |
| `queries.py` | Analysis and dashboard queries, filters, freshness |
| `benchmark.py` | Before/after index measurement |
| `export_evidence.py` | Writes the report evidence folder `docs/evidence/part3/` |
| `config.py` | MongoDB and Silo connection settings from `.env` |
| `requirements.txt` | Extra pinned dependencies (pymongo, pyarrow) |
| `../tests/test_database.py` | Tests |

## Collections

| Collection | One document per | Purpose |
|---|---|---|
| `complaints` | complaint | Curated records. `_id` = Complaint ID |
| `complaint_stats_monthly` | month × loan type × sub-product × issue group × issue × state × channel × company response × timely value | Pre-aggregated counts and interval sums for the dashboard |
| `load_runs` | load run | Counts, reconciliation checks, Part 2 quality summary, `serving_refresh_utc` |

### `complaints` document

| Field | Type | Notes |
|---|---|---|
| `_id`, `complaint_id` | string | Complaint ID, the stable business key. A string because the CFPB API returns it as text. Uniqueness is enforced by `_id` and the `uniq_complaint_id` unique index |
| `date_received` | date | Required. See *date type* below |
| `date_sent_to_company` | date or null | |
| `year`, `month` | int | From Part 2 |
| `year_month` | string `YYYY-MM` | From Part 2 |
| `loan_type` | `Federal` / `Private` / `Unspecified` | From `sub_product`: "Federal student loan servicing" → Federal; "Private student loan" and "Non-federal student loan" → Private |
| `issue_group` | 5 values (below) | From `issue`; merges labels CFPB renamed. The original `issue` is kept |
| `product`, `sub_product`, `issue`, `sub_issue`, `company`, `state`, `zip_code`, `submitted_via`, `tags`, `consumer_consent_provided`, `company_response_to_consumer`, `timely_response`, `consumer_disputed`, `company_public_response`, `consumer_complaint_narrative` | string or null | Standardised by Part 2; empty strings become null |
| `days_to_company` | int or null | Receipt-to-referral interval from Part 2 |
| `quality` | object | `missing_date_sent_to_company`, `negative_referral_interval`, `suspicious_reason` from Part 2 |
| `source_labels` | object | Original product, sub-product, issue and date labels before standardisation |
| `lineage` | object | `source_type`, `source_run_id`, `ingest_date`, `run_completed_at`, `source_file` |

A `$jsonSchema` validator (level `moderate`) enforces required fields and types on the server.

**Date type.** Dates are BSON `Date` values at 00:00 UTC, not strings, so `$gte`/`$lt` range filters
and date operators work and an index on `date_received` serves date ranges. CFPB dates have no
time of day, so midnight UTC is a convention: display them as dates.

**Nothing run-specific is stored in a complaint**, so loading the same data twice changes nothing.
Run information lives in `load_runs`.

### `complaint_stats_monthly` document

Group fields: `year_month`, `year`, `month_start` (date), `loan_type`, `issue_group`, `sub_product`,
`issue`, `state`, `submitted_via`, `company_response_to_consumer`, `timely_response`. Empty values
are stored as the label **"Missing"** so they are shown and can be filtered.

Measures: `complaint_count`; `days_valid_sum` and `days_valid_n` (intervals of 0 days or more);
`days_negative_n` (invalid: referral before receipt); `days_missing_n` (no referral date).
Average interval = `days_valid_sum / days_valid_n`.

The collection is rebuilt in full with `$out` after every load, so it always matches `complaints`.

## Team decisions applied here

**1. Comparisons start in February 2016.** CFPB only accepted federal student-loan servicing
complaints from early 2016, so there are no federal complaints before 2016-02. Queries start at
`COMPARISON_START = "2016-02"` by default; all data from 2012 stays in MongoDB. Use
`--full-history` or an explicit `--date-from` for earlier months.

**2. Renamed issues are grouped** into `issue_group` (original `issue` kept, per brief 6.3):

| `issue_group` | CFPB issue labels |
|---|---|
| Dealing with lender or servicer | Dealing with your lender or servicer; Dealing with my lender or servicer; Repaying your loan (pre-2017) |
| Repayment difficulty | Struggling to repay your loan; Can't repay my loan; Problems when you are unable to pay (pre-2017) |
| Getting a loan | Getting a loan |
| Credit reporting | Incorrect information on your report; Improper use of your report; Problem with a credit reporting company's investigation into an existing problem; Problem with a company's investigation into an existing problem; Credit monitoring or identity theft protection services; Problem with fraud alerts or security freezes; Unable to get your credit report or credit score; Problem with credit report or credit score |
| Other | Issue with income share agreement; Issue where my lender is my school; any label not listed |

Matching ignores case and curly apostrophes. "Repaying your loan" is grouped with servicer problems
because in the pre-2017 categories it covered payment handling; difficulty paying had its own label.
Labels not in the mapping go to Other and are listed in the load report (`unmapped_issues`).

## Loading and reconciliation

| Command | Reads |
|---|---|
| `python -m database.load --source silo` | The latest run Part 2 published (`raw/cfpb/processing/run_id=.../`); `--run-id <id>` for a specific one |
| `python -m database.load --curated data/curated/cfpb` | Part 2's local output folder |

1. Stops if Part 2's `quality_report.json` has `status: fail` (`--allow-failed-quality` to inspect anyway). `warning` is accepted.
2. Upserts each complaint by `_id` in bulk (`ReplaceOne`, `upsert=True`, batches of 5,000).
3. Removes complaints no longer in the curated snapshot (Part 2 writes a full snapshot each run); `--no-prune` keeps them.
4. Creates indexes and rebuilds `complaint_stats_monthly`.
5. Checks: Spark `retained_count` = Parquet rows read = documents in `complaints` = aggregate total, and no duplicate IDs in the input.
6. Saves the run (counts, checks, issue-group summary, Part 2 quality summary, source) in `load_runs` and `data/database/load_reports/`.

Exit code 0 = pass, 2 = a check failed or the input was refused. A rerun of the same data reports
`inserted: 0, updated: 0`.

## Indexes

| Collection | Index | Serves |
|---|---|---|
| complaints | `uniq_complaint_id` (unique) | Business key |
| complaints | `date_received` | Date range |
| complaints | `loan_type_date`, `state_date`, `issue_group_date`, `issue_date`, `company_date`, `channel_date` | Category filter + date range (equality first, then range) |
| complaint_stats_monthly | `month_start`, `loan_type_month`, `state_month`, `issue_group_month`, `issue_month`, `channel_month` | Same filters on the aggregate |
| load_runs | `finished_at_desc` | Latest successful load |

## Queries

`python -m database.queries` (saves `data/database/query_results.json`)

Filters: `--date-from/--date-to YYYY-MM`, `--loan-type`, `--sub-product`, `--issue-group`, `--issue`,
`--sub-issue`, `--state`, `--channel`, `--company` (repeatable; `Missing` selects empty values),
`--full-history`. Queries read the aggregate collection and switch to `complaints` automatically
when a company or sub-issue filter is used. Both sources give identical results (tested).

| Query | Brief measure (section 7) | Output |
|---|---|---|
| Q1 monthly volume by loan type | Trends | count per month; `partial` flags the latest incomplete month |
| Q1b yearly volume by loan type | Trends | count per year, `partial`, change vs previous full year |
| Q2 issue-group mix | Issue breakdown, option comparison | count, group total and share within loan type |
| Q2b detailed issue mix | Issue breakdown (original labels) | count and share |
| Q2c sub-issue mix | Sub-issue breakdown | count and share within each issue; "No sub-issue" where CFPB gives none |
| Q3 company response mix | Company response | count and share within loan type |
| Q4 timely rate | Timely response % | Yes / (Yes + No); other or missing counted separately |
| Q5 state distribution | Geography | count and share within loan type; "Missing" shown; not population-adjusted |
| Q6 channel mix | Channel | count and share within loan type |
| Q7 referral interval | Receipt-to-referral interval | valid / negative / missing counts, average, median, p90, max, same-day share |
| Q8 companies by volume | Company patterns | counts, federal/private split, timely rate, average interval |
| Freshness | Completeness and freshness | first/latest complaint date, last successful load, Part 2 status, warnings, field completeness |

**Reading the results responsibly (brief sections 3 and 7).** Counts are published complaints, not
all borrowers. Q8 is descriptive, not a quality ranking: a larger servicer can have more complaints
simply because it has more borrowers. The referral interval is not the company's resolution time,
and the timely flag does not measure satisfaction. State counts are not adjusted for population.

## Index measurement

`python -m database.benchmark --repeat 5` copies `complaints` to a temporary collection without
secondary indexes, runs four representative dashboard queries, creates the indexes, runs the same
queries again, records `executionStats` (plan, keys and documents examined, time) and the median
wall time, then drops the copy. Results: `data/database/index_benchmark.md` and `.json`.

## Evidence for the report

`python -m database.export_evidence` (after a load and a benchmark run) writes `docs/evidence/part3/`:
collections, indexes and validator; data dictionary; issue-group mapping with counts; sample
documents; every load run; every query with its pipeline and first rows; full query results; and the
index benchmark. This folder is committed, unlike `data/`, so the report's figures can be traced to it.

## Tests

`python -m unittest discover -s tests -p test_database.py -v`

Unit tests run anywhere. MongoDB tests need `docker compose up -d mongodb`, use a separate
`cfpb_test_database` database that is dropped afterwards, and are skipped if MongoDB is unreachable.
Covered: document conversion, loan-type and issue-group mappings, Silo run discovery, first load and
reconciliation, safe rerun, update and prune, unique-index rejection of a duplicate Complaint ID,
schema-validator rejection, reconciliation failure, refusal of a failed quality report, aggregate
correctness and refresh, every query's values, missing-value labels and filters, valid/negative/
missing intervals, partial periods, company/sub-issue routing, identical results from both
collections, the 2016-02 comparison start, stored quality summary, the evidence export, empty selections and index use.

## Configuration

Same `.env` as the rest of the project: `MONGO_ROOT_USER`, `MONGO_ROOT_PASSWORD`, optional
`MONGO_HOST` (default `localhost`), `MONGO_PORT` (27017), `MONGO_DB` (`cfpb`) or `MONGO_URI`;
Silo: `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `S3_ENDPOINT`, `S3_BUCKET`.
Install: `pip install -r requirements.txt -r database/requirements.txt`.

Step-by-step operation and verification: [docs/PART_3_DATABASE_GUIDE.md](../docs/PART_3_DATABASE_GUIDE.md).
