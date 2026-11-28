# Part 3: MongoDB serving layer

This component loads Part 2's curated student-loan complaints into MongoDB, builds the dashboard
aggregate collection, creates indexes for the dashboard filters, provides the option 8 aggregation
queries, and measures query execution before and after indexing. It reads Part 2's output folder
(`curated/` and `quality_report.json`). It does not change raw data, Spark code or Part 2 outputs.

```mermaid
flowchart LR
  Spark[Part 2: data/curated/cfpb] --> Load[serving.load]
  Load --> C[(complaints)]
  C --> Agg[$group + $out] --> S[(complaint_stats_monthly)]
  Load --> R[(load_runs)]
  S --> Dash[Dashboard]
  R --> Dash
```

## Collections

| Collection | One document per | Purpose |
|---|---|---|
| `complaints` | complaint | Curated serving records. `_id` = Complaint ID. |
| `complaint_stats_monthly` | month × loan type × sub-product × issue × state × company response × timely response | Pre-aggregated counts that the dashboard reads |
| `load_runs` | load run | Counts, reconciliation checks and `serving_refresh_utc` for the freshness indicator |

### `complaints` document

| Field | Type | Notes |
|---|---|---|
| `_id`, `complaint_id` | string | Complaint ID, the stable business key. Stored as a string because the CFPB API returns it as text. Uniqueness is enforced by `_id` and by the `uniq_complaint_id` unique index. |
| `date_received` | date | Required. See *date type choice* below. |
| `date_sent_to_company` | date or null | |
| `year`, `month` | int | From Part 2 |
| `year_month` | string `YYYY-MM` | From Part 2 |
| `loan_type` | `Federal`, `Private` or `Unspecified` | Derived here from `sub_product` for the option 8 comparison. "Non-federal student loan" is classed as Private. Please check this mapping against the labels in the real data. |
| `product`, `sub_product`, `issue`, `sub_issue`, `company`, `state`, `zip_code`, `submitted_via`, `tags`, `consumer_consent_provided`, `company_response_to_consumer`, `timely_response`, `consumer_disputed`, `company_public_response`, `consumer_complaint_narrative` | string or null | Standardised values from Part 2. Empty strings become null. |
| `days_to_company` | int or null | From Part 2 |
| `quality` | object | `missing_date_sent_to_company`, `negative_referral_interval`, `suspicious_reason` |
| `source_labels` | object | Original product, sub-product, issue and date labels before standardisation |
| `lineage` | object | `source_type`, `source_run_id`, `ingest_date`, `run_completed_at`, `source_file` |

A `$jsonSchema` validator (validation level `moderate`) checks the required fields and their types
on the server.

**Date type choice.** Dates are stored as BSON `Date` values at 00:00 UTC, not as strings. Range
filters (`$gte` / `$lt`) and date operators then work directly, and an index on `date_received`
serves date-range queries. The CFPB fields are calendar dates without a time, so midnight UTC is a
convention; display them as dates, not times. `year_month` is also kept as a string for grouping
and labels.

**What is not stored in a complaint.** No load timestamp or run ID is written into complaint
documents. Loading the same curated data twice therefore leaves every document unchanged, and
`load_runs` records when each load happened.

### `complaint_stats_monthly` document

`year_month`, `month_start` (date), `loan_type`, `sub_product`, `issue`, `state`,
`company_response_to_consumer`, `timely_response`, `complaint_count`, `days_to_company_sum` and
`days_to_company_n`. Use `sum / n` for an average delay that ignores missing values. The collection
is rebuilt in full with `$out` after every load, so it always matches the complaints that feed it.

## Loading and reconciliation

`python -m serving.load --curated data/curated/cfpb`

1. Stops if `quality_report.json` has `status: fail`. `--allow-failed-quality` loads it anyway for inspection.
2. Upserts each complaint by `_id` in bulk (`ReplaceOne`, `upsert=True`, batches of 5,000).
3. Removes complaints that are no longer in the curated snapshot, because Part 2 writes a full snapshot on every run. Use `--no-prune` to keep them.
4. Creates indexes and rebuilds `complaint_stats_monthly`.
5. Checks: Spark `retained_count` = Parquet rows read = documents in `complaints` = total of `complaint_count` in the aggregate collection, and no duplicate IDs in the input.
6. Saves the run in `load_runs` and in `data/serving/load_reports/load_<run_id>.json`.

It exits with code 2 if any check fails. The report shows inserted, updated, unchanged and pruned
counts, so a rerun of the same data shows `inserted: 0, updated: 0`.

## Indexes

| Collection | Index | Serves |
|---|---|---|
| complaints | `uniq_complaint_id` (unique) | Business key uniqueness |
| complaints | `date_received` | Date-range filter |
| complaints | `loan_type_date`, `state_date`, `issue_date`, `company_date` | Category filter + date range (equality field first, then range) |
| complaint_stats_monthly | `month_start`, `loan_type_month`, `state_month`, `issue_month` | The same dashboard filters on the aggregate collection |
| load_runs | `finished_at_desc` | Latest successful load for the freshness indicator |

## Queries (option 8: federal vs private student loans)

`python -m serving.queries --output data/serving/query_results.json`
(optional filters: `--date-from 2022-01 --date-to 2025-12 --loan-type Federal --state CA --issue "..."`)

| # | Query | Collection |
|---|---|---|
| Q1 | Monthly complaint volume by loan type | complaint_stats_monthly |
| Q2 | Issue mix (share of complaints) within each loan type | complaint_stats_monthly |
| Q3 | Company response mix within each loan type | complaint_stats_monthly |
| Q4 | Timely response rate = Yes / (Yes + No) by loan type; other values counted separately and excluded from the denominator | complaint_stats_monthly |
| Q5 | Top states, split by loan type | complaint_stats_monthly |
| Q6 | Top companies with timely-response rate, average days to referral and share referred the same day | complaints |
| Q7 | Freshness: latest complaint date, last successful serving refresh | complaints, load_runs |

## Index measurement

`python -m serving.benchmark --repeat 5`

This copies `complaints` to a temporary collection with no secondary indexes and runs four
representative dashboard queries. It then creates the indexes and runs the same queries with the
same conditions. It records `executionStats` (plan stage, keys and documents examined, execution
time) and the median wall time, then drops the copy. Results are saved in
`data/serving/index_benchmark.md` and `.json`. The real `complaints` collection is not changed.

## Tests

`python -m unittest discover -s tests -p test_serving.py -v`

The unit tests run anywhere. The MongoDB tests need `docker compose up -d mongodb`, use a separate
`cfpb_test_serving` database that they drop afterwards, and are skipped if MongoDB is unreachable.
They cover: first load and reconciliation, safe rerun (no duplicates), update and prune, unique-index
rejection of a duplicate Complaint ID, schema-validator rejection, reconciliation failure on a count
mismatch, refusal of a failed quality report, aggregate correctness and refresh, expected query
values, an empty filter selection, and index use for a dashboard filter.

## Configuration

Uses the same `.env` as the rest of the project: `MONGO_ROOT_USER`, `MONGO_ROOT_PASSWORD`, and
optionally `MONGO_HOST` (default `localhost`), `MONGO_PORT` (27017), `MONGO_DB` (`cfpb`), or a full
`MONGO_URI`. Extra dependencies: `pip install -r serving/requirements.txt`.
