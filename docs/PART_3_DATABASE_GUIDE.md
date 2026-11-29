# Part 3 (MongoDB): operating guide and end-to-end verification

This guide shows how to run the MongoDB serving layer and how to verify that Parts 1, 2 and 3 work
together on the real data. Commands are for **Git Bash** in the project root. Each step lists the
expected result and what it proves. Record your actual results in the table at the end: they are
evidence for the report and the demonstration.

Design details (collections, schema, indexes, queries): [database/README.md](../database/README.md).

## 0. Prerequisites

- Docker Desktop running with Linux containers; `.env` filled in (never commit or share it).
- Python 3.10 virtual environment with `pip install -r requirements.txt -r database/requirements.txt`.
- Java 17 and, on Windows, `HADOOP_HOME` (winutils) and `PYSPARK_PYTHON` pointing at the project's
  `.venv` Python (needed by Part 2's Spark).

```bash
docker compose up -d minio mongodb
docker compose ps
curl -fsS http://localhost:9000/minio/health/live && echo "Silo OK"
docker compose exec mongodb sh -c 'mongosh -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --quiet --eval "db.adminCommand({ping:1})"'
```
Expected: both services `running`, `Silo OK`, `{ ok: 1 }`.

## 1. Automated tests (all parts)

```bash
./.venv/Scripts/python.exe -m unittest discover -s tests -v
```
Expected: 59 tests. Part 1: 26, Part 2: 3, Part 3: 30.
Known: on a branch that combines Dimitri's latest Part 1 with Ayman's Part 2, one Part 1 test,
`test_small_api_fixture_is_parseable`, fails. It expects `complaint_id` as a number, while the updated
sample file stores it as text, as the real API does. That one assertion needs updating by its owner.
Proves: each component's logic, including the known-bad-record checks.

## 2. Part 1: historical load (already done once)

Do not download the 372 MB archive again for routine checks. Inspect the saved manifest:

```bash
./.venv/Scripts/python.exe -c "import json; m=json.load(open('data/raw/cfpb/full_load/ingest_date=2026-11-26/manifest.json')); print({k:m.get(k) for k in ('record_count','zip_size_bytes','csv_size_bytes','outcome')})"
```
Expected: `record_count` 19,469,368, `outcome: success`. In Silo (http://localhost:9001):
`raw/cfpb/full_load/ingest_date=2026-11-26/` holds the ZIP, the CSV and `manifest.json`.
Proves: historical ingestion and raw storage with a manifest.

## 3. Part 1: bounded incremental API run

```bash
./.venv/Scripts/python.exe ingestion/run_incremental.py --start-date 2026-11-25 --end-date 2026-11-27 --overlap-days 0 --page-size 1000
```
Expected: a run ID, a manifest with `outcome: success`, page and record counts; files under
`data/raw/cfpb/api/ingest_date=<today>/run_id=<id>/` and the same prefix in Silo; the high-water
mark updated. All products are collected; Part 2 filters student loans later.
If you see `NameResolutionError`, DNS on this connection cannot resolve `consumerfinance.gov`:
change DNS (for example 1.1.1.1) or use another network, then retry.
Proves: bounded API collection, raw preservation, run metadata, checkpoint.

## 4. Part 2: Spark, local mode

```bash
./.venv/Scripts/python.exe -m processing.curate --output data/curated/cfpb
```
Expected: a quality report with `status` `pass` or `warning` (not `fail`), `reconciliation.matches:
true`, and `retained_count` = 137,169 plus the new student-loan complaints from step 3 that are not
already in the historical file. Write down `retained_count` (= **R**).
Proves: validation, filtering, deduplication across historical + API, reconciliation.

## 5. Part 2: Spark in Docker reading Silo (Ayman's workflow)

```bash
docker compose --profile processing run --rm processing
```
Expected: the same `retained_count` **R** as step 4 (same raw inputs, read from Silo this time), and
a line `Published outputs: s3://raw/cfpb/processing/run_id=<id>/`. The first run builds the image.
It downloads the 5.9 GB CSV inside Docker, so it takes a while and needs free disk space.
Proves: Part 2's Docker path, Silo input and the published handoff to Part 3.

**Quick alternative (about 10 minutes, mostly the first image build):** Part 2's small demo publishes a run
from the test fixtures. Load it into a **separate database** (`cfpb_demo`): `--source silo` takes the
latest published run, which would otherwise replace the real data with the demo.

```bash
MSYS_NO_PATHCONV=1 docker compose --profile processing run --rm -v "$(pwd -W)/tests/fixtures:/fixtures:ro" processing --historical /fixtures/demo_historical.txt --api /fixtures/sample_api_response.json --output data/curated/feature-demo --publish
./.venv/Scripts/python.exe -m database.load --source silo --db cfpb_demo
./.venv/Scripts/python.exe -m database.load --source silo --db cfpb_demo --allow-failed-quality
```
Expected: Part 2 exits with code 2 because the demo deliberately rejects a record, but it still
prints `Published outputs: s3://raw/cfpb/processing/run_id=<id>/`. The first load is refused
(`LOAD STOPPED ... status is 'fail'`), which shows the quality gate working. The second loads the
demo run from Silo with `spark_retained_count` = `mongodb_count` = 1. `MSYS_NO_PATHCONV=1` and
`pwd -W` stop Git Bash from rewriting the container paths. Afterwards, remove the demo database:
`./.venv/Scripts/python.exe -c "from database.config import get_client; get_client().drop_database('cfpb_demo')"`.

## 6. Part 3: load from Silo (the connected path)

```bash
./.venv/Scripts/python.exe -m database.load --source silo
```
Expected: `Loading Part 2 run <id> from s3://raw/cfpb/processing/run_id=<id>/`, `status: pass`,
`spark_retained_count` = `rows_read` = `mongodb_count` = `aggregate_total` = **R**, all four checks
`true`. `inserted` = the new complaints from step 3. The first load with this version also shows
`updated` close to 137,169, because every complaint gains the new `issue_group` field.
Proves: Part 2 → Silo → Part 3 handoff with count reconciliation.

## 7. Part 3: load the local copy of the same Spark output

```bash
./.venv/Scripts/python.exe -m database.load --curated data/curated/cfpb
```
Expected: `inserted: 0`, `updated: 0`, `unchanged` = **R**, `status: pass`.
Proves: the local and Silo outputs of Part 2 are identical, and loading is idempotent.

## 8. Replay: counts are not inflated (brief demonstration step 5)

Repeat the same API window, then process and load again:

```bash
./.venv/Scripts/python.exe ingestion/run_incremental.py --start-date 2026-11-25 --end-date 2026-11-27 --overlap-days 0 --page-size 1000
./.venv/Scripts/python.exe -m processing.curate --output data/curated/cfpb
./.venv/Scripts/python.exe -m database.load --curated data/curated/cfpb
```
Expected: a new raw run ID (raw runs are never overwritten); Spark `retained_count` still **R**
(duplicate Complaint IDs removed); MongoDB `inserted: 0` and count still **R**.
If CFPB published more complaints for those dates between the two runs, **R** grows by exactly
those new Complaint IDs and `inserted` equals that growth. The repeated IDs are never counted twice.
Proves: replaying a window does not inflate curated or dashboard counts.

## 9. Part 3: queries, freshness and index measurement

```bash
./.venv/Scripts/python.exe -m database.queries
./.venv/Scripts/python.exe -m database.benchmark --repeat 5
```
Expected: a row count printed for each query; `data/database/query_results.json` with `freshness`
showing the latest complaint date, the load time and field completeness; a benchmark table where
plans go from `COLLSCAN` to `IXSCAN` / `COUNT_SCAN` with the same results.
Check in the results: Federal + Private in Q4 = **R** minus complaints before 2016-02 (the default
comparison window).

## 10. Inspect MongoDB (brief demonstration step 6)

```bash
docker compose exec mongodb sh -c 'mongosh -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --quiet cfpb --eval "
printjson(db.getCollectionNames());
printjson(db.complaints.getIndexes().map(i => i.name));
printjson(db.complaint_stats_monthly.getIndexes().map(i => i.name));
printjson(db.complaints.countDocuments());
printjson(db.load_runs.find({}, {run_id:1, status:1, counts:1}).sort({finished_at:-1}).limit(1).toArray());
"'
```
Or connect MongoDB Compass to `mongodb://<user>:<password>@localhost:27017/?authSource=admin`.

## 11. Export the evidence for the report

```bash
./.venv/Scripts/python.exe -m database.export_evidence
git add docs/evidence/part3
```
Expected: `Evidence written to docs/evidence/part3` and 9 files listed. `data/` is not committed to
Git, so this folder is where the report's figures (counts, load runs, queries, benchmark) are kept.
Re-run it after any new load or benchmark.

## Operating

| Task | Command |
|---|---|
| Start services | `docker compose up -d minio mongodb` |
| Stop services (data kept) | `docker compose stop` |
| Load latest Spark run from Silo | `python -m database.load --source silo` |
| Load a specific Spark run | `python -m database.load --source silo --run-id <id>` |
| Load local Spark output | `python -m database.load --curated data/curated/cfpb` |
| Rebuild aggregates and indexes only | rerun the load: unchanged complaints are not rewritten |
| Reset only the serving database | `docker compose exec mongodb sh -c 'mongosh -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --quiet cfpb --eval "db.dropDatabase()"'`, then load again |

Never run `docker compose down -v`: it deletes the Silo and MongoDB volumes, including raw data.

## Recovery and troubleshooting

| Symptom | Cause and fix |
|---|---|
| `LOAD STOPPED: ... status is 'fail'` | Part 2's quality gate failed. Read `quality_report.json` failures and fix the Spark run. Use `--allow-failed-quality` only to inspect. |
| `LOAD STOPPED: No published Part 2 run found` | Part 2 was not run with `--publish` on this machine. Run step 5, or load the local folder. |
| `status: fail` with `spark_retained_equals_rows_read: false` | The curated folder and its quality report come from different runs. Rerun Part 2, then load. |
| `ServerSelectionTimeoutError` | MongoDB is not running or `.env` credentials differ. `docker compose up -d mongodb`; the password is fixed at the first start of the volume. |
| `NOTE: issue labels not in the grouping` | CFPB added a new issue label. Add it to `ISSUE_GROUPS` in `database/schema.py` and reload. |
| MongoDB tests `skipped` | MongoDB not reachable; start it and rerun. |

## Results record

| Step | Result | Date / run ID |
|---|---|---|
| 1 Tests | passed / failed (which) | |
| 2 Historical manifest count | | |
| 3 API run: pages / records | | |
| 4 Spark local: retained **R**, status | | |
| 5 Spark Docker: retained, published run | | |
| 6 Load from Silo: inserted / updated / count | | |
| 7 Load local: inserted / unchanged | | |
| 8 Replay: Spark retained / MongoDB inserted | | |
| 9 Queries, benchmark | | |
