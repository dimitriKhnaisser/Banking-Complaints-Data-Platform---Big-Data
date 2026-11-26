# Parts 1 and 2: setup, run and verification

This guide walks a teammate through setting up the acquisition and Spark preprocessing components on a new Windows computer. Commands are for **PowerShell**, opened in the project folder. Part 1 downloads or collects CFPB complaints and stores the raw data in Silo. Part 2 reads those raw files, processes them with Spark, and produces Parquet datasets and a quality report.

The project's current default is the **Student loan** product. Confirm the team's selected project option and filters before using the results. MongoDB loading and the dashboard are separate parts of the project.

## 1. What you need

- Docker Desktop installed, with its engine running and Linux containers enabled.
- Python 3.10 and Git installed on Windows. Check with `py -3.10 --version` and `git --version`.
- Internet access for the CFPB source and initial Docker image build. The full historical archive is hundreds of MB; the extracted CSV and Docker storage need substantially more disk space.
- A copy of this repository containing the Part 1 and Part 2 code. Get the repository URL and branch from the team. Raw data, Docker volumes, and `.env` credentials do **not** come automatically with a Git checkout.

Open PowerShell in the project folder. If you need to switch to the shared feature branch, use the branch name provided by your team, for example:

```powershell
git switch feature/part-2-spark-processing
```

The branch must exist locally or be available from the remote. A local commit is not available to teammates until it is pushed or otherwise shared.

## 2. Create a Python environment and configuration

Use these commands from the project root. Calling the environment's Python directly avoids PowerShell activation-policy problems:

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Run the last command only if `.env` does not already exist; preserve any existing configuration. Open `.env` and replace the placeholders with your own local credentials. Silo requires a username of at least three characters and a password of at least eight. Set MongoDB credentials too, even though MongoDB is not needed for this guide. Keep the following local settings:

```text
S3_ENDPOINT=http://localhost:9000
S3_BUCKET=raw
```

Do not share or commit `.env`. Port **9000** is Silo's S3 API, used by the Python acquisition scripts. Port **9001** is its browser console. Inside the processing container, Compose sets the API address to `http://minio:9000` automatically; do not put the console URL in `S3_ENDPOINT`.

## 3. Start Silo and check it

Start Docker Desktop and wait until the engine is running, then execute:

```powershell
docker compose up -d minio
docker compose ps
curl.exe -fsS -o NUL -w "HTTP %{http_code}`n" http://localhost:9000/minio/health/live
```

The `minio` service should show `Up` and the health command should print `HTTP 200`. Open **http://localhost:9001** and sign in using `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from your `.env`. The `raw` bucket is created automatically by the acquisition upload if it does not exist yet.

## 4. Part 1: get raw data into Silo

Choose a historical ingest date and use the same date for all three commands. The first command downloads the complete official archive; the second extracts the CSV, counts records and creates a manifest; the third uploads the archive, CSV, manifest and download metadata to Silo. For example:

```powershell
.\.venv\Scripts\python.exe ingestion/full_load.py --ingest-date 2026-11-26
.\.venv\Scripts\python.exe ingestion/extract_manifest.py --ingest-date 2026-11-26
.\.venv\Scripts\python.exe ingestion/upload_raw.py --ingest-date 2026-11-26
```

Wait for each command to finish successfully before starting the next. Replace the example date with your chosen partition date. The scripts preserve existing files and do not replace them unless explicitly forced. If the download fails, inspect the error and retry it; do not attempt extraction until `complaints.csv.zip` exists and the download command completes. No hard-coded historical partition is guaranteed to exist on a fresh computer.

If your teammate gives you a **complete existing historical partition** instead, copy the whole folder, containing `complaints.csv.zip`, `complaints.csv`, and `manifest.json`, under `data/raw/cfpb/full_load/ingest_date=YYYY-MM-DD/`. Then run only `upload_raw.py --ingest-date YYYY-MM-DD`, replacing the date with that folder's date. You can also collect a fresh snapshot using the three commands above; it may differ from your teammate's earlier download.

For a bounded incremental API run, use a date window appropriate to the project. This example requests one day, uploads its raw pages and manifest, then updates the high-water mark:

```powershell
.\.venv\Scripts\python.exe ingestion/run_incremental.py --start-date 2026-11-25 --end-date 2026-11-25 --overlap-days 0
```

The start and end dates are inclusive. On later runs, the collector can use its saved high-water mark when `--start-date` is omitted. That boundary date is included again; `--overlap-days 7` requests a wider overlap. Check the saved checkpoint and choose the window deliberately. Large windows may need splitting; they can be slow and the source can change during pagination. The raw and curated layers use Complaint ID to manage repeated observations.

**Check in Silo:** open **Buckets → raw → cfpb**. The historical objects are under `full_load/ingest_date=.../`. API response pages and a manifest are under `api/ingest_date=.../run_id=.../`. Open a manifest and check its `outcome`, counts, dates and paths. Silo data lives on the computer hosting Silo: another teammate's `localhost` does not contain your files unless the data was transferred there.

## 5. Part 2: process the raw data

The default job reads matching historical CSVs and incremental API pages from the local Silo bucket. At least one must already be present. It selects Student loan complaints, writes results locally under `data/curated/cfpb`, and uploads a timestamped copy to Silo:

```powershell
docker compose --profile processing run --rm processing
```

The first run builds an image containing Python, Java and Spark and can take time. The command prints the `s3://raw/cfpb/processing/run_id=.../` path. A run overwrites its local `data/curated/cfpb` outputs; each upload gets a new Silo prefix. Keep the raw inputs intact.

To test a different product without changing the default, use an exact CFPB product label and a separate local output. This example is only for demonstration; it does not establish your team's selected scope:

```powershell
docker compose --profile processing run --rm processing --source minio --product "Credit reporting or other personal consumer reports" --output data/curated/credit-demo --publish
```

Optional `--sub-product` and `--issue` arguments filter by exact, case-insensitive source label; they may be repeated. Review historical labels and the team's agreed option before interpreting results.

## 6. Inspect and explain the results

In the Silo console, go to **Buckets → raw → cfpb → processing → run_id=...** using the path printed by your run. The JSON report is readable or downloadable in the console. The `curated/`, `aggregates/`, and `quarantine/` folders contain Parquet files; use the terminal inspection command below to see rows and types.

```powershell
docker compose --profile processing run --rm --entrypoint python processing -m processing.inspect --output data/curated/cfpb --rows 5
.\.venv\Scripts\python.exe -m processing.report_view --output data/curated/cfpb --scope "Student loan"
```

Open `data/curated/cfpb/quality_overview.html` in a browser for a bar chart of the counts. For the credit example, use `--output data/curated/credit-demo` in both commands and give `--scope` the credit product label. The chart is generated locally after the processing run; the job's earlier Silo upload will not include it automatically.

Show these items to your teammates:

- `quality_report.json`: input, rejected, filtered, duplicate and retained counts; field completeness; category and date checks; freshness; warnings and failures.
- Reconciliation: input = rejected + filtered out + duplicate rows removed + retained. `retained_ids_unique` should be true.
- `curated/`: cleaned complaint-level records for Part 3, including dates, categories, source metadata and derived year/month/interval fields.
- `aggregates/`: complaint counts grouped for dashboard use.
- `quarantine/`: rejected records and retained suspicious records with reasons. Do not append quarantine records to curated records.

`pass` means the configured checks passed, not that the source is complete or all analytical assumptions are valid. `warning` requires review. A failed quality gate writes the report and outputs for inspection but signals failure; investigate before handing the run over. A zero retained count may mean the chosen period contains no selected product, or that the product label/filter needs review. Missing optional fields do not automatically mean the entire pipeline failed. The latest successful ingestion time is available when a successful source manifest is present; Part 3 owns serving refresh and loaded-count reconciliation.

## 7. Run tests and a synthetic demonstration

Acquisition tests run on the host without downloading the full dataset:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_acquisition.py -v
```

The Spark checks run in Docker and cover invalid dates and categories, filtering, duplicate handling, API precedence and replay:

```powershell
docker compose --profile processing build processing
docker compose --profile processing run --rm -v "${PWD}/tests:/app/tests:ro" --entrypoint python processing -m unittest discover -s tests -p test_processing.py -v
```

To demonstrate a known invalid row and duplicate, first make sure Silo has a `raw` bucket (the acquisition upload creates it, or create it in the console), then run:

```powershell
docker compose --profile processing run --rm -v "${PWD}/tests/fixtures:/fixtures:ro" processing --historical /fixtures/demo_historical.txt --api /fixtures/sample_api_response.json --output data/curated/feature-demo --publish
docker compose --profile processing run --rm --entrypoint python processing -m processing.inspect --output data/curated/feature-demo --rows 5
```

This synthetic demo intentionally rejects one of four records; its quality status is `fail` because the rejection rate exceeds 5%. The output is still written for inspection. The synthetic demo and a single API window do not replace validating the full historical dataset and the selected team scope.

## 8. Troubleshooting and stopping

- **Docker engine unavailable:** start Docker Desktop and wait for the engine; check `docker version` and `docker compose ps`.
- **Silo page refuses connection:** run `docker compose ps -a` and `docker compose logs --tail 30 minio`. Check credential lengths and port conflicts. Restart with `docker compose up -d minio` after correcting `.env`.
- **Unexpected credentials:** variables already set in the PowerShell session override `.env`. Clear stale `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` environment variables in that session, then restart Silo. Never paste credentials into logs or chat.
- **No raw inputs:** check the bucket, object paths and acquisition manifest. Local raw files must be uploaded before `--source minio` can see them.
- **No records retained:** inspect `filtered_out_count` and source product labels; the default Student loan filter may not occur in a small window.
- **Historical download stalls:** check network access and the CFPB source; wait for or retry the acquisition script. Do not treat a `.part` file as a completed archive.

To stop the Silo container without deleting stored data, run `docker compose stop minio`. Start it again with `docker compose up -d minio`. Do not delete Docker volumes if you need to keep the data.
