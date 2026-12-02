import csv
import json
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from processing.curate import _parse_date, curate, read_sources, save_quality_report


class ProcessingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .appName("processing-tests")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_api_fixture_and_synthetic_csv_detect_invalid_and_duplicate_records(self):
        fixture = Path(__file__).parent / "fixtures" / "sample_api_response.json"
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "historical.csv"
            columns = ["Complaint ID", "Date received", "Product", "Sub-product",
                       "Issue", "Company", "State", "Date sent to company"]
            rows = [
                ["9000000001", "2026-11-20", "Student loan", "Federal student loan servicing",
                 "Dealing with your lender or servicer", "Older company value", "CA", "2026-11-22"],
                ["9000000002", "not-a-date", "Student loan", "Servicing", "Payment", "Example", "NY", ""],
                ["9000000003", "2026-11-19", "Credit card", "", "Payment", "Example", "NY", "2026-11-20"],
            ]
            with csv_path.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(columns)
                writer.writerows(rows)

            raw = read_sources(self.spark, str(csv_path), str(fixture))
            curated, quarantine, report = curate(raw)
            retained = curated.select("complaint_id", "company", "year_month", "timely_response", "company_response_to_consumer").collect()
            rejected_count = quarantine.filter("record_status = 'rejected'").count()
            replayed, _, replay_report = curate(raw)
            replayed_count = replayed.count()

        self.assertEqual(len(retained), 1)
        self.assertEqual(retained[0]["complaint_id"], "9000000001")
        self.assertEqual(retained[0]["company"], "Example Servicer")
        self.assertEqual(retained[0]["year_month"], "2026-11")
        self.assertEqual(retained[0]["timely_response"], "Yes")
        self.assertEqual(retained[0]["company_response_to_consumer"], "Closed with explanation")
        self.assertEqual(report["input_count"], 4)
        self.assertEqual(report["rejected_count"], 1)
        self.assertEqual(report["filtered_out_count"], 1)
        self.assertEqual(report["duplicate_row_count"], 1)
        self.assertTrue(report["retained_ids_unique"])
        self.assertEqual(report["retained_duplicate_complaint_id_count"], 0)
        self.assertNotIn("curated_complaint_ids_not_unique", report["failures"])
        self.assertEqual(report["date_validity"]["invalid_date_received_count"], 1)
        self.assertEqual(report["conflicting_complaint_id_count"], 1)
        self.assertEqual(rejected_count, 1)
        self.assertEqual(replayed_count, 1)
        self.assertEqual(replay_report["duplicate_row_count"], report["duplicate_row_count"])

    def test_invalid_categories_and_negative_interval_are_reported(self):
        raw = self.spark.createDataFrame([
            ("101", "2026-01-03", "Student loan", "Payment", "xx", "perhaps", "2026-01-01"),
            ("102", "2026-01-03", "Student loan", "Payment", "ca", "yes", None),
        ], ["complaint_id", "date_received", "product", "issue", "state",
            "timely_response", "date_sent_to_company"])
        curated, quarantine, report = curate(raw)
        rows = {row.complaint_id: row for row in curated.select(
            "complaint_id", "state", "timely_response", "suspicious_reason").collect()}
        self.assertEqual(rows["102"].state, "CA")
        self.assertEqual(rows["102"].timely_response, "Yes")
        self.assertIn("invalid_state", rows["101"].suspicious_reason)
        self.assertIn("invalid_timely_response", rows["101"].suspicious_reason)
        self.assertIn("negative_referral_interval", rows["101"].suspicious_reason)
        self.assertEqual(quarantine.filter("record_status = 'suspicious'").count(), 1)
        self.assertEqual(report["categorical_validity"]["state"]["count"], 1)
        self.assertEqual(report["categorical_validity"]["timely_response"]["count"], 1)
        self.assertEqual(report["date_validity"]["negative_referral_interval_count"], 1)

    def test_api_utc_timestamp_is_parsed_as_receipt_date(self):
        from pyspark.sql import functions as F
        frame = self.spark.createDataFrame([
            ("2026-11-25T07:32:00.000Z",), ("11/25/2026",), ("invalid",)
        ], ["value"])
        dates = [str(row.date) if row.date else None for row in
                 frame.select(_parse_date(F.col("value")).alias("date")).collect()]
        self.assertEqual(dates, ["2026-11-25", "2026-11-25", None])

    def test_pages_from_failed_api_runs_are_not_processed(self):
        fixture = Path(__file__).parent / "fixtures" / "sample_api_response.json"
        with tempfile.TemporaryDirectory() as temp_dir:
            pages = []
            for run_id, outcome in (("good", "success"), ("bad", "failed")):
                run_dir = Path(temp_dir) / f"run_id={run_id}"
                run_dir.mkdir()
                page = run_dir / "response_00001.json"
                page.write_text(fixture.read_text(encoding="utf-8"), encoding="utf-8")
                (run_dir / "manifest.json").write_text(
                    json.dumps({"run_id": run_id, "outcome": outcome}), encoding="utf-8")
                pages.append(str(page))

            raw = read_sources(self.spark, [], pages)
            sources = [row.source_file for row in raw.select("source_file").collect()]

        self.assertEqual(len(sources), 1)
        self.assertIn("run_id=good", sources[0])

    def test_quality_report_is_kept_per_run(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output, quality = Path(temp_dir) / "curated", Path(temp_dir) / "quality"
            save_quality_report({"run_id": "first", "status": "pass"}, output, quality)
            save_quality_report({"run_id": "second", "status": "warning"}, output, quality)

            latest = json.loads((output / "quality_report.json").read_text(encoding="utf-8"))
            kept = sorted(path.parent.name for path in quality.glob("run_id=*/quality_report.json"))

        self.assertEqual(latest["run_id"], "second")
        self.assertEqual(kept, ["run_id=first", "run_id=second"])


if __name__ == "__main__":
    unittest.main()
