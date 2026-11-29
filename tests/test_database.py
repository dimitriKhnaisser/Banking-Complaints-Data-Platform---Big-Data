"""Tests for the Part 3 MongoDB serving layer.

Unit tests (document conversion) need nothing running. Integration tests need the project's
MongoDB from Docker Compose (``docker compose up -d mongodb``) and use a separate throwaway database,
``cfpb_test_database``, which is dropped after each test. They are skipped if MongoDB is unreachable.

Run:  python -m unittest discover -s tests -p test_database.py -v
"""
import json
import os
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from database import schema
from database.config import COMPLAINTS, LOAD_RUNS, STATS

TEST_DB = os.getenv("MONGO_TEST_DB", "cfpb_test_database")


def curated_row(complaint_id, sub_product="Federal student loan servicing", day=date(2026, 10, 5),
                state="CA", issue="Dealing with your lender or servicer", timely="Yes",
                response="Closed with explanation", company="Servicer A", days=2):
    return {
        "complaint_id": complaint_id, "date_received": day, "product": "student loan",
        "sub_product": sub_product, "issue": issue, "sub_issue": "", "company": company,
        "state": state, "zip_code": None, "submitted_via": "Web", "timely_response": timely,
        "company_response_to_consumer": response, "date_sent_to_company": day,
        "year": day.year, "month": day.month, "year_month": f"{day.year}-{day.month:02d}",
        "days_to_company": days, "source_type": "historical", "source_run_id": "",
        "ingest_date": "2026-11-26", "product_source": "Student loan", "rejection_reason": "",
        "suspicious_reason": "", "missing_date_sent_to_company": False,
    }


def write_curated(folder, rows, retained_count=None, status="pass"):
    folder = Path(folder)
    (folder / "curated").mkdir(parents=True, exist_ok=True)
    for old in (folder / "curated").glob("*.parquet"):
        old.unlink()
    pq.write_table(pa.Table.from_pylist(rows), folder / "curated" / "part-00000.parquet")
    report = {"retained_count": len(rows) if retained_count is None else retained_count,
              "status": status, "generated_at_utc": "2026-11-28T00:00:00+00:00",
              "freshness": {"latest_date_received": "2026-11-20"},
              "field_completeness": {"state": {"present": len(rows), "completeness": 1.0}}}
    (folder / "quality_report.json").write_text(json.dumps(report), encoding="utf-8")
    return folder


class DocumentConversionTests(unittest.TestCase):
    def test_loan_type_classification(self):
        self.assertEqual(schema.loan_type("Federal student loan servicing"), "Federal")
        self.assertEqual(schema.loan_type("Private student loan"), "Private")
        self.assertEqual(schema.loan_type("Non-federal student loan"), "Private")
        self.assertEqual(schema.loan_type(None), "Unspecified")
        self.assertEqual(schema.loan_type(""), "Unspecified")

    def test_issue_groups_merge_renamed_labels(self):
        self.assertEqual(schema.issue_group("Dealing with your lender or servicer"), schema.LENDER)
        self.assertEqual(schema.issue_group("Dealing with my lender or servicer"), schema.LENDER)
        self.assertEqual(schema.issue_group("Can't repay my loan"), schema.REPAYMENT)
        self.assertEqual(schema.issue_group("Can\u2019t repay my loan"), schema.REPAYMENT)  # curly apostrophe
        self.assertEqual(schema.issue_group("STRUGGLING TO REPAY YOUR LOAN"), schema.REPAYMENT)
        self.assertEqual(schema.issue_group("Incorrect information on your report"), schema.CREDIT)
        self.assertEqual(schema.issue_group("Getting a loan"), schema.GETTING)
        self.assertEqual(schema.issue_group("A label CFPB adds next year"), schema.OTHER)
        self.assertEqual(schema.issue_group(None), schema.OTHER)

    def test_document_types_and_cleaning(self):
        doc = schema.to_document(curated_row("123"))
        self.assertEqual(doc["_id"], "123")
        self.assertEqual(doc["complaint_id"], "123")
        self.assertEqual(doc["date_received"], datetime(2026, 10, 5, tzinfo=timezone.utc))
        self.assertIsNone(doc["sub_issue"])
        self.assertIsNone(doc["lineage"]["source_run_id"])
        self.assertEqual(doc["lineage"]["source_type"], "historical")
        self.assertEqual(doc["loan_type"], "Federal")
        self.assertEqual(doc["issue_group"], schema.LENDER)
        self.assertEqual(doc["issue"], "Dealing with your lender or servicer")  # original label kept
        self.assertIsInstance(doc["year"], int)

    def test_nan_and_missing_values_become_null(self):
        row = curated_row("124")
        row["days_to_company"] = float("nan")
        row["date_sent_to_company"] = None
        doc = schema.to_document(row)
        self.assertIsNone(doc["days_to_company"])
        self.assertIsNone(doc["date_sent_to_company"])

    def test_numeric_complaint_id_is_stored_as_string(self):
        self.assertEqual(schema.to_document(curated_row(9000000001))["_id"], "9000000001")

    def test_rows_without_id_or_date_are_rejected(self):
        with self.assertRaises(ValueError):
            schema.to_document(curated_row(""))
        row = curated_row("125")
        row["date_received"] = None
        with self.assertRaises(ValueError):
            schema.to_document(row)


class FakeS3:
    """Minimal stand-in for the boto3 S3 client, backed by a local folder."""

    def __init__(self, objects):
        self.objects = objects  # key -> bytes

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        return {"Contents": [{"Key": k} for k in keys], "IsTruncated": False}

    def download_file(self, bucket, key, filename):
        Path(filename).write_bytes(self.objects[key])


class SiloSourceTests(unittest.TestCase):
    def _objects(self, run_id, rows):
        with tempfile.TemporaryDirectory() as tmp:
            write_curated(tmp, rows)
            base = f"cfpb/processing/run_id={run_id}/"
            return {
                base + "quality_report.json": (Path(tmp) / "quality_report.json").read_bytes(),
                base + "curated/part-00000.parquet": (Path(tmp) / "curated" / "part-00000.parquet").read_bytes(),
                base + "quarantine/part-00000.parquet": b"not needed",
            }

    def test_latest_published_run_is_downloaded(self):
        from database.load import read_quality_report, iter_curated_rows
        from database.silo import download_run
        objects = self._objects("20261127T100000000000Z", [curated_row("1")])
        objects.update(self._objects("20261128T100000000000Z", [curated_row("1"), curated_row("2")]))
        with tempfile.TemporaryDirectory() as target:
            folder, uri, run_id = download_run(FakeS3(objects), "raw", target_dir=target)
            self.assertEqual(run_id, "20261128T100000000000Z")
            self.assertTrue(uri.endswith("run_id=20261128T100000000000Z/"))
            self.assertEqual(read_quality_report(folder)["retained_count"], 2)
            self.assertEqual(sum(len(rows) for rows in iter_curated_rows(folder)), 2)
            self.assertFalse((Path(folder) / "quarantine").exists())

    def test_specific_run_and_missing_runs(self):
        from database.silo import download_run
        objects = self._objects("20261127T100000000000Z", [curated_row("1")])
        with tempfile.TemporaryDirectory() as target:
            _, _, run_id = download_run(FakeS3(objects), "raw", run_id="20261127T100000000000Z",
                                        target_dir=target)
            self.assertEqual(run_id, "20261127T100000000000Z")
        with self.assertRaises(FileNotFoundError):
            download_run(FakeS3({}), "raw")


def _mongo_db():
    from database.config import get_client
    client = get_client(timeout_ms=2000)
    try:
        client.admin.command("ping")
        return client[TEST_DB]
    except Exception as exc:  # pragma: no cover - depends on the local environment
        client.close()
        raise unittest.SkipTest(f"MongoDB not reachable ({exc.__class__.__name__}); "
                                f"start it with: docker compose up -d mongodb")


class MongoServingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = _mongo_db()

    def setUp(self):
        self.db.client.drop_database(TEST_DB)
        self.tmp = tempfile.TemporaryDirectory()
        self.rows = [
            curated_row("1", "Federal student loan servicing", date(2026, 9, 3), "CA", timely="Yes", days=1),
            curated_row("2", "Federal student loan servicing", date(2026, 10, 4), "NY", timely="No", days=5),
            curated_row("3", "Private student loan", date(2026, 10, 7), "CA", issue="Getting a loan",
                        response="Closed with monetary relief", timely="Yes", company="Lender B", days=3),
            curated_row("4", "Non-federal student loan", date(2026, 10, 9), "TX", timely="Other", days=None),
        ]

    def tearDown(self):
        self.db.client.drop_database(TEST_DB)
        self.tmp.cleanup()

    def _load(self, rows, **kwargs):
        from database.load import load
        write_curated(self.tmp.name, rows, **{k: v for k, v in kwargs.items() if k in ("retained_count", "status")})
        options = {k: v for k, v in kwargs.items() if k in ("prune", "allow_failed_quality")}
        return load(self.db, self.tmp.name, **options)

    def test_first_load_inserts_and_reconciles(self):
        record = self._load(self.rows)
        self.assertEqual(record["status"], "pass")
        self.assertEqual(record["counts"]["inserted"], 4)
        self.assertEqual(self.db[COMPLAINTS].count_documents({}), 4)
        self.assertTrue(all(record["checks"].values()))
        self.assertEqual(self.db[LOAD_RUNS].count_documents({}), 1)

    def test_rerun_is_safe_and_creates_no_duplicates(self):
        self._load(self.rows)
        second = self._load(self.rows)
        self.assertEqual(second["counts"]["inserted"], 0)
        self.assertEqual(second["counts"]["updated"], 0)
        self.assertEqual(second["counts"]["unchanged"], 4)
        self.assertEqual(self.db[COMPLAINTS].count_documents({}), 4)

    def test_changed_record_is_updated_and_removed_record_is_pruned(self):
        self._load(self.rows)
        changed = [dict(row) for row in self.rows[:3]]
        changed[0]["state"] = "WA"
        record = self._load(changed)
        self.assertEqual(record["counts"]["updated"], 1)
        self.assertEqual(record["counts"]["pruned"], 1)
        self.assertEqual(self.db[COMPLAINTS].find_one({"_id": "1"})["state"], "WA")
        self.assertIsNone(self.db[COMPLAINTS].find_one({"_id": "4"}))
        self.assertEqual(record["status"], "pass")

    def test_unique_index_rejects_duplicate_complaint_id(self):
        from pymongo.errors import DuplicateKeyError
        self._load(self.rows)
        duplicate = schema.to_document(self.rows[0])
        duplicate["_id"] = "different-object-id"
        with self.assertRaises(DuplicateKeyError):
            self.db[COMPLAINTS].insert_one(duplicate)

    def test_schema_validator_rejects_bad_document(self):
        from pymongo.errors import WriteError
        self._load(self.rows)
        bad = schema.to_document(curated_row("99"))
        bad["date_received"] = "2026-10-05"  # a string instead of a BSON date
        with self.assertRaises(WriteError):
            self.db[COMPLAINTS].insert_one(bad)

    def test_reconciliation_fails_when_spark_count_differs(self):
        record = self._load(self.rows, retained_count=5)
        self.assertEqual(record["status"], "fail")
        self.assertFalse(record["checks"]["spark_retained_equals_rows_read"])

    def test_failed_quality_report_is_not_loaded(self):
        from database.load import LoadError
        with self.assertRaises(LoadError):
            self._load(self.rows, status="fail")
        self.assertEqual(self.db[COMPLAINTS].count_documents({}), 0)

    def test_aggregates_match_complaints_and_refresh_after_change(self):
        self._load(self.rows)
        from database.aggregates import stats_total
        self.assertEqual(stats_total(self.db), 4)
        october_federal = sum(d["complaint_count"] for d in self.db[STATS].find(
            {"loan_type": "Federal", "year_month": "2026-10"}))
        self.assertEqual(october_federal, 1)
        self._load(self.rows[:2])
        self.assertEqual(stats_total(self.db), 2)
        self.assertEqual(self.db[STATS].count_documents({"loan_type": "Private"}), 0)

    def test_queries_return_expected_values(self):
        from database.queries import run_query, freshness
        self._load(self.rows)
        timely = {r["loan_type"]: r for r in run_query(self.db, "q4_timely_rate_by_loan_type")}
        self.assertEqual(timely["Federal"]["timely_rate"], 0.5)
        self.assertEqual(timely["Private"]["timely_yes"], 1)
        self.assertEqual(timely["Private"]["excluded_other_or_missing"], 1)
        monthly = run_query(self.db, "q1_monthly_volume_by_loan_type", date_from="2026-10", date_to="2026-10")
        self.assertEqual(sum(r["complaints"] for r in monthly), 3)
        states = run_query(self.db, "q5_state_distribution_by_loan_type", loan_types=["Federal"])
        self.assertEqual({r["state"]: r["complaints"] for r in states}, {"CA": 1, "NY": 1})
        self.assertEqual({r["state"]: r["share"] for r in states}, {"CA": 0.5, "NY": 0.5})
        issues = run_query(self.db, "q2b_detailed_issue_mix_by_loan_type", loan_types=["Private"])
        self.assertAlmostEqual(sum(r["share"] for r in issues), 1.0)
        groups = {r["issue_group"]: r["complaints"]
                  for r in run_query(self.db, "q2_issue_group_mix_by_loan_type", loan_types=["Private"])}
        self.assertEqual(groups, {schema.LENDER: 1, schema.GETTING: 1})
        responses = run_query(self.db, "q3_response_mix_by_loan_type", loan_types=["Private"])
        self.assertEqual({r["company_response_to_consumer"]: r["complaints"] for r in responses},
                         {"Closed with explanation": 1, "Closed with monetary relief": 1})
        channels = run_query(self.db, "q6_channel_mix_by_loan_type")
        self.assertEqual({(r["loan_type"], r["submitted_via"]): r["complaints"] for r in channels},
                         {("Federal", "Web"): 2, ("Private", "Web"): 2})
        sub_issues = run_query(self.db, "q2c_sub_issue_mix_by_loan_type", loan_types=["Federal"])
        self.assertEqual({r["sub_issue"] for r in sub_issues}, {"No sub-issue"})
        companies = run_query(self.db, "q8_companies_by_volume")
        servicer = companies[0]
        self.assertEqual(servicer["company"], "Servicer A")
        self.assertEqual((servicer["complaints"], servicer["federal"], servicer["private"]), (3, 2, 1))
        self.assertEqual(servicer["timely_rate"], 0.5)          # 1 Yes, 1 No, 1 Other excluded
        self.assertEqual(servicer["avg_days_to_company"], 3.0)  # (1 + 5) / 2; missing interval ignored
        self.assertEqual(freshness(self.db)["complaints_loaded"], 4)

    def test_missing_values_are_labelled_and_filterable(self):
        from database.queries import run_query
        rows = [dict(row) for row in self.rows]
        rows[0]["state"] = None
        rows[1]["submitted_via"] = ""
        self._load(rows)
        states = {r["state"]: r["complaints"]
                  for r in run_query(self.db, "q5_state_distribution_by_loan_type", loan_types=["Federal"])}
        self.assertEqual(states, {"Missing": 1, "NY": 1})
        channels = {r["submitted_via"]: r["complaints"]
                    for r in run_query(self.db, "q6_channel_mix_by_loan_type", loan_types=["Federal"])}
        self.assertEqual(channels, {"Missing": 1, "Web": 1})
        # "Missing" filters the aggregate (label) and the complaint collection (null) the same way
        from_stats = run_query(self.db, "q4_timely_rate_by_loan_type", states=["Missing"])
        from_complaints = run_query(self.db, "q4_timely_rate_by_loan_type", states=["Missing"], source="complaints")
        self.assertEqual(from_stats, from_complaints)
        self.assertEqual(sum(r["complaints"] for r in from_stats), 1)

    def test_interval_counts_separate_valid_negative_and_missing(self):
        rows = self.rows + [curated_row("8", day=date(2026, 10, 12), days=-2), curated_row("9", days=0)]
        self._load(rows)
        totals = list(self.db[STATS].aggregate([{"$group": {
            "_id": None, "valid": {"$sum": "$days_valid_n"}, "valid_sum": {"$sum": "$days_valid_sum"},
            "negative": {"$sum": "$days_negative_n"}, "missing": {"$sum": "$days_missing_n"}}}]))[0]
        self.assertEqual((totals["valid"], totals["negative"], totals["missing"]), (4, 1, 1))
        self.assertEqual(totals["valid_sum"], 1 + 5 + 3 + 0)  # the negative interval is not added

    def test_referral_interval_query(self):
        from database.queries import run_query
        rows = self.rows + [curated_row("8", day=date(2026, 10, 12), days=-2), curated_row("9", days=0)]
        self._load(rows)
        federal = {r["loan_type"]: r for r in run_query(self.db, "q7_referral_interval_by_loan_type")}["Federal"]
        self.assertEqual(federal["complaints"], 4)  # rows 1, 2, 8, 9
        self.assertEqual((federal["valid_intervals"], federal["negative_intervals"],
                          federal["missing_intervals"]), (3, 1, 0))
        self.assertEqual(federal["avg_days"], 2.0)  # (1 + 5 + 0) / 3
        self.assertEqual(federal["same_day_share"], round(1 / 3, 4))
        self.assertEqual(federal["max_days"], 5)

    def test_partial_periods_and_yearly_change_are_flagged(self):
        from database.queries import run_query
        rows = self.rows + [curated_row("10", day=date(2025, 3, 1))]
        self._load(rows)
        monthly = {(r["year_month"], r["loan_type"]): r["partial"]
                   for r in run_query(self.db, "q1_monthly_volume_by_loan_type")}
        self.assertTrue(monthly[("2026-10", "Federal")])    # data ends 2026-10-09
        self.assertFalse(monthly[("2026-09", "Federal")])
        yearly = {(r["year"], r["loan_type"]): r for r in run_query(self.db, "q1b_yearly_volume_by_loan_type")}
        self.assertTrue(yearly[(2026, "Federal")]["partial"])
        self.assertIsNone(yearly[(2026, "Federal")]["change_from_previous_year"])  # partial: not compared
        closed = run_query(self.db, "q1_monthly_volume_by_loan_type", date_to="2026-09")
        self.assertFalse(any(r["partial"] for r in closed))

    def test_company_and_sub_issue_filters_use_complaint_collection(self):
        from database.queries import pipeline_for, run_query
        self._load(self.rows)
        collection, _, _ = pipeline_for("q4_timely_rate_by_loan_type", companies=["Lender B"])
        self.assertEqual(collection, COMPLAINTS)
        self.assertEqual(pipeline_for("q4_timely_rate_by_loan_type")[0], STATS)
        rows = run_query(self.db, "q4_timely_rate_by_loan_type", companies=["Lender B"])
        self.assertEqual([(r["loan_type"], r["complaints"]) for r in rows], [("Private", 1)])

    def test_stats_and_complaints_give_identical_results(self):
        from database.queries import QUERIES, run_query
        self._load(self.rows)
        for name, (_, preferred) in QUERIES.items():
            if preferred == "stats":
                self.assertEqual(run_query(self.db, name), run_query(self.db, name, source="complaints"), name)

    def test_spark_quality_is_stored_for_the_dashboard(self):
        from database.queries import freshness
        record = self._load(self.rows)
        self.assertEqual(record["spark_quality"]["field_completeness"]["state"]["completeness"], 1.0)
        fresh = freshness(self.db)
        self.assertEqual(fresh["field_completeness"]["state"]["completeness"], 1.0)
        self.assertEqual(fresh["spark_quality_status"], "pass")
        self.assertEqual(fresh["latest_date_received"], datetime(2026, 10, 9, tzinfo=timezone.utc))

    def test_renamed_issues_are_counted_together(self):
        from database.queries import run_query
        rows = self.rows + [curated_row("5", issue="Dealing with my lender or servicer")]
        record = self._load(rows)
        self.assertEqual(record["issue_grouping"]["unmapped_issues"], [])
        federal = {r["issue_group"]: r["complaints"]
                   for r in run_query(self.db, "q2_issue_group_mix_by_loan_type", loan_types=["Federal"])}
        self.assertEqual(federal[schema.LENDER], 3)  # "your" x2 + "my" x1 in one group

    def test_unknown_issue_label_is_reported(self):
        record = self._load(self.rows + [curated_row("6", issue="Brand new CFPB issue")])
        self.assertEqual(record["issue_grouping"]["unmapped_issues"], ["Brand new CFPB issue"])

    def test_comparisons_start_in_february_2016_by_default(self):
        from database.queries import run_query
        rows = self.rows + [curated_row("7", "Non-federal student loan", date(2015, 6, 1), "CA")]
        self._load(rows)
        default = run_query(self.db, "q4_timely_rate_by_loan_type")
        self.assertEqual(sum(r["complaints"] for r in default), 4)  # the 2015 complaint is left out
        full = run_query(self.db, "q4_timely_rate_by_loan_type", full_history=True)
        self.assertEqual(sum(r["complaints"] for r in full), 5)
        explicit = run_query(self.db, "q4_timely_rate_by_loan_type", date_from="2015-01")
        self.assertEqual(sum(r["complaints"] for r in explicit), 5)
        self.assertEqual(self.db[COMPLAINTS].count_documents({}), 5)  # nothing is deleted

    def test_evidence_export_writes_all_artefacts(self):
        from database.export_evidence import export
        self._load(self.rows)
        self._load(self.rows)
        with tempfile.TemporaryDirectory() as out, tempfile.TemporaryDirectory() as runs:
            (Path(runs) / "index_benchmark.md").write_text("# benchmark\n", encoding="utf-8")
            folder, copied = export(self.db, out, runs)
            names = sorted(path.name for path in Path(folder).iterdir())
            self.assertEqual(names, ["01_collections_indexes.json", "02_data_dictionary.md",
                                     "03_issue_group_mapping.md", "04_sample_documents.json",
                                     "05_load_history.json", "06_query_examples.md", "07_query_results.json",
                                     "08_index_benchmark.md", "README.md"])
            collections = json.loads((Path(folder) / "01_collections_indexes.json").read_text(encoding="utf-8"))
            self.assertEqual(collections[COMPLAINTS]["documents"], 4)
            self.assertIn("uniq_complaint_id", [index["name"] for index in collections[COMPLAINTS]["indexes"]])
            self.assertIsNotNone(collections[COMPLAINTS]["validator"])
            history = json.loads((Path(folder) / "05_load_history.json").read_text(encoding="utf-8"))
            self.assertEqual([run["counts"]["inserted"] for run in history], [4, 0])
            readme = (Path(folder) / "README.md").read_text(encoding="utf-8")
            self.assertIn("reruns with 0 inserted and 0 updated | 2 / 1", readme)
            self.assertIn('"$date"', (Path(folder) / "06_query_examples.md").read_text(encoding="utf-8"))

    def test_empty_filter_selection_returns_no_rows(self):
        from database.queries import run_query
        self._load(self.rows)
        self.assertEqual(run_query(self.db, "q4_timely_rate_by_loan_type", states=["ZZ"]), [])

    def test_dashboard_filter_uses_index(self):
        from database.benchmark import explain
        from database.queries import build_match
        self._load(self.rows)
        plan = explain(self.db, COMPLAINTS, [build_match("date_received", "2026-10", "2026-10",
                                                         loan_types=["Federal"])])
        self.assertEqual(plan["scan"], "IXSCAN")
        self.assertIn("loan_type_date", plan["indexes_used"])


if __name__ == "__main__":
    unittest.main()
