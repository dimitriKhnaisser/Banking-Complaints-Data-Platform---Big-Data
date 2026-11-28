"""Tests for the Part 3 MongoDB serving layer.

Unit tests (document conversion) need nothing running. Integration tests need the project's
MongoDB from Docker Compose (``docker compose up -d mongodb``) and use a separate throwaway database,
``cfpb_test_serving``, which is dropped after each test. They are skipped if MongoDB is unreachable.

Run:  python -m unittest discover -s tests -p test_serving.py -v
"""
import json
import os
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from serving import schema
from serving.config import COMPLAINTS, LOAD_RUNS, STATS

TEST_DB = os.getenv("MONGO_TEST_DB", "cfpb_test_serving")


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
              "freshness": {"latest_date_received": "2026-11-20"}}
    (folder / "quality_report.json").write_text(json.dumps(report), encoding="utf-8")
    return folder


class DocumentConversionTests(unittest.TestCase):
    def test_loan_type_classification(self):
        self.assertEqual(schema.loan_type("Federal student loan servicing"), "Federal")
        self.assertEqual(schema.loan_type("Private student loan"), "Private")
        self.assertEqual(schema.loan_type("Non-federal student loan"), "Private")
        self.assertEqual(schema.loan_type(None), "Unspecified")
        self.assertEqual(schema.loan_type(""), "Unspecified")

    def test_document_types_and_cleaning(self):
        doc = schema.to_document(curated_row("123"))
        self.assertEqual(doc["_id"], "123")
        self.assertEqual(doc["complaint_id"], "123")
        self.assertEqual(doc["date_received"], datetime(2026, 10, 5, tzinfo=timezone.utc))
        self.assertIsNone(doc["sub_issue"])
        self.assertIsNone(doc["lineage"]["source_run_id"])
        self.assertEqual(doc["lineage"]["source_type"], "historical")
        self.assertEqual(doc["loan_type"], "Federal")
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


def _mongo_db():
    from serving.config import get_client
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
        from serving.load import load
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
        from serving.load import LoadError
        with self.assertRaises(LoadError):
            self._load(self.rows, status="fail")
        self.assertEqual(self.db[COMPLAINTS].count_documents({}), 0)

    def test_aggregates_match_complaints_and_refresh_after_change(self):
        self._load(self.rows)
        from serving.aggregates import stats_total
        self.assertEqual(stats_total(self.db), 4)
        october_federal = sum(d["complaint_count"] for d in self.db[STATS].find(
            {"loan_type": "Federal", "year_month": "2026-10"}))
        self.assertEqual(october_federal, 1)
        self._load(self.rows[:2])
        self.assertEqual(stats_total(self.db), 2)
        self.assertEqual(self.db[STATS].count_documents({"loan_type": "Private"}), 0)

    def test_queries_return_expected_values(self):
        from serving.queries import run_query, freshness
        self._load(self.rows)
        timely = {r["loan_type"]: r for r in run_query(self.db, "q4_timely_rate_by_loan_type")}
        self.assertEqual(timely["Federal"]["timely_rate"], 0.5)
        self.assertEqual(timely["Private"]["timely_yes"], 1)
        self.assertEqual(timely["Private"]["excluded_other_or_missing"], 1)
        monthly = run_query(self.db, "q1_monthly_volume_by_loan_type", date_from="2026-10", date_to="2026-10")
        self.assertEqual(sum(r["complaints"] for r in monthly), 3)
        states = run_query(self.db, "q5_top_states", loan_types=["Federal"])
        self.assertEqual({r["state"]: r["complaints"] for r in states}, {"CA": 1, "NY": 1})
        issues = run_query(self.db, "q2_issue_mix_by_loan_type", loan_types=["Private"])
        self.assertAlmostEqual(sum(r["share"] for r in issues), 1.0)
        companies = run_query(self.db, "q6_top_companies_by_timeliness")
        self.assertEqual(companies[0]["company"], "Servicer A")
        servicer = companies[0]
        self.assertEqual(servicer["complaints"], 3)
        self.assertEqual(servicer["timely_rate"], 0.5)          # 1 Yes, 1 No, 1 Other excluded
        self.assertEqual(servicer["avg_days_to_company"], 3.0)  # (1 + 5) / 2; missing delay ignored
        self.assertEqual(servicer["same_day_referral_share"], 0.0)
        self.assertEqual(freshness(self.db)["complaints_loaded"], 4)

    def test_empty_filter_selection_returns_no_rows(self):
        from serving.queries import run_query
        self._load(self.rows)
        self.assertEqual(run_query(self.db, "q4_timely_rate_by_loan_type", states=["ZZ"]), [])

    def test_dashboard_filter_uses_index(self):
        from serving.benchmark import explain
        from serving.queries import build_match
        self._load(self.rows)
        plan = explain(self.db, COMPLAINTS, [build_match("date_received", "2026-10", "2026-10",
                                                         loan_types=["Federal"])])
        self.assertEqual(plan["scan"], "IXSCAN")
        self.assertIn("loan_type_date", plan["indexes_used"])


if __name__ == "__main__":
    unittest.main()
