"""Tests for the Part 5 Streamlit dashboard (dashboard/app.py).

The dashboard is run headlessly with Streamlit's AppTest. MongoDB is replaced with a fake that
returns small, known query results, so no database needs to be running. The tests cover the
brief's dashboard checks: normal rendering, empty selection, database unavailable, empty
database and resetting the filters. They need streamlit and are skipped without it.

Run:  python -m unittest discover -s tests -p test_dashboard.py -v
"""
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

try:
    import streamlit as st
    from pymongo.errors import ServerSelectionTimeoutError
    from streamlit.testing.v1 import AppTest
except ImportError:  # pragma: no cover
    st = None

APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")

FRESHNESS = {
    "first_date_received": datetime(2016, 2, 1, tzinfo=timezone.utc),
    "latest_date_received": datetime(2026, 11, 24, tzinfo=timezone.utc),
    "serving_refresh_utc": datetime(2026, 11, 28, 20, 25, tzinfo=timezone.utc),
    "last_load_run_id": "run-1",
    "last_load_source": "test",
    "complaints_loaded": 100,
    "spark_quality_status": "warning",
    "spark_warnings": ["suspicious_records_present"],
    "latest_successful_ingestion_utc": "2026-11-28T17:29:53+00:00",
    "field_completeness": {"state": {"present": 99, "missing": 1, "completeness": 0.99}},
}

RESULTS = {
    "q1_monthly_volume_by_loan_type": [
        {"year_month": "2026-10", "loan_type": "Federal", "complaints": 40, "partial": False},
        {"year_month": "2026-11", "loan_type": "Federal", "complaints": 30, "partial": True},
        {"year_month": "2026-11", "loan_type": "Private", "complaints": 30, "partial": True},
    ],
    "q1b_yearly_volume_by_loan_type": [
        {"year": 2026, "loan_type": "Federal", "complaints": 70, "partial": True,
         "change_from_previous_year": None},
        {"year": 2026, "loan_type": "Private", "complaints": 30, "partial": True,
         "change_from_previous_year": None},
    ],
    "q2_issue_group_mix_by_loan_type": [
        {"loan_type": "Federal", "issue_group": "Dealing with lender or servicer", "complaints": 70,
         "group_total": 70, "share": 1.0},
        {"loan_type": "Private", "issue_group": "Repayment difficulty", "complaints": 30,
         "group_total": 30, "share": 1.0},
    ],
    "q2b_detailed_issue_mix_by_loan_type": [
        {"loan_type": "Federal", "issue": "Dealing with your lender or servicer", "complaints": 70,
         "group_total": 70, "share": 1.0},
        {"loan_type": "Private", "issue": "Struggling to repay your loan", "complaints": 30,
         "group_total": 30, "share": 1.0},
    ],
    "q3_response_mix_by_loan_type": [
        {"loan_type": "Federal", "company_response_to_consumer": "Closed with explanation",
         "complaints": 70, "group_total": 70, "share": 1.0},
        {"loan_type": "Private", "company_response_to_consumer": "Closed with explanation",
         "complaints": 30, "group_total": 30, "share": 1.0},
    ],
    "q4_timely_rate_by_loan_type": [
        {"loan_type": "Federal", "complaints": 70, "timely_yes": 60, "timely_no": 10,
         "excluded_other_or_missing": 0, "timely_rate": 0.8571},
        {"loan_type": "Private", "complaints": 30, "timely_yes": 30, "timely_no": 0,
         "excluded_other_or_missing": 0, "timely_rate": 1.0},
    ],
    "q5_state_distribution_by_loan_type": [
        {"loan_type": "Federal", "state": "CA", "complaints": 60, "group_total": 70, "share": 0.857},
        {"loan_type": "Federal", "state": "Missing", "complaints": 8, "group_total": 70, "share": 0.114},
        {"loan_type": "Federal", "state": "UNITED STATES MINOR OUTLYING ISLANDS", "complaints": 2,
         "group_total": 70, "share": 0.029},
        {"loan_type": "Private", "state": "NY", "complaints": 30, "group_total": 30, "share": 1.0},
    ],
    "q6_channel_mix_by_loan_type": [
        {"loan_type": "Federal", "submitted_via": "Web", "complaints": 70, "group_total": 70, "share": 1.0},
        {"loan_type": "Private", "submitted_via": "Web", "complaints": 30, "group_total": 30, "share": 1.0},
    ],
    "q7_referral_interval_by_loan_type": [
        {"loan_type": "Federal", "complaints": 70, "valid_intervals": 68, "negative_intervals": 1,
         "missing_intervals": 1, "avg_days": 2.2, "median_days": 0.0, "p90_days": 4.0,
         "max_days": 20, "same_day_share": 0.84},
    ],
    "q8_companies_by_volume": [
        {"company": "Servicer A", "complaints": 70, "federal": 70, "private": 0, "timely_yes": 60,
         "timely_no": 10, "timely_rate": 0.8571, "avg_days_to_company": 2.2},
    ],
}

DISTINCT = {
    "loan_type": ["Federal", "Private"],
    "state": ["CA", "Missing", "NY", "UNITED STATES MINOR OUTLYING ISLANDS"],
    "issue_group": ["Dealing with lender or servicer", "Repayment difficulty"],
    "submitted_via": ["Web"],
    "company": ["Servicer A", None],
}


def fake_db(ping_error=None):
    db = MagicMock()
    db.__getitem__.return_value.distinct.side_effect = lambda field: DISTINCT.get(field, [])
    if ping_error:
        db.client.admin.command.side_effect = ping_error
    return db


@unittest.skipIf(st is None, "streamlit is required")
class DashboardTests(unittest.TestCase):
    def setUp(self):
        # Streamlit caches survive between AppTest runs in one process.
        st.cache_data.clear()
        st.cache_resource.clear()

    def run_app(self, db=None, results=RESULTS, freshness=FRESHNESS):
        def run_query(_db, name, **_filters):
            return [dict(row) for row in results.get(name, [])]

        with patch("database.config.get_client", return_value=MagicMock()), \
             patch("database.config.get_db", return_value=db or fake_db()), \
             patch("database.queries.run_query", side_effect=run_query), \
             patch("database.queries.freshness", return_value=freshness):
            app = AppTest.from_file(APP, default_timeout=60)
            app.run()
            return app

    def test_renders_all_views_with_data(self):
        app = self.run_app()
        self.assertEqual(len(app.exception), 0, [e.value for e in app.exception])
        self.assertEqual(len(app.error), 0)
        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Total complaints"], "100")
        self.assertEqual(metrics["Timely responses"], "90")
        self.assertEqual(metrics["Timely response rate"], "90.00%")
        self.assertEqual(metrics["Pipeline quality status"], "Warning")
        headers = [header.value for header in app.header]
        self.assertIn("1. How do complaint volumes change over time?", headers)
        self.assertIn("6. How long does CFPB take to send complaints to companies?", headers)
        self.assertIn("Interpretation and limitations", headers)

    def test_missing_and_invalid_states_are_counted_not_charted(self):
        app = self.run_app()
        captions = " ".join(caption.value for caption in app.caption)
        self.assertIn("8 complaints with no state and 2 with a value that is not", captions)

    def test_empty_selection_shows_a_warning(self):
        app = self.run_app(results={})
        self.assertEqual(len(app.exception), 0)
        self.assertTrue(any("No complaints match" in w.value for w in app.warning))

    def test_database_unavailable_shows_a_message(self):
        app = self.run_app(db=fake_db(ServerSelectionTimeoutError("no server")))
        self.assertEqual(len(app.exception), 0)
        self.assertTrue(any("database is unavailable" in e.value for e in app.error))

    def test_empty_database_shows_a_message(self):
        app = self.run_app(freshness={**FRESHNESS, "complaints_loaded": 0, "latest_date_received": None})
        self.assertEqual(len(app.exception), 0)
        self.assertTrue(any("contains no complaint records" in w.value for w in app.warning))

    def test_reset_clears_the_filters(self):
        app = self.run_app()
        with patch("database.config.get_client", return_value=MagicMock()), \
             patch("database.config.get_db", return_value=fake_db()), \
             patch("database.queries.run_query",
                   side_effect=lambda _db, name, **_f: [dict(r) for r in RESULTS.get(name, [])]), \
             patch("database.queries.freshness", return_value=FRESHNESS):
            app.multiselect(key="filter_loan_type").select("Federal").run()
            self.assertEqual(app.multiselect(key="filter_loan_type").value, ["Federal"])
            app.button[0].click().run()
            self.assertEqual(app.multiselect(key="filter_loan_type").value, [])
            self.assertEqual(len(app.exception), 0)

    def test_detailed_issue_labels_toggle(self):
        app = self.run_app()
        with patch("database.config.get_client", return_value=MagicMock()), \
             patch("database.config.get_db", return_value=fake_db()), \
             patch("database.queries.run_query",
                   side_effect=lambda _db, name, **_f: [dict(r) for r in RESULTS.get(name, [])]), \
             patch("database.queries.freshness", return_value=FRESHNESS):
            app.toggle[0].set_value(True).run()
            self.assertEqual(len(app.exception), 0)


if __name__ == "__main__":
    unittest.main()
