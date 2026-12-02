"""Tests for the Part 4 analysis script (analytics/analysis.py).

Each test writes a small curated Parquet sample, runs the script on it exactly as a user would,
and checks the CSV outputs. They need pandas and pyarrow and are skipped without them.

Run:  python -m unittest discover -s tests -p test_analytics.py -v
"""
import subprocess
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

try:
    import pandas as pd
    import pyarrow  # noqa: F401
    import database.queries  # noqa: F401  (analysis.py reuses the Part 3 rules)
except ImportError:  # pragma: no cover
    pd = None

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "analytics" / "analysis.py"


def row(complaint_id, sub_product="Federal student loan servicing", day=date(2026, 10, 5),
        state="CA", issue="Dealing with your lender or servicer", timely="Yes",
        suspicious="", days=2):
    return {
        "complaint_id": str(complaint_id), "date_received": day, "sub_product": sub_product,
        "issue": issue, "company_response_to_consumer": "Closed with explanation",
        "timely_response": timely, "days_to_company": days,
        "year_month": f"{day.year}-{day.month:02d}", "state": state, "submitted_via": "Web",
        "suspicious_reason": suspicious, "missing_date_sent_to_company": False,
    }


@unittest.skipIf(pd is None, "pandas, pyarrow and the Part 3 packages are required")
class AnalysisScriptTests(unittest.TestCase):
    def temp_dir(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def run_analysis(self, rows, *extra):
        temp = self.temp_dir()
        source = temp / "curated"
        source.mkdir()
        pd.DataFrame(rows).to_parquet(source / "part-00000.parquet", index=False)
        output = temp / "outputs"
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "--input", str(source), "--output", str(output), *extra],
            capture_output=True, text=True, cwd=ROOT,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return output, result.stdout

    def read(self, output, name):
        return pd.read_csv(output / name)

    def test_non_federal_is_counted_as_private_like_mongodb(self):
        output, _ = self.run_analysis([
            row(1),
            row(2, sub_product="Private student loan"),
            row(3, sub_product="Non-federal student loan"),
        ])
        summary = self.read(output, "00_category_summary.csv").set_index("loan_type")
        self.assertEqual(sorted(summary.index), ["Federal", "Private"])
        self.assertEqual(summary.loc["Private", "distinct_complaints"], 2)

    def test_complaints_before_february_2016_are_excluded_by_default(self):
        rows = [row(1, day=date(2015, 6, 1)), row(2, day=date(2016, 2, 1)), row(3)]
        output, stdout = self.run_analysis(rows)
        self.assertEqual(self.read(output, "00_category_summary.csv")["distinct_complaints"].sum(), 2)
        self.assertIn("1 earlier complaints excluded", stdout)

        output, _ = self.run_analysis(rows, "--full-history")
        self.assertEqual(self.read(output, "00_category_summary.csv")["distinct_complaints"].sum(), 3)

    def test_invalid_states_are_excluded_even_with_combined_reasons(self):
        output, stdout = self.run_analysis([
            row(1, state="CA"),
            row(2, state="XX", suspicious="invalid_state"),
            row(3, state="ZZ", suspicious="invalid_state;negative_referral_interval", days=-1),
            row(4, state=None),
        ])
        states = self.read(output, "06_state_distribution.csv")
        self.assertEqual(states["state"].tolist(), ["CA"])
        self.assertIn("1 complaints with no state and 2 with an invalid state value", stdout)

    def test_renamed_issue_labels_are_grouped(self):
        output, _ = self.run_analysis([
            row(1, issue="Struggling to repay your loan"),
            row(2, issue="Can't repay my loan"),
            row(3, issue="Dealing with your lender or servicer"),
        ])
        grouped = self.read(output, "02_issue_distribution.csv").set_index("issue_group")
        self.assertEqual(grouped.loc["Repayment difficulty", "complaint_count"], 2)
        detailed = self.read(output, "02b_issue_distribution_detailed.csv")
        self.assertEqual(len(detailed), 3)

    def test_timely_rate_uses_only_yes_and_no(self):
        output, _ = self.run_analysis([
            row(1, timely="Yes"), row(2, timely="Yes"), row(3, timely="No"), row(4, timely=None),
        ])
        timely = self.read(output, "04_timely_response.csv").set_index("loan_type")
        self.assertEqual(timely.loc["Federal", "valid_total"], 3)
        self.assertAlmostEqual(timely.loc["Federal", "timely_percentage"], 200 / 3)

    def test_negative_referral_intervals_are_excluded(self):
        output, _ = self.run_analysis([row(1, days=2), row(2, days=4), row(3, days=-3)])
        intervals = self.read(output, "05_referral_intervals.csv").set_index("loan_type")
        self.assertEqual(intervals.loc["Federal", "valid_records"], 2)
        self.assertEqual(intervals.loc["Federal", "minimum_days"], 2)

    def test_duplicate_complaint_ids_stop_the_analysis(self):
        temp = self.temp_dir()
        source = temp / "curated"
        source.mkdir()
        pd.DataFrame([row(1), row(1)]).to_parquet(source / "part-00000.parquet", index=False)
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "--input", str(source), "--output", str(temp / "out")],
            capture_output=True, text=True, cwd=ROOT,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Duplicate complaint IDs", result.stderr)


if __name__ == "__main__":
    unittest.main()
