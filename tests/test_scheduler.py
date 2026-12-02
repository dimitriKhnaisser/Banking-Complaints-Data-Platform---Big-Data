"""Tests for the scheduled incremental collection (ingestion/scheduler.py).

The collection runner and Silo are replaced with fakes, so nothing calls the CFPB API or MinIO.

Run:  python -m unittest discover -s tests -p test_scheduler.py -v
"""
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from ingestion import scheduler


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.log_path = Path(temp.name) / "scheduler_log.jsonl"
        self.marks = []

    def cycle(self, runner, mark_before, mark_after, start_date=None):
        with patch.object(scheduler, "current_mark", return_value=mark_before), \
             patch.object(scheduler.incremental_api, "load_high_water_mark", return_value=mark_after):
            return scheduler.run_cycle(start_date, overlap_days=1, runner=runner, log_path=self.log_path)

    def logged(self):
        return [json.loads(line) for line in self.log_path.read_text(encoding="utf-8").splitlines()]

    def test_successful_cycle_uses_saved_mark_and_is_logged(self):
        calls = []
        entry = self.cycle(calls.append, "2026-11-20", date(2026, 11, 30), start_date="2026-01-01")
        # The saved high-water mark wins over the first-run start date.
        self.assertEqual(calls, [["--overlap-days", "1"]])
        self.assertEqual(entry["outcome"], "success")
        self.assertEqual(entry["high_water_mark_before"], "2026-11-20")
        self.assertEqual(entry["high_water_mark_after"], "2026-11-30")
        self.assertEqual(self.logged(), [entry])

    def test_first_run_passes_start_date(self):
        calls = []
        self.cycle(calls.append, None, date(2026, 11, 30), start_date="2026-11-20")
        self.assertEqual(calls, [["--overlap-days", "1", "--start-date", "2026-11-20"]])

    def test_first_run_without_start_date_is_skipped(self):
        calls = []
        entry = self.cycle(calls.append, None, None)
        self.assertEqual(calls, [])
        self.assertEqual(entry["outcome"], "skipped")
        self.assertIn("INGEST_START_DATE", entry["error"])

    def test_failed_run_is_logged_and_does_not_stop_the_scheduler(self):
        def failing_runner(_argv):
            raise SystemExit("API request failed after 3 attempt(s)")

        entry = self.cycle(failing_runner, "2026-11-20", date(2026, 11, 20))
        self.assertEqual(entry["outcome"], "failed")
        self.assertIn("API request failed", entry["error"])
        # The runner never advanced the mark, so the next cycle retries the same window.
        self.assertEqual(entry["high_water_mark_after"], "2026-11-20")

    def test_unexpected_error_is_caught(self):
        def broken_runner(_argv):
            raise RuntimeError("Silo unavailable")

        entry = self.cycle(broken_runner, "2026-11-20", date(2026, 11, 20))
        self.assertEqual(entry["outcome"], "failed")
        self.assertIn("RuntimeError: Silo unavailable", entry["error"])

    def test_once_exits_with_the_cycle_result(self):
        with patch.object(scheduler, "run_cycle", return_value={"outcome": "success"}):
            self.assertEqual(scheduler.main(["--once"]), 0)
        with patch.object(scheduler, "run_cycle", return_value={"outcome": "failed"}):
            self.assertEqual(scheduler.main(["--once"]), 1)

    def test_interval_must_be_positive(self):
        with self.assertRaises(SystemExit):
            scheduler.main(["--interval-hours", "0", "--once"])


if __name__ == "__main__":
    unittest.main()
