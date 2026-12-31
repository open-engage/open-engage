"""Tests for the EXP-008 backup/PITR/restore drill harness.

Pure helper tests run without Docker or PostgreSQL. The disposable PostgreSQL drill itself
is executed by ``experiments/EXP-008/run.py``; failure-injection checks for missing WAL and
restore-target validation are exercised there and by the helper tests below.
"""

from __future__ import annotations

import datetime as dt
import tempfile
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exp008 import dataset, report, util  # noqa: E402


class LsnAndWalSegmentTest(unittest.TestCase):
    def test_parse_and_format_lsn(self):
        self.assertEqual(util.parse_lsn("0/1500000"), 0x1500000)
        self.assertEqual(util.parse_lsn("1/0"), 1 << 32)
        self.assertEqual(util.format_lsn(0x1500000), "0/1500000")
        self.assertEqual(util.parse_lsn(util.format_lsn(0xA2B3C4D)), 0xA2B3C4D)
        for bad in ("", "0", "0/", "/1", "0/xyz", "0/-1", "-1/0", "0/1/2"):
            with self.assertRaises(util.InvalidLsnError, msg=bad):
                util.parse_lsn(bad)

    def test_wal_segment_name_math(self):
        seg = util.WAL_SEGMENT_SIZE
        self.assertEqual(util.wal_segment_name(1, 0), "000000010000000000000000")
        self.assertEqual(util.wal_segment_name(1, 1), "000000010000000000000001")
        self.assertEqual(util.wal_segment_name(1, 255), "0000000100000000000000FF")
        self.assertEqual(util.wal_segment_name(1, 256), "000000010000000100000000")
        self.assertEqual(util.wal_segment_name(2, 257), "000000020000000100000001")
        self.assertEqual(util.wal_segment_name(1, 0x100), "000000010000000100000000")
        self.assertEqual(util.segment_number_for_lsn(0), 0)
        self.assertEqual(util.segment_number_for_lsn(seg - 1), 0)
        self.assertEqual(util.segment_number_for_lsn(seg), 1)
        self.assertEqual(util.segment_number_for_lsn(2 * seg + 7), 2)

    def test_expected_segments_inclusive_and_validation(self):
        seg = util.WAL_SEGMENT_SIZE
        start = 0x0000028  # segment 0
        end = 2 * seg + 0x28  # segment 2
        names = util.expected_wal_segments(start, end, seg, timeline=1)
        self.assertEqual(
            names,
            [
                "000000010000000000000000",
                "000000010000000000000001",
                "000000010000000000000002",
            ],
        )
        # Same segment on both ends yields one segment.
        self.assertEqual(
            util.expected_wal_segments(start, seg - 1, seg, timeline=1),
            ["000000010000000000000000"],
        )
        with self.assertRaises(ValueError):
            util.expected_wal_segments(end, start, seg, timeline=1)

    def test_find_archive_gaps_detects_missing_and_empty_segments(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "seg-a").write_bytes(b"wal")
            (root / "seg-b").write_bytes(b"")
            self.assertEqual(util.find_archive_gaps(root, ["seg-a"]), [])
            self.assertEqual(
                util.find_archive_gaps(root, ["seg-a", "seg-missing", "seg-b"]),
                ["seg-missing", "seg-b"],
            )
            with self.assertRaises(util.ArchiveGapError) as ctx:
                util.assert_no_archive_gaps(
                    root, expected=["seg-a", "seg-missing", "seg-b"]
                )
            self.assertIn("seg-missing", str(ctx.exception))
            self.assertIn("seg-b", str(ctx.exception))

    def test_parse_backup_label_start_lsn(self):
        text = (
            "START WAL LOCATION: 0/2000028 (file 000000010000000000000002)\n"
            "CHECKPOINT LOCATION: 0/2000060\n"
        )
        lsn, name = util.parse_backup_label_start_lsn(text)
        self.assertEqual(lsn, 0x2000028)
        self.assertEqual(name, "000000010000000000000002")
        with self.assertRaises(ValueError):
            util.parse_backup_label_start_lsn("CHECKPOINT LOCATION: 0/1\n")


class RestoreTargetValidationTest(unittest.TestCase):
    def test_valid_lsn_target(self):
        out = util.validate_restore_target(
            "lsn",
            "0/5000028",
            backup_start_lsn="0/2000028",
            max_lsn="0/6000000",
        )
        self.assertEqual(out, "0/5000028")
        # Boundary values are allowed.
        self.assertEqual(
            util.validate_restore_target(
                "lsn",
                "0/2000028",
                backup_start_lsn="0/2000028",
                max_lsn="0/6000000",
            ),
            "0/2000028",
        )
        self.assertEqual(
            util.validate_restore_target(
                "lsn",
                "0/6000000",
                backup_start_lsn="0/2000028",
                max_lsn="0/6000000",
            ),
            "0/6000000",
        )

    def test_invalid_lsn_targets_are_rejected(self):
        cases = [
            ("lsn", "not-an-lsn", "0/2000028", "0/6000000"),
            ("lsn", "0/1000000", "0/2000028", "0/6000000"),  # before backup
            ("lsn", "0/7000000", "0/2000028", "0/6000000"),  # after available WAL
            ("bogus", "0/5000000", "0/2000028", "0/6000000"),
            ("lsn", "0/5000000", "bad", "0/6000000"),
        ]
        for kind, value, start, max_lsn in cases:
            with self.assertRaises(util.RestoreTargetError, msg=(kind, value)):
                util.validate_restore_target(
                    kind, value, backup_start_lsn=start, max_lsn=max_lsn
                )

    def test_timestamp_target_validation(self):
        start = dt.datetime(2026, 12, 31, 12, 0, 0, tzinfo=dt.timezone.utc)
        end = dt.datetime(2026, 12, 31, 12, 10, 0, tzinfo=dt.timezone.utc)
        target = "2026-12-31T12:05:00Z"
        out = util.validate_restore_target(
            "timestamp",
            target,
            backup_start_time=start,
            max_time=end,
        )
        self.assertEqual(out, "2026-12-31T12:05:00.000000Z")
        for bad in (
            "not-a-time",
            "2026-12-31T12:05:00",  # no offset
            "2026-12-31T11:59:59Z",  # before backup start
            "2026-12-31T12:10:01Z",  # after available WAL
        ):
            with self.assertRaises(util.RestoreTargetError, msg=bad):
                util.validate_restore_target(
                    "timestamp",
                    bad,
                    backup_start_time=start,
                    max_time=end,
                )
        with self.assertRaises(util.RestoreTargetError):
            util.validate_restore_target(
                "timestamp",
                target,
                backup_start_time=end,
                max_time=start,
            )


class RestoreOutcomeHelpersTest(unittest.TestCase):
    def test_restore_failure_detection_requires_nonzero_and_missing_wal_signal(self):
        ok_log = "LOG: restored log file ...\n"
        self.assertFalse(util.restore_failed_as_expected(0, ok_log))
        self.assertFalse(util.restore_failed_as_expected(1, "some unrelated error"))
        self.assertTrue(
            util.restore_failed_as_expected(
                1,
                'cp: cannot stat "/archive/000000010000000000000002": No such file or directory\n'
                "FATAL: could not locate required checkpoint record\n",
            )
        )
        self.assertTrue(
            util.restore_failed_as_expected(
                1,
                "FATAL: recovery ended before configured recovery target was reached\n",
            )
        )

    def test_sql_literal_escaping(self):
        self.assertEqual(util.sql_literal("a'b"), "'a''b'")
        self.assertEqual(util.sql_literal("a\\b"), "'a\\b'")
        self.assertEqual(util.sql_literal(True), "true")
        self.assertEqual(util.sql_literal(7), "7")


class DatasetTest(unittest.TestCase):
    def test_dataset_sql_is_deterministic_and_seed_sensitive(self):
        first = dataset.base_setup_sql(seed=20261231)
        second = dataset.base_setup_sql(seed=20261231)
        other = dataset.base_setup_sql(seed=20261232)
        self.assertEqual(first, second)
        self.assertNotEqual(first, other)
        self.assertIn("CREATE SCHEMA IF NOT EXISTS drill", first)
        self.assertIn("SYNTHETIC", first.upper())
        for table in (
            "drill.event_blocks",
            "drill.manifests",
            "drill.manifest_blocks",
            "drill.consumer_checkpoints",
            "drill.consumer_applied",
            "drill.drill_markers",
        ):
            self.assertIn(table, first)
        self.assertIn("app.audit_log", first)
        self.assertIn("events.events", first)
        # The WAL increment and bad-transaction scripts are deterministic too.
        self.assertEqual(
            dataset.good_increment_sql(seed=20261231),
            dataset.good_increment_sql(seed=20261231),
        )
        self.assertIn("bad_post_target", dataset.bad_transaction_sql(seed=20261231))
        self.assertIn("good_ack_commit", dataset.good_increment_sql(seed=20261231))

    def test_fixture_expectations_are_consistent(self):
        manifest = dataset.fixture_manifest(seed=20261231)
        self.assertEqual(manifest["seed"], 20261231)
        self.assertEqual(manifest["anchor_date"], "2026-12-01")
        self.assertGreater(manifest["counts"]["events_base"], 0)
        self.assertEqual(manifest["counts"]["consumer_checkpoint_base"], 5000)
        self.assertEqual(manifest["counts"]["consumer_checkpoint_good"], 6000)


class ReportTest(unittest.TestCase):
    @staticmethod
    def _run(index: int, passed: bool = True) -> dict:
        return {
            "run": index,
            "seed": 20261231,
            "checks": [
                {"name": "physical_backup_ok", "passed": passed, "detail": "ok"},
                {"name": "pitr_target_excludes_bad_txn", "passed": True, "detail": "ok"},
                {"name": "missing_wal_failure_injection", "passed": True, "detail": "ok"},
            ],
            "measurements": {
                "physical_backup_time_s": 1.0 + index * 0.1,
                "physical_backup_size_bytes": 100_000_000,
                "pitr_copy_time_s": 0.5 + index * 0.05,
                "pitr_recovery_time_s": 1.5 + index * 0.1,
                "pitr_restore_rto_s": 2.0 + index * 0.15,
                "pitr_restore_throughput_gb_s": 0.05,
                "pitr_verify_time_s": 0.7,
                "latest_restore_rto_s": 2.4 + index * 0.15,
                "logical_backup_time_s": 0.9,
                "logical_backup_size_bytes": 25_000_000,
                "logical_restore_time_s": 2.2,
                "logical_verify_time_s": 0.6,
                "pg_verifybackup_time_s": 0.2,
                "achieved_rpo_acked_commits_lost": 0,
                "wal_archive_segment_count": 4,
                "wal_archive_bytes": 64_000_000,
                "dataset_size_bytes": 110_000_000,
            },
        }

    def test_summary_aggregates_median_min_max_and_labels(self):
        config = {
            "experiment": "EXP-008",
            "run_id": "20990101T000000Z",
            "artifact_path": "benchmarks/results/EXP-008/20990101T000000Z",
            "reproduce_command": "cd \"$(git rev-parse --show-toplevel)\" && python3 experiments/EXP-008/run.py --out-dir benchmarks/results/EXP-008/20990101T000000Z",
            "unit_test_command": "python3 -m unittest discover -s experiments/EXP-008/tests -v",
            "seed": 20261231,
            "runs": 3,
        }
        summary = report.build_summary(
            [self._run(1), self._run(2), self._run(3)], config
        )
        self.assertTrue(summary["acceptance"]["verdict"].startswith("PASS"))
        self.assertEqual(summary["evidence_label"], "Measured (this goal)")
        stat = summary["physical_pitr"]["pitr_restore_rto_s"]
        self.assertEqual(stat["values"], [2.15, 2.30, 2.45])
        self.assertAlmostEqual(stat["median"], 2.30)
        self.assertAlmostEqual(stat["min"], 2.15)
        self.assertAlmostEqual(stat["max"], 2.45)
        markdown = report.render_markdown(summary, config)
        for section in (
            "## Verdict",
            "## Measured results",
            "## Per-run results",
            "## Verification",
            "## Failure injection",
            "## Limitations",
            "## Reproduce",
        ):
            self.assertIn(section, markdown)
        self.assertIn("Measured (this goal)", markdown)
        self.assertNotIn("/Users/", markdown)
        self.assertIn("restore_rto_s", markdown)

    def test_failed_check_makes_verdict_fail(self):
        config = {"experiment": "EXP-008", "run_id": "x", "artifact_path": "a", "runs": 1}
        summary = report.build_summary(
            [self._run(1, passed=False)], config
        )
        self.assertTrue(summary["acceptance"]["verdict"].startswith("FAIL"))
        self.assertFalse(summary["acceptance"]["all_passed"])
        markdown = report.render_markdown(summary, config)
        self.assertIn("FAIL", markdown)


if __name__ == "__main__":
    unittest.main()
