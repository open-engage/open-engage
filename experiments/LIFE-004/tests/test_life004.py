"""Unit tests for LIFE-004 pure helpers, fixture SQL and summary/metrics rendering."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "experiments" / "LIFE-004"))

from life004_drill import drill, report, util  # noqa: E402
from life004_drill.pg import PgError, parse_postgres_url  # noqa: E402


class LsnAndWalTests(unittest.TestCase):
    def test_lsn_roundtrip_and_invalid(self) -> None:
        self.assertEqual(util.parse_lsn("0/1A2B3C4D"), 0x1A2B3C4D)
        self.assertEqual(util.format_lsn(0x1A2B3C4D), "0/1A2B3C4D")
        self.assertEqual(util.format_lsn(util.parse_lsn("FFFFFFFF/FFFFFFFF")), "FFFFFFFF/FFFFFFFF")
        for bad in ("", "0/", "ZZZZ/1", "0/100000000"):
            with self.assertRaises(util.InvalidLsnError):
                util.parse_lsn(bad)

    def test_expected_wal_segments_cross_segment_boundary(self) -> None:
        size = util.WAL_SEGMENT_SIZE
        start = 2 * size + 5
        end = 4 * size + 7
        names = util.expected_wal_segments(start, end, size, timeline=1)
        self.assertEqual(
            names,
            [
                util.wal_segment_name(1, 2),
                util.wal_segment_name(1, 3),
                util.wal_segment_name(1, 4),
            ],
        )
        self.assertEqual(
            util.find_gaps_in_listing({names[0]: 16, names[2]: 16}, names), [names[1]]
        )

    def test_backup_label_start_lsn_parses_and_rejects_mismatch(self) -> None:
        label = (
            "START WAL LOCATION: 0/2000028 (file 000000010000000000000002)\n"
            "CHECKPOINT LOCATION: 0/2000060\n"
        )
        lsn, name = util.parse_backup_label_start_lsn(label)
        self.assertEqual(util.format_lsn(lsn), "0/2000028")
        self.assertEqual(name, "000000010000000000000002")
        with self.assertRaises(ValueError):
            util.parse_backup_label_start_lsn("no start location\n")

    def test_restore_target_validation_bounds(self) -> None:
        self.assertEqual(
            util.validate_restore_target(
                "lsn", "0/3000000", backup_start_lsn="0/2000000", max_lsn="0/4000000"
            ),
            "0/3000000",
        )
        with self.assertRaises(util.RestoreTargetError):
            util.validate_restore_target(
                "lsn", "0/1000000", backup_start_lsn="0/2000000", max_lsn="0/4000000"
            )
        with self.assertRaises(util.RestoreTargetError):
            util.validate_restore_target(
                "lsn", "0/5000000", backup_start_lsn="0/2000000", max_lsn="0/4000000"
            )
        self.assertEqual(
            util.validate_restore_target(
                "timestamp",
                "2027-01-01T00:05:00Z",
                backup_start_time="2027-01-01T00:00:00Z",
                max_time="2027-01-01T00:10:00Z",
            ),
            "2027-01-01T00:05:00.000000Z",
        )
        with self.assertRaises(util.RestoreTargetError):
            util.validate_restore_target(
                "timestamp", "2027-01-01T00:15:00Z",
                backup_start_time="2027-01-01T00:00:00Z",
                max_time="2027-01-01T00:10:00Z",
            )

    def test_restore_failed_as_expected_requires_error_signal(self) -> None:
        self.assertFalse(util.restore_failed_as_expected(0, "fatal: should not count"))
        self.assertTrue(util.restore_failed_as_expected(1, "FATAL: could not find WAL"))
        self.assertFalse(util.restore_failed_as_expected(1, "unknown unrelated output"))


class FixtureSqlTests(unittest.TestCase):
    def test_deterministic_uuid_and_sql_literal(self) -> None:
        first = drill.deterministic_uuid("good-event-0")
        self.assertEqual(first, drill.deterministic_uuid("good-event-0"))
        self.assertNotEqual(first, drill.deterministic_uuid("good-event-1"))
        self.assertEqual(first[14], "4")
        self.assertEqual(util.sql_literal("a'b"), "'a''b'")
        self.assertEqual(util.sql_literal(None), "NULL")

    def test_good_and_bad_sql_markers(self) -> None:
        good = drill.good_increment_sql()
        self.assertEqual(good.count("INSERT INTO events.events"), 12)
        self.assertEqual(good.count("INSERT INTO events.ingest_dedupe"), 12)
        self.assertIn("life004-outbox-good-2", good)
        self.assertIn("life004-idem-good-1", good)
        self.assertIn("generation = generation + 1", good)
        bad = drill.bad_transaction_sql()
        self.assertIn(drill.CANARY_MESSAGE_ID, bad)
        self.assertEqual(bad.count("DELETE FROM"), 2)
        self.assertIn(drill.BAD_OUTBOX_DEDUPE, bad)
        self.assertIn(drill.BAD_MESSAGE_ID, bad)
        self.assertEqual(len(drill.GOOD_PROBE_EXPECTED), 7)
        self.assertEqual(len(drill.BAD_PROBE_EXPECTED), 7)

    def test_fault_sql_targets_expected_tables(self) -> None:
        self.assertIn("events.block_manifest", drill.FAULT_MANIFEST_SQL)
        self.assertIn("delivery.send_ledger", drill.FAULT_LEDGER_SQL)
        self.assertIn("events.event_blocks", drill.FAULT_BLOCK_SQL)


class SnapshotInvariantTests(unittest.TestCase):
    def test_missing_or_empty_snapshot_fails_loudly(self) -> None:
        ok, detail = drill.verify_snapshot_invariants(None)
        self.assertFalse(ok)
        self.assertIn("snapshot missing", detail)
        ok, detail = drill.verify_snapshot_invariants({})
        self.assertFalse(ok)
        self.assertIn("schema_ok", detail)

    def test_schema_version_mismatch_is_reported(self) -> None:
        snapshot = {
            "schema": {
                "schema_ok": True,
                "ready": True,
                "current_version": 23,
                "head_version": 24,
                "expected_head": 24,
            }
        }
        ok, detail = drill.verify_snapshot_invariants(snapshot)
        self.assertFalse(ok)
        self.assertIn("schema versions current=23", detail)


class ReportTests(unittest.TestCase):
    def _config(self, mode: str = "full") -> dict:
        return {
            "run_id": "test-run",
            "artifact_path": "benchmarks/results/LIFE-004/test-run",
            "mode": mode,
            "deployment_form": "test deployment",
            "evidence_label": "Measured (test)",
            "migrations": {"expected_head": 24, "last_file": "0024_compaction.sql"},
            "pg": {"version": "PostgreSQL 18 test", "container": "c", "port": 1},
        }

    def test_build_summary_separates_measured_and_modelled(self) -> None:
        result = {
            "checks": [
                {"name": "a", "passed": True, "detail": "ok"},
                {"name": "b", "passed": False, "detail": "bad"},
            ],
            "measurements": {"pitr_restore_rto_s": 1.5, "modelled": {"rto": "assumption"}},
            "details": {"mode": "full", "good_reader": {}},
        }
        summary = report.build_summary(result, self._config())
        self.assertFalse(summary["acceptance"]["all_passed"])
        self.assertIn("FAIL", summary["acceptance"]["verdict"])
        self.assertEqual(summary["acceptance"]["failed_check_names"], ["b"])
        self.assertEqual(summary["measured"]["pitr_restore_rto_s"], 1.5)
        self.assertNotIn("modelled", summary["measured"])
        self.assertEqual(summary["modelled"], {"rto": "assumption"})
        markdown = report.render_markdown(summary, self._config())
        self.assertIn("Measured results (this run)", markdown)
        self.assertIn("Modelled values (not measured in this run)", markdown)
        self.assertIn("FAIL", markdown)

    def test_render_metrics_labels_and_success(self) -> None:
        ok_summary = {"acceptance": {"all_passed": True}}
        failed_summary = {"acceptance": {"all_passed": False}}
        ok = report.render_metrics(
            ok_summary, self._config("logical"), duration_seconds=2.5, now_epoch=1000.0
        )
        self.assertIn(
            'openengage_restore_drill_duration_seconds{drill="life004",mode="logical",'
            'deployment="existing-pg18-logical-only"} 2.5000',
            ok,
        )
        self.assertIn(
            'openengage_restore_drill_success{drill="life004",mode="logical",'
            'deployment="existing-pg18-logical-only"} 1',
            ok,
        )
        self.assertIn("openengage_restore_drill_last_success_timestamp_seconds", ok)
        self.assertTrue(ok.splitlines()[-1].endswith("1000.000"))
        failed = report.render_metrics(
            failed_summary, self._config(), duration_seconds=1.0, now_epoch=1000.0
        )
        self.assertIn('openengage_restore_drill_success{drill="life004",mode="full"', failed)
        self.assertTrue(failed.splitlines()[-1].endswith(" 0"))
        parsed = [line for line in ok.splitlines() if line.startswith("openengage_") and "{" in line]
        self.assertEqual(len(parsed), 3)
        self.assertTrue(all("drill=\"life004\"" in line for line in parsed))


class ConfigParsingTests(unittest.TestCase):
    def test_parse_postgres_url_with_password_and_query(self) -> None:
        parsed = parse_postgres_url(
            "postgres://openengage:oe%5Ftest@127.0.0.1:55520/postgres?sslmode=disable"
        )
        self.assertEqual(parsed["host"], "127.0.0.1")
        self.assertEqual(parsed["port"], 55520)
        self.assertEqual(parsed["user"], "openengage")
        self.assertEqual(parsed["password"], "oe_test")
        self.assertEqual(parsed["database"], "postgres")
        self.assertEqual(parsed["sslmode"], "disable")
        with self.assertRaises(PgError):
            parse_postgres_url("mysql://localhost/db")

    def test_json_artifact_roundtrip(self) -> None:
        payload = {"mode": "full", "checks": [{"passed": True}], "duration_s": 1.25}
        text = json.dumps(payload, sort_keys=True)
        self.assertEqual(json.loads(text), payload)


class HelperTests(unittest.TestCase):
    def test_probe_matches_and_integrity(self) -> None:
        self.assertTrue(drill.probe_matches([1, 2], [1, 2]))
        self.assertFalse(drill.probe_matches([1, 2], [2, 1]))
        self.assertTrue(drill.integrity_all_clear({"integrity": {"all_clear": True}}))
        self.assertFalse(drill.integrity_all_clear({"integrity": {"all_clear": False}}))
        self.assertFalse(drill.integrity_all_clear(None))


if __name__ == "__main__":
    unittest.main()
