"""Tests for the EXP-007 commit-order checkpoint harness.

Pure harness logic (wire framing/SCRAM helpers, deterministic plan helpers, summary/report
generation) runs without PostgreSQL. The PostgreSQL interleaving/fault integration test is
gated on EXP007_PG_CONTAINER and skips cleanly when it is unset.
"""

from __future__ import annotations

import copy
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exp007 import harness, pgwire, report, scenarios  # noqa: E402


class ScramTest(unittest.TestCase):
    def test_rfc7677_scram_sha256_client_proof_and_server_signature(self):
        # RFC 7677 section 3 example vector (user/pencil; SHA-256).
        proof, server_sig = pgwire.scram_client_proof(
            password="pencil",
            salt="W22ZaJ0SNY7soEsUEjb6gQ==",
            iterations=4096,
            client_first_bare="n=user,r=rOprNGfwEbeRWgbNEkqO",
            server_first=(
                "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
            ),
            client_final_without_proof=(
                "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0"
            ),
        )
        self.assertEqual(proof, "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
        self.assertEqual(server_sig, "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")

    def test_sql_literal_escapes_quotes_and_handles_null(self):
        self.assertEqual(pgwire.sql_literal(None), "NULL")
        self.assertEqual(pgwire.sql_literal(42), "42")
        self.assertEqual(pgwire.sql_literal("O'Reilly"), "'O''Reilly'")
        self.assertEqual(pgwire.sql_literal("a\\b"), "'a\\b'")


class PlanHelpersTest(unittest.TestCase):
    def test_commit_permutation_is_deterministic_and_complete(self):
        first = scenarios.commit_permutation(20261231, 5)
        second = scenarios.commit_permutation(20261231, 5)
        other = scenarios.commit_permutation(20261232, 5)
        self.assertEqual(first, second)
        self.assertEqual(sorted(first), list(range(5)))
        self.assertEqual(sorted(other), list(range(5)))

    def test_detect_skipped_reports_committed_unprocessed_sorted(self):
        skipped = scenarios.detect_skipped({"e2", "e1", "e3"}, {"e2", "e3"})
        self.assertEqual(skipped, ["e1"])
        self.assertEqual(scenarios.detect_skipped({"e1"}, {"e1"}), [])
        self.assertEqual(scenarios.detect_skipped({"e1", "e2"}, set()), ["e1", "e2"])


def _records():
    return [
        {
            "scenario": "naive_seq_cursor_late_commit",
            "protocol": "bare_sequence_cursor",
            "run": 1,
            "seed": 20261231,
            "passed": True,
            "facts": {
                "anomaly_demonstrated": True,
                "skipped_committed": 1,
                "skipped": ["seq:1"],
            },
        },
        {
            "scenario": "naive_xid_cursor_late_commit",
            "protocol": "bare_xid_cursor",
            "run": 1,
            "seed": 20261231,
            "passed": True,
            "facts": {
                "anomaly_demonstrated": True,
                "skipped_committed": 1,
                "skipped": ["seq:1"],
            },
        },
        {
            "scenario": "proto_a_late_commit_producer",
            "protocol": "row_state_claims",
            "run": 1,
            "seed": 20261231,
            "passed": True,
            "facts": {
                "skipped_committed": 0,
                "duplicate_effects": 0,
                "stale_worker_rejected": 2,
            },
        },
        {
            "scenario": "proto_b_late_commit_producer",
            "protocol": "snapshot_horizon",
            "run": 1,
            "seed": 20261231,
            "passed": True,
            "facts": {
                "skipped_committed": 0,
                "duplicate_effects": 0,
                "stale_worker_rejected": 1,
            },
        },
    ]


def _checks_from_records(records, failed_name=None):
    checks = []
    for rec in records:
        passed = not (failed_name and rec["scenario"] == failed_name)
        checks.append(
            {
                "scenario": rec["scenario"],
                "protocol": rec["protocol"],
                "run": rec["run"],
                "name": "scenario_invariants",
                "required": True,
                "passed": passed,
                "detail": "",
            }
        )
    return checks


def _config():
    return {
        "experiment": "EXP-007",
        "run_id": "testrun",
        "artifact_path": "benchmarks/results/EXP-007/testrun",
        "reproduce_command": (
            "cd \"$(git rev-parse --show-toplevel)\" && python3 experiments/EXP-007/run.py "
            "--out-dir benchmarks/results/EXP-007/testrun --runs 5"
        ),
        "seed": 20261231,
        "runs": 1,
        "pg": {"container": "oe-pg18-exp007", "port": 55443},
    }


class AggregatorTest(unittest.TestCase):
    def test_summary_accepts_passing_protocols_and_naive_anomaly(self):
        records = _records()
        summary = report.build_summary(records, _checks_from_records(records), _config())
        self.assertTrue(summary["acceptance"]["all_required_checks_passed"])
        self.assertTrue(summary["acceptance"]["row_state_claims_pass"])
        self.assertTrue(summary["acceptance"]["snapshot_horizon_pass"])
        self.assertTrue(summary["acceptance"]["naive_anomaly_demonstrated"])
        self.assertIn("PASS", summary["acceptance"]["verdict"])
        self.assertEqual(summary["checks"]["required_failed"], 0)
        by_protocol = summary["by_protocol"]
        self.assertEqual(by_protocol["row_state_claims"]["skipped_committed_total"], 0)
        self.assertEqual(by_protocol["row_state_claims"]["stale_worker_rejected_total"], 2)
        self.assertEqual(by_protocol["bare_sequence_cursor"]["skipped_committed_total"], 1)

    def test_failed_required_check_fails_acceptance_and_verdict(self):
        records = _records()
        checks = _checks_from_records(records, failed_name="proto_a_late_commit_producer")
        summary = report.build_summary(records, checks, _config())
        self.assertFalse(summary["acceptance"]["all_required_checks_passed"])
        self.assertFalse(summary["acceptance"]["row_state_claims_pass"])
        self.assertEqual(summary["checks"]["required_failed"], 1)
        self.assertIn("FAIL", summary["acceptance"]["verdict"])

    def test_skipped_committed_fact_fails_protocol_even_with_passing_checks(self):
        records = copy.deepcopy(_records())
        records[3]["facts"]["skipped_committed"] = 1
        summary = report.build_summary(records, _checks_from_records(records), _config())
        self.assertFalse(summary["acceptance"]["snapshot_horizon_pass"])
        self.assertIn("FAIL", summary["acceptance"]["verdict"])

    def test_missing_naive_anomaly_demonstration_fails_acceptance(self):
        records = copy.deepcopy(_records())
        records[0]["facts"]["anomaly_demonstrated"] = False
        records[0]["facts"]["skipped_committed"] = 0
        summary = report.build_summary(records, _checks_from_records(records), _config())
        self.assertFalse(summary["acceptance"]["naive_anomaly_demonstrated"])
        self.assertIn("FAIL", summary["acceptance"]["verdict"])

    def test_report_is_repo_relative_and_labels_measured_facts(self):
        records = _records()
        summary = report.build_summary(records, _checks_from_records(records), _config())
        markdown = report.render_markdown(summary, _config())
        self.assertIn("Measured (this goal)", markdown)
        self.assertIn('cd "$(git rev-parse --show-toplevel)"', markdown)
        self.assertIn("row_state_claims", markdown)
        self.assertIn("snapshot_horizon", markdown)
        self.assertIn("bare_sequence_cursor", markdown)
        self.assertIn("Limitations", markdown)
        self.assertNotIn("/Users/", markdown)
        self.assertIn("EXP-007", markdown)


class PgIntegrationTest(unittest.TestCase):
    @unittest.skipUnless(
        os.environ.get("EXP007_PG_CONTAINER"),
        "EXP007_PG_CONTAINER not set (PostgreSQL disposable container not started)",
    )
    def test_interleaving_and_fault_suite_against_pg18(self):
        result = harness.run_experiment(
            host=os.environ.get("EXP007_PG_HOST", "127.0.0.1"),
            port=int(os.environ.get("EXP007_PG_PORT", "55443")),
            user=os.environ.get("EXP007_PG_USER", "openengage"),
            password=os.environ.get("EXP007_PG_PASSWORD", "oe_test_pass"),
            database=os.environ.get("EXP007_PG_DATABASE", "postgres"),
            seed=20261231,
            runs=1,
        )
        records = result["scenarios"]
        checks = result["checks"]
        summary = report.build_summary(records, checks, _config())
        self.assertGreater(len(records), 10)
        self.assertTrue(summary["acceptance"]["all_required_checks_passed"], summary)
        self.assertTrue(summary["acceptance"]["row_state_claims_pass"])
        self.assertTrue(summary["acceptance"]["snapshot_horizon_pass"])
        self.assertTrue(summary["acceptance"]["naive_anomaly_demonstrated"])
        for record in records:
            self.assertTrue(record["passed"], record)


if __name__ == "__main__":
    unittest.main()
