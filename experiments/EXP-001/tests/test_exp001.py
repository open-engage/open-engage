"""EXP-001 harness tests: fixture determinism, result parity, pushdown, cancellation."""

import datetime
import hashlib
import json
import os
import shutil
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

from exp001 import engines, fixture, queries, stats  # noqa: E402


class StatsTest(unittest.TestCase):
    def test_nearest_rank_percentile(self):
        values = list(range(1, 21))
        self.assertEqual(stats.nearest_rank_percentile(values, 0), 1.0)
        self.assertEqual(stats.nearest_rank_percentile(values, 50), 10.0)
        self.assertEqual(stats.nearest_rank_percentile(values, 95), 19.0)
        self.assertEqual(stats.nearest_rank_percentile(values, 100), 20.0)
        # n=10: p95 falls at rank ceil(9.5)=10 -> max, per methodology caveat.
        self.assertEqual(stats.nearest_rank_percentile(list(range(10)), 95), 9.0)

    def test_summarize_keys(self):
        summary = stats.summarize([3.0, 1.0, 2.0, 4.0])
        self.assertEqual(summary["n"], 4)
        self.assertEqual(summary["min_ms"], 1.0)
        self.assertEqual(summary["p50_ms"], 2.0)
        self.assertEqual(summary["p95_ms"], 4.0)
        self.assertEqual(summary["max_ms"], 4.0)
        self.assertAlmostEqual(summary["mean_ms"], 2.5)
        with self.assertRaises(ValueError):
            stats.summarize([])


class FixtureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="exp001-fixture-test-")
        cls.rows = 12000
        cls.path = os.path.join(cls.tmp, "events.parquet")
        cls.manifest = fixture.generate_fixture(
            cls.path, rows=cls.rows, seed=20261201, row_group_size=1000
        )

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_fixture_is_deterministic(self):
        other_dir = tempfile.mkdtemp(prefix="exp001-fixture-det-")
        try:
            other = os.path.join(other_dir, "events.parquet")
            manifest2 = fixture.generate_fixture(
                other, rows=self.rows, seed=20261201, row_group_size=1000
            )
            self.assertEqual(self.manifest["sha256"], manifest2["sha256"])
            self.assertEqual(self.manifest, manifest2)
            self.assertEqual(manifest2["sha256"], self._sha256(other))
        finally:
            shutil.rmtree(other_dir, ignore_errors=True)

    def test_different_seed_changes_hash(self):
        other_dir = tempfile.mkdtemp(prefix="exp001-fixture-seed-")
        try:
            other = os.path.join(other_dir, "events.parquet")
            manifest2 = fixture.generate_fixture(
                other, rows=2000, seed=7, row_group_size=500
            )
            manifest1 = fixture.generate_fixture(
                os.path.join(other_dir, "events2.parquet"),
                rows=2000,
                seed=8,
                row_group_size=500,
            )
            self.assertNotEqual(manifest1["sha256"], manifest2["sha256"])
        finally:
            shutil.rmtree(other_dir, ignore_errors=True)

    def test_manifest_and_schema(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        m = self.manifest
        self.assertEqual(m["rows"], self.rows)
        self.assertEqual(m["seed"], 20261201)
        self.assertEqual(m["row_group_size"], 1000)
        self.assertEqual(m["compression"], "zstd")
        self.assertEqual(m["sha256"], self._sha256(self.path))
        self.assertEqual(m["file_size_bytes"], os.path.getsize(self.path))
        self.assertEqual(sum(m["event_type_counts"].values()), self.rows)
        self.assertEqual(sum(m["payload_class_counts"].values()), self.rows)
        for cls in ("sparse", "typical", "verbose"):
            self.assertGreater(m["payload_class_counts"][cls], 0)
        self.assertTrue(150 <= m["payload_bytes"][cls]["mean"] <= 320 or cls != "sparse")
        self.assertTrue(850 <= m["payload_bytes"]["typical"]["mean"] <= 1200)
        self.assertTrue(3400 <= m["payload_bytes"]["verbose"]["mean"] <= 4800)

        pf = pq.ParquetFile(self.path)
        schema = pf.schema_arrow
        self.assertEqual(
            schema.names,
            [
                "event_id",
                "occurred_at",
                "received_at",
                "event_type",
                "subject_key",
                "source",
                "schema_version",
                "message_id",
                "promoted_sku",
                "promoted_amount_cents",
                "properties",
            ],
        )
        self.assertEqual(schema.field("occurred_at").type, pa.timestamp("us"))
        self.assertIsNone(schema.field("occurred_at").type.tz)
        self.assertEqual(schema.field("received_at").type, pa.timestamp("us"))
        self.assertEqual(schema.field("schema_version").type, pa.int32())
        self.assertEqual(schema.field("promoted_amount_cents").type, pa.int64())
        self.assertEqual(schema.field("properties").type, pa.string())
        self.assertEqual(pf.metadata.num_row_groups, 12)
        self.assertEqual(pf.metadata.num_rows, self.rows)
        # Timestamps are time-ordered across row groups to exercise pruning.
        first = pf.read_row_group(0, columns=["occurred_at"]).column(0)
        last = pf.read_row_group(11, columns=["occurred_at"]).column(0)
        self.assertLess(first[0].as_py(), last[-1].as_py())

    def test_properties_json_and_distributions(self):
        import pyarrow.parquet as pq

        table = pq.read_table(self.path, columns=["properties", "event_type", "source"])
        props = table.column("properties").to_pylist()[:200]
        for value in props:
            parsed = json.loads(value)
            self.assertIsInstance(parsed, dict)
            self.assertIn("pad", parsed)
        self.assertEqual(set(table.column("event_type").to_pylist()) - set(
            fixture.EVENT_TYPES
        ), set())
        self.assertTrue(set(table.column("source").to_pylist()) <= {"web", "mobile", "api"})

    def _sha256(self, path):
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()


class ParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="exp001-parity-test-")
        cls.rows = 12000
        cls.path = os.path.join(cls.tmp, "events.parquet")
        fixture.generate_fixture(cls.path, rows=cls.rows, seed=20261201, row_group_size=1000)
        cls.df = engines.DataFusionEngine(cls.path)
        cls.du = engines.DuckDBEngine(cls.path)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_queries_cover_required_classes(self):
        names = [q["name"] for q in queries.QUERIES]
        self.assertEqual(
            names,
            [
                "projection_narrow",
                "predicate_range",
                "predicate_equality",
                "aggregation_group_by",
                "sort_limit",
                "narrow_filtered_aggregate",
            ],
        )
        kinds = " ".join(q["kind"] for q in queries.QUERIES).lower()
        for word in ("projection", "range", "equality", "aggregation", "sort", "limit"):
            self.assertIn(word, kinds)
        for q in queries.QUERIES:
            self.assertTrue(q["sql"])
            self.assertTrue(q["required_columns"])
            self.assertNotIn("properties", q["required_columns"])
            self.assertNotIn("read_parquet", q["sql"])

    def test_identical_results_and_parity_hash(self):
        reference = queries.reference_results(self.path)
        for q in queries.QUERIES:
            df_rows, du_rows = self.df.execute(q["sql"]), self.du.execute(q["sql"])
            self.assertEqual(engines.result_hash(df_rows), engines.result_hash(du_rows), q["name"])
            self.assertEqual(df_rows, du_rows, q["name"])
            self.assertEqual(df_rows, reference[q["name"]], q["name"])

    def test_expected_result_invariants(self):
        ref = queries.reference_results(self.path)
        self.assertEqual(ref["predicate_range"][0][0] > 0, True)
        self.assertGreater(ref["predicate_equality"][0][0], 0)
        agg = ref["aggregation_group_by"]
        self.assertEqual(len(agg), len(fixture.EVENT_TYPES))
        self.assertEqual(sum(row[1] for row in agg), self.rows)
        self.assertEqual(len(ref["sort_limit"]), 100)
        occurred = [row[1] for row in ref["sort_limit"]]
        self.assertEqual(occurred, sorted(occurred, reverse=True))
        self.assertEqual(len(ref["projection_narrow"]), 100)
        for row in ref["projection_narrow"]:
            self.assertEqual(len(row), 2)

    def test_pushdown_plans_and_row_group_pruning(self):
        df_ev = engines.collect_pushdown_evidence("datafusion", self.path)
        du_ev = engines.collect_pushdown_evidence("duckdb", self.path)
        for q in queries.QUERIES:
            name = q["name"]
            df_e, du_e = df_ev[name], du_ev[name]
            self.assertTrue(df_e["projection_pushdown"], name)
            self.assertTrue(du_e["projection_pushdown"], name)
            self.assertFalse(df_e["properties_referenced"], name)
            self.assertFalse(du_e["properties_referenced"], name)
            if q.get("has_predicate"):
                self.assertTrue(df_e["predicate_pushdown"], name)
                self.assertTrue(du_e["predicate_pushdown"], name)
            if q.get("expects_row_group_pruning"):
                self.assertGreater(df_e["row_groups_total"], 1, name)
                self.assertGreater(df_e["row_groups_pruned"], 0, name)
                self.assertLess(
                    df_e["row_groups_matched"], df_e["row_groups_total"], name
                )
                self.assertTrue(du_e["scan_filters_present"], name)
                self.assertTrue(du_e["bytes_read_below_file_size"], name)
                self.assertTrue(du_e["filtered_scan_bytes_read_evidence"], name)
        # Projection query must not read the wide properties column.
        self.assertEqual(
            set(df_ev["projection_narrow"]["projection_columns"])
            - {"event_id", "occurred_at", "event_type"},
            set(),
        )


class CancellationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="exp001-cancel-test-")
        cls.rows = 12000
        cls.path = os.path.join(cls.tmp, "events.parquet")
        fixture.generate_fixture(cls.path, rows=cls.rows, seed=20261201, row_group_size=1000)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_duckdb_cancel_interrupts_and_engine_usable(self):
        record = engines.duckdb_cancellation_probe(
            self.path, expected_rows=self.rows, interrupt_after_s=0.2, join_timeout_s=8.0
        )
        self.assertTrue(record["supported"])
        self.assertTrue(record["interrupted"], record)
        self.assertEqual(record["status"], "error")
        self.assertIn("interrupt", record["error"].lower())
        self.assertLess(record["stop_latency_ms"], 4000.0)
        self.assertTrue(record["usable_after"])
        self.assertEqual(record["post_check_rows"], self.rows)

    def test_datafusion_cancellation_support_recorded_honestly(self):
        record = engines.datafusion_cancellation_probe(self.path, expected_rows=self.rows)
        self.assertIn("supported", record)
        self.assertIn("api", record)
        self.assertIn("reason", record)
        # 56.0.0 Python binding does not expose a cancellation API; either way the
        # post-failure usability check must pass.
        self.assertTrue(record["usable_after"])
        self.assertEqual(record["post_check_rows"], self.rows)
        if not record["supported"]:
            self.assertIn(
                "python",
                record["reason"].lower() + " " + str(record["api"] or "").lower(),
            )


class ArtifactsTest(unittest.TestCase):
    def test_publish_sha256sums_covers_all_files(self):
        import run_exp001

        tmp = tempfile.mkdtemp(prefix="exp001-sha-test-")
        try:
            os.makedirs(os.path.join(tmp, "raw"))
            Path(tmp, "README.md").write_text("hello\n")
            Path(tmp, "raw", "x.jsonl").write_text("{}\n")
            Path(tmp, "raw", "y.csv").write_text("a,b\n1,2\n")
            sums = run_exp001.publish_sha256sums(tmp)
            lines = Path(sums).read_text().strip().splitlines()
            self.assertEqual(len(lines), 3)
            names = [line.split()[-1] for line in lines]
            self.assertIn("./README.md", names)
            self.assertIn("./raw/x.jsonl", names)
            self.assertIn("./raw/y.csv", names)
            self.assertNotIn("./SHA256SUMS", names)
            for line in lines:
                digest, name = line.split()
                path = os.path.join(tmp, name[2:])
                self.assertEqual(digest, hashlib.sha256(Path(path).read_bytes()).hexdigest())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_canonical_result_value_normalisation(self):
        dt = datetime.datetime(2026, 12, 1, 6, 0, 0, 123456)
        self.assertEqual(
            engines.canonical_value(dt),
            int((dt - datetime.datetime(1970, 1, 1)).total_seconds() * 1_000_000),
        )
        self.assertEqual(engines.canonical_value(Decimal("42")), 42)
        self.assertEqual(engines.canonical_value("abc"), "abc")
        self.assertIsNone(engines.canonical_value(None))


class DecisionRulesTest(unittest.TestCase):
    def _records(self, per_run):
        records = []
        for engine_name in ("datafusion", "duckdb"):
            for query in queries.QUERIES:
                name = query["name"]
                for run_index, value in enumerate(per_run[name][engine_name]):
                    for sample in range(2):
                        records.append(
                            {
                                "record_type": "latency",
                                "engine": engine_name,
                                "phase": "timed",
                                "query": name,
                                "run_index": run_index,
                                "sample": sample,
                                "latency_ms": value,
                                "peak_rss_bytes_after": 100 * 1024 * 1024,
                            }
                        )
            for run_index in range(2):
                records.append(
                    {
                        "record_type": "run_summary",
                        "engine": engine_name,
                        "run_index": run_index,
                        "baseline_rss_bytes": 50 * 1024 * 1024,
                        "peak_rss_bytes": 100 * 1024 * 1024,
                    }
                )
        return records

    def _synthetic_latency(self, query_values):
        latency = {}
        for engine_name in ("datafusion", "duckdb"):
            latency[engine_name] = {"queries": {}}
            for query in queries.QUERIES:
                spec = query_values[query["name"]][engine_name]
                latency[engine_name]["queries"][query["name"]] = {
                    "p50_ms": spec["p50"],
                    "p95_ms": spec["p95"],
                    "per_run_p50_ms": spec["runs_p50"],
                    "per_run_p95_ms": spec["runs_p95"],
                }
        return latency

    def test_aggregate_latency_reports_run_variance_and_threshold(self):
        import run_exp001

        per_run = {}
        for query in queries.QUERIES:
            per_run[query["name"]] = {
                "datafusion": [5.0, 5.0],
                "duckdb": [4.0, 4.0],
            }
        per_run["projection_narrow"] = {
            "datafusion": [10.0, 20.0],
            "duckdb": [7.0, 7.0],
        }
        records = self._records(per_run)
        latency = run_exp001.aggregate_latency(records, runs=2, samples=2)
        q = latency["datafusion"]["queries"]["projection_narrow"]
        self.assertEqual(q["per_run_p50_ms"], [10.0, 20.0])
        self.assertEqual(q["per_run_p95_ms"], [10.0, 20.0])
        self.assertEqual(q["per_run_p50_median_ms"], 15.0)
        self.assertEqual(q["per_run_p95_median_ms"], 15.0)
        self.assertAlmostEqual(q["per_run_p50_spread_pct"], 66.7, places=1)
        self.assertEqual(len(q["per_run"]), 2)
        self.assertEqual(q["per_run"][1]["p50_ms"], 20.0)
        variance = run_exp001.build_variance_analysis(latency)
        self.assertTrue(variance["provisional"])
        self.assertEqual(variance["threshold_pct"], 20.0)
        flagged_p50 = {
            (r["engine"], r["query"])
            for r in variance["per_run_p50_spread_above_threshold"]
        }
        self.assertEqual(flagged_p50, {("datafusion", "projection_narrow")})
        flagged_p95 = {
            (r["engine"], r["query"])
            for r in variance["per_run_p95_spread_above_threshold"]
        }
        self.assertEqual(flagged_p95, {("datafusion", "projection_narrow")})

    def test_comparison_decision_ratios_thresholds_and_sensitivity(self):
        import run_exp001

        values = {}
        for query in queries.QUERIES:
            values[query["name"]] = {
                "datafusion": {
                    "p50": 11.0,
                    "p95": 11.0,
                    "runs_p50": [11.0] * 5,
                    "runs_p95": [11.0] * 5,
                },
                "duckdb": {
                    "p50": 10.0,
                    "p95": 10.0,
                    "runs_p50": [10.0] * 5,
                    "runs_p95": [10.0] * 5,
                },
            }
        values["projection_narrow"] = {
            "datafusion": {
                "p50": 14.5,
                "p95": 18.0,
                "runs_p50": [10.0] * 5,
                "runs_p95": [16.0] * 5,
            },
            "duckdb": {
                "p50": 10.0,
                "p95": 10.0,
                "runs_p50": [7.0] * 5,
                "runs_p95": [10.0] * 5,
            },
        }
        comparison = run_exp001._comparison(self._synthetic_latency(values))
        self.assertTrue(comparison["datafusion_within_1_5x_duckdb_on_aggregate_narrow_p50"])
        self.assertFalse(comparison["datafusion_within_1_5x_duckdb_on_aggregate_narrow_p95"])
        self.assertFalse(
            comparison["datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p95"]
        )
        self.assertAlmostEqual(
            comparison["max_aggregate_narrow_p95_ratio"], 1.8, places=3
        )
        pq = comparison["per_query"]["projection_narrow"]
        self.assertAlmostEqual(pq["ratio_of_median_per_run_p50"], 10.0 / 7.0, places=3)
        self.assertAlmostEqual(pq["ratio_of_median_per_run_p95"], 1.6, places=3)
        self.assertTrue(
            comparison[
                "datafusion_within_1_5x_duckdb_on_aggregate_narrow_ratio_of_median_per_run_p50"
            ]
        )
        self.assertFalse(
            comparison[
                "datafusion_within_1_5x_duckdb_on_aggregate_narrow_ratio_of_median_per_run_p95"
            ]
        )
        self.assertAlmostEqual(
            comparison["max_aggregate_narrow_ratio_of_median_per_run_p50"],
            10.0 / 7.0,
            places=3,
        )

        values["projection_narrow"]["datafusion"]["p50"] = 25.0
        values["projection_narrow"]["datafusion"]["p95"] = 25.0
        values["projection_narrow"]["datafusion"]["runs_p50"] = [25.0] * 5
        values["projection_narrow"]["datafusion"]["runs_p95"] = [25.0] * 5
        comparison = run_exp001._comparison(self._synthetic_latency(values))
        self.assertTrue(
            comparison["datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p50"]
        )
        self.assertTrue(
            comparison["datafusion_exceeds_2x_duckdb_on_any_aggregate_narrow_p95"]
        )


class ReproducibilityTest(unittest.TestCase):
    def test_build_commands_is_portable_and_includes_quiet_timeout(self):
        import run_exp001

        commands = run_exp001.build_commands(
            rows=1_000_000,
            seed=20261201,
            row_group_size=65536,
            runs=5,
            warmup=1,
            samples=4,
            require_quiet=30.0,
            quiet_timeout=420.0,
        )
        text = "\n".join(commands)
        self.assertNotIn("/private/var/folders", text)
        self.assertNotIn("exp001-venv/bin", text)
        self.assertIn("python3 -m venv", text)
        self.assertIn('RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"', text)
        self.assertIn('--run-id "$RUN_ID"', text)
        self.assertIn("--require-quiet 30", text)
        self.assertIn("--quiet-timeout 420", text)
        self.assertIn("shasum -a 256 -c SHA256SUMS", text)

    def test_write_artifacts_renders_variance_and_portable_reproduce(self):
        import run_exp001

        tmp = tempfile.mkdtemp(prefix="exp001-artifacts-test-")
        try:
            run_dir = Path(tmp) / "run"
            (run_dir / "raw").mkdir(parents=True)
            per_run = {}
            for query in queries.QUERIES:
                per_run[query["name"]] = {
                    "datafusion": [5.0, 5.0],
                    "duckdb": [4.0, 4.0],
                }
            per_run["projection_narrow"] = {
                "datafusion": [10.0, 20.0],
                "duckdb": [7.0, 7.0],
            }
            records = DecisionRulesTest()._records(per_run)
            latency = run_exp001.aggregate_latency(records, runs=2, samples=2)
            for engine_name in ("datafusion", "duckdb"):
                latency[engine_name]["warmup_per_run"] = 1
            comparison = run_exp001._comparison(latency)
            pushdown = {
                engine_name: {
                    query["name"]: {
                        "projection_pushdown": True,
                        "predicate_pushdown": bool(query.get("has_predicate")),
                        "properties_referenced": False,
                        "row_groups_total": 16,
                        "row_groups_matched": 2,
                        "row_groups_pruned": 14,
                        "file_size_bytes": 1000,
                        "profile": {"total_bytes_read": 100},
                    }
                    for query in queries.QUERIES
                }
                for engine_name in ("datafusion", "duckdb")
            }
            parity_records = [
                {
                    "engine": engine_name,
                    "query": query["name"],
                    "result_sha256": "a" * 64,
                    "matches_reference": True,
                    "matches_other_engine": True,
                }
                for engine_name in ("datafusion", "duckdb")
                for query in queries.QUERIES
            ]
            commands = run_exp001.build_commands(
                rows=1000,
                seed=1,
                row_group_size=100,
                runs=2,
                warmup=1,
                samples=2,
                require_quiet=30.0,
                quiet_timeout=420.0,
            )
            config = {
                "commands": commands,
                "parameters": {},
                "source_sha256": {},
            }
            environment = {
                "os": "test-os",
                "cpu_model": "test-cpu",
                "logical_cpus": 2,
                "memory_bytes": 1024,
                "python_version": "3.12",
                "packages": {"datafusion": "x", "duckdb": "y"},
                "repository_commit": "abc",
                "repository_branch": "test",
                "lockfile_sha256": "def",
            }
            footprint = {
                "packages": [
                    {
                        "package": "duckdb",
                        "version": "1.5.2",
                        "installed_distribution_mb": 1.0,
                        "package_dir_mb": 1.0,
                        "native_files": [],
                        "wheel": None,
                        "license": "MIT",
                    }
                ],
                "cargo_lock_datafusion_crate_present": False,
                "cargo_lock_duckdb_crate_present": False,
            }
            fixture_manifest = {
                "rows": 1000,
                "seed": 1,
                "row_group_size": 100,
                "compression": "zstd",
                "file_size_bytes": 1000,
                "sha256": "b" * 64,
                "payload_class_counts": {"sparse": 1, "typical": 1, "verbose": 1},
                "payload_bytes": {
                    "sparse": {"mean": 256},
                    "typical": {"mean": 1024},
                    "verbose": {"mean": 4096},
                },
            }
            cancellation = {
                "duckdb": {
                    "supported": True,
                    "interrupted": True,
                    "stop_latency_ms": 1.0,
                    "usable_after": True,
                    "post_check_rows": 1000,
                },
                "datafusion": {
                    "supported": False,
                    "usable_after": True,
                    "reason": "test",
                },
            }
            run_exp001.write_artifacts(
                run_dir,
                "20260101T000000Z",
                config,
                environment,
                {"required_seconds": 30, "ok": True, "waited_seconds": 30},
                fixture_manifest,
                parity_records,
                pushdown,
                latency,
                cancellation,
                footprint,
                comparison,
                ["test limitation"],
            )
            summary = json.loads((run_dir / "summary.json").read_text())
            self.assertTrue(summary["variance_analysis"]["provisional"])
            self.assertEqual(
                summary["variance_analysis"]["per_run_p50_spread_above_threshold"][0][
                    "query"
                ],
                "projection_narrow",
            )
            self.assertEqual(
                (run_dir / "commands.txt").read_text().strip().splitlines(), commands
            )
            summary_md = (run_dir / "summary.md").read_text()
            self.assertIn("Run-to-run variance", summary_md)
            self.assertIn("provisional", summary_md.lower())
            readme = (run_dir / "README.md").read_text()
            self.assertIn("Run-to-run variance", readme)
            self.assertIn("--quiet-timeout 420", readme)
            self.assertNotIn("/private/var/folders", readme)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
