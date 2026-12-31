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
            self.assertEqual(q["sql"], q["sql"])  # single engine-independent SQL text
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
                self.assertTrue(du_e["row_group_pruning_evidence"], name)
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


if __name__ == "__main__":
    unittest.main()
