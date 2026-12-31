"""Unit tests for EXP-003 helper logic (no PostgreSQL required).

Written before the harness implementation (TDD). Covers deterministic fixture/schema,
Parquet whole-block and column-chunk codecs/checksums/reassembly, binary COPY framing,
query aggregate semantics, nearest-rank statistics/decision rules and report rendering.
"""

from __future__ import annotations

import hashlib
import json
import struct
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa  # noqa: E402

from exp003 import build, codec, fixture, pgwire, queries, report, stats  # noqa: E402
from exp003.errors import ChecksumMismatch, CorruptChunk, MissingChunk  # noqa: E402


class FixtureTest(unittest.TestCase):
    def test_schema_matches_fmt002_v1_shape(self):
        schema = fixture.SCHEMA
        expected = [
            ("event_id", pa.binary(16), False),
            ("occurred_at", pa.timestamp("us", tz="UTC"), False),
            ("received_at", pa.timestamp("us", tz="UTC"), False),
            ("event_type", pa.dictionary(pa.uint16(), pa.utf8()), False),
            ("schema_version", pa.uint16(), False),
            ("format_version", pa.uint16(), False),
            ("customer_id", pa.utf8(), True),
            ("external_id", pa.utf8(), True),
            ("anonymous_id", pa.utf8(), True),
            ("message_id", pa.utf8(), True),
            ("source", pa.dictionary(pa.uint8(), pa.utf8()), False),
            ("ingest_seq", pa.uint64(), True),
            ("promoted_revenue_usd", pa.float64(), True),
            ("promoted_plan", pa.utf8(), True),
            ("promoted_quantity", pa.int64(), True),
            ("properties", pa.utf8(), False),
        ]
        self.assertEqual([(f.name, f.type, f.nullable) for f in schema], expected)
        self.assertEqual(schema.names[-1], "properties")
        self.assertEqual(
            [c["name"] for c in fixture.PROMOTED_COLUMNS],
            ["promoted_revenue_usd", "promoted_plan", "promoted_quantity"],
        )
        fp = fixture.schema_fingerprint()
        self.assertEqual(len(fp), 64)
        self.assertEqual(fp, fixture.schema_fingerprint())

    def test_distributions_cover_reference_and_typical_payload_sizes(self):
        for name, target in (("reference", 512), ("typical", 1024)):
            table = fixture.table(name, 300, batch_size=137)
            props = table.column("properties").to_pylist()
            sizes = [len(p.encode("utf-8")) for p in props]
            self.assertTrue(all(s == target for s in sizes), f"{name}: {min(sizes)}..{max(sizes)} vs {target}")

    def test_fixture_deterministic_across_batch_sizes_and_start_index(self):
        a = fixture.table("reference", 250, batch_size=64, start_index=1000)
        b = fixture.table("reference", 250, batch_size=250, start_index=1000)
        self.assertEqual(fixture.logical_digest(a), fixture.logical_digest(b))
        self.assertTrue(fixture.tables_equal(a, b))
        block = fixture.block_table("reference", 1, 120, base_index=1000)
        c = fixture.table("reference", 120, start_index=1000 + 120)
        self.assertEqual(fixture.logical_digest(block), fixture.logical_digest(c))
        # Different payload class or start index differs.
        self.assertNotEqual(fixture.logical_digest(a), fixture.logical_digest(fixture.table("typical", 250, start_index=1000)))
        self.assertNotEqual(fixture.logical_digest(a), fixture.logical_digest(fixture.table("reference", 250, start_index=0)))

    def test_canonical_event_values_and_promoted_extraction(self):
        table = fixture.table("typical", 500, start_index=17)
        ids = table.column("event_id").to_pylist()
        self.assertEqual(len(set(ids)), len(ids))
        self.assertTrue(all(isinstance(v, bytes) and len(v) == 16 for v in ids))
        occ = table.column("occurred_at").to_pylist()
        self.assertEqual(occ, sorted(occ))
        self.assertTrue(all(v is not None for v in table.column("format_version").to_pylist()))
        self.assertTrue(all(v == 1 for v in table.column("format_version").to_pylist()))
        props = table.column("properties").to_pylist()
        for raw in props[:100]:
            obj = json.loads(raw)
            self.assertEqual(
                fixture.canonical_json_bytes(obj).decode("utf-8"), raw
            )
        promoted = fixture.extract_promoted(props)
        for name in ("promoted_revenue_usd", "promoted_plan", "promoted_quantity"):
            self.assertEqual(table.column(name).to_pylist(), promoted[name])
        all_props = [json.loads(p) for p in props]
        self.assertTrue(any(isinstance(p.get("revenue_usd"), float) for p in all_props))
        self.assertTrue(any(isinstance(p.get("revenue_usd"), str) for p in all_props))
        self.assertTrue(any(p.get("_note") and "é" in p["_note"] for p in all_props))
        # Wrong-type promoted values are null, never coerced.
        qty = table.column("promoted_quantity").to_pylist()
        raw_qty = [json.loads(p).get("quantity") for p in props]
        for decoded, raw in zip(qty, raw_qty):
            self.assertEqual(decoded, raw if isinstance(raw, int) and not isinstance(raw, bool) else None)

    def test_canonical_json_profile(self):
        self.assertEqual(fixture.canonical_json_bytes({"b": 1, "a": "é"}), b'{"a":"\xc3\xa9","b":1}')
        self.assertEqual(fixture.canonical_json_bytes({"x": -0.0}), b'{"x":0}')
        self.assertEqual(fixture.canonical_json_bytes({"n": None, "t": True}), b'{"n":null,"t":true}')


class QueryTest(unittest.TestCase):
    def test_query_column_sets(self):
        self.assertEqual(
            queries.columns_for("narrow_projection"),
            ["occurred_at", "event_type", "promoted_revenue_usd"],
        )
        self.assertEqual(queries.columns_for("wide_projection"), fixture.SCHEMA.names)
        self.assertEqual(queries.columns_for("narrow_filtered_aggregate"), queries.NARROW_COLUMNS)

    def test_filter_spec_and_aggregate_semantics(self):
        fs = queries.filter_spec(base_index=0, total_rows=1000)
        self.assertEqual(fs["event_type"], "order_completed")
        self.assertLess(fs["occurred_at_gte_us"], fs["occurred_at_lt_us"])
        table = fixture.table("reference", 1000)
        expected = queries.compute_aggregate(table, fs)
        self.assertEqual(expected["count"], sum(
            1
            for et, ts in zip(
                table.column("event_type").to_pylist(),
                table.column("occurred_at").cast(pa.int64()).to_pylist(),
            )
            if et == "order_completed"
            and fs["occurred_at_gte_us"] <= ts < fs["occurred_at_lt_us"]
        ))
        self.assertGreater(expected["count"], 0)
        # Filtering a sliced copy gives the same result (row-group/chunk agnostic).
        table2 = pa.concat_tables([table.slice(0, 333), table.slice(333)])
        self.assertEqual(queries.compute_aggregate(table2, fs), expected)
        self.assertTrue(queries.aggregate_matches(expected, expected))


class CodecTest(unittest.TestCase):
    def setUp(self):
        self.table = fixture.table("reference", 700, start_index=42)
        self.config = codec.ParquetConfig(row_group_size=300)

    def test_whole_block_roundtrip_determinism_and_metadata(self):
        block = codec.encode_whole_block(self.table, "reference", 0, self.config)
        self.assertEqual(block.row_count, 700)
        self.assertEqual(block.row_groups, 3)
        self.assertTrue(block.data.startswith(b"PAR1"))
        self.assertEqual(block.sha256, hashlib.sha256(block.data).hexdigest())
        self.assertEqual(block.sha256, codec.sha256_bytes(block.data))
        block2 = codec.encode_whole_block(self.table, "reference", 0, self.config)
        self.assertEqual(block.data, block2.data)
        meta = codec.parquet_info(block.data)
        self.assertEqual(meta["num_rows"], 700)
        self.assertEqual(meta["num_row_groups"], 3)
        for key in (
            "open_engage.format_version",
            "open_engage.schema_fingerprint",
            "open_engage.codec",
            "open_engage.zstd_level",
            "open_engage.checksum_algorithm",
            "open_engage.checksum_scope",
        ):
            self.assertIn(key.encode(), meta["metadata"])
        decoded = codec.decode_verified(block.data, block.sha256)
        self.assertTrue(fixture.tables_equal(decoded, self.table))
        self.assertEqual(fixture.logical_digest(decoded), fixture.logical_digest(self.table))
        projected = codec.decode_verified(
            block.data, block.sha256, columns=queries.NARROW_COLUMNS
        )
        self.assertEqual(projected.column_names, queries.NARROW_COLUMNS)
        self.assertEqual(
            fixture.logical_digest(projected),
            fixture.logical_digest(self.table.select(queries.NARROW_COLUMNS)),
        )

    def test_checksum_and_corruption_fail_loudly(self):
        block = codec.encode_whole_block(self.table, "reference", 0, self.config)
        with self.assertRaises(ChecksumMismatch):
            codec.verify_checksum(block.data + b"x", block.sha256)
        tampered = bytearray(block.data)
        tampered[len(tampered) // 2] ^= 0x01
        with self.assertRaises(ChecksumMismatch):
            codec.decode_verified(bytes(tampered), block.sha256)
        with self.assertRaises(CorruptChunk):
            codec.decode_verified(b"PAR1not-a-real-parquet-file", block.sha256) if False else codec.decode_unverified_parquet(b"PAR1not-a-real-parquet-file")

    def test_column_chunks_are_valid_parquet_and_reassemble(self):
        chunked = codec.encode_chunked_block(self.table, "reference", 0, self.config)
        self.assertEqual(len(chunked.chunks), len(fixture.SCHEMA))
        self.assertEqual([c.column_name for c in chunked.chunks], fixture.SCHEMA.names)
        self.assertEqual(chunked.row_count, 700)
        self.assertEqual(chunked.row_groups, 3)
        by_name = {}
        for idx, chunk in enumerate(chunked.chunks):
            self.assertEqual(chunk.column_ordinal, idx)
            self.assertTrue(chunk.data.startswith(b"PAR1"))
            self.assertEqual(chunk.sha256, hashlib.sha256(chunk.data).hexdigest())
            info = codec.parquet_info(chunk.data)
            self.assertEqual(info["num_rows"], 700)
            self.assertEqual(info["num_row_groups"], 3)
            self.assertEqual(info["num_columns"], 1)
            self.assertEqual(info["column_names"], [chunk.column_name])
            self.assertIn(b"open_engage.column_name", info["metadata"])
            decoded = codec.decode_verified(chunk.data, chunk.sha256)
            self.assertEqual(decoded.num_rows, 700)
            by_name[chunk.column_name] = decoded
            self.assertFalse(chunk.metadata.get("open_engage.checksum_scope") == "whole_block")
        reassembled = codec.assemble_chunks(fixture.SCHEMA, fixture.SCHEMA.names, by_name)
        self.assertTrue(fixture.tables_equal(reassembled, self.table))
        self.assertEqual(fixture.logical_digest(reassembled), fixture.logical_digest(self.table))
        narrow = codec.assemble_chunks(fixture.SCHEMA, queries.NARROW_COLUMNS, by_name)
        self.assertEqual(narrow.column_names, queries.NARROW_COLUMNS)
        self.assertEqual(
            fixture.logical_digest(narrow),
            fixture.logical_digest(self.table.select(queries.NARROW_COLUMNS)),
        )
        with self.assertRaises(MissingChunk):
            codec.assemble_chunks(
                fixture.SCHEMA,
                queries.NARROW_COLUMNS,
                {k: v for k, v in by_name.items() if k != "event_type"},
            )
        chunked2 = codec.encode_chunked_block(self.table, "reference", 0, self.config)
        self.assertEqual([c.data for c in chunked.chunks], [c.data for c in chunked2.chunks])

    def test_tampered_chunk_fails_checksum(self):
        chunked = codec.encode_chunked_block(self.table, "reference", 0, self.config)
        chunk = chunked.chunks[0]
        bad = bytearray(chunk.data)
        bad[-10] ^= 0xFF
        with self.assertRaises(ChecksumMismatch):
            codec.decode_verified(bytes(bad), chunk.sha256)


class PgwireBinaryCopyTest(unittest.TestCase):
    def test_binary_copy_roundtrip_and_types(self):
        rows = [
            (
                uuid.UUID("00112233-4455-6677-8899-aabbccddeeff").bytes,
                "hello",
                b"\x00\x01\xff",
                123456789,
                42,
                {"b": 1, "a": "é"},
                None,
            ),
            (
                bytes(range(16)),
                "world",
                b"",
                -7,
                -1,
                {"nested": [1, 2, 3]},
                None,
            ),
        ]
        encoders = [
            pgwire.encode_uuid,
            pgwire.encode_text,
            pgwire.encode_bytea,
            pgwire.encode_int8,
            pgwire.encode_int4,
            pgwire.encode_jsonb,
            pgwire.encode_bytea,
        ]
        decoders = [None, pgwire.decode_text, None, pgwire.decode_int8, pgwire.decode_int4, pgwire.decode_jsonb, None]
        blob = pgwire.encode_copy_binary(rows, encoders)
        self.assertTrue(blob.startswith(pgwire.COPY_BINARY_HEADER))
        parsed = pgwire.parse_copy_binary(blob, decoders)
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0][0], rows[0][0])
        self.assertEqual(parsed[0][1:5], rows[0][1:5])
        self.assertEqual(parsed[0][5], {"a": "é", "b": 1})
        self.assertIsNone(parsed[0][6])
        self.assertEqual(parsed[1][5], {"nested": [1, 2, 3]})
        # Empty row set is a valid COPY stream.
        self.assertEqual(pgwire.parse_copy_binary(pgwire.encode_copy_binary([], encoders), decoders), [])

    def test_malformed_copy_stream_raises(self):
        with self.assertRaises(CorruptChunk):
            pgwire.parse_copy_binary(b"not-a-copy-stream")
        with self.assertRaises(CorruptChunk):
            pgwire.parse_copy_binary(pgwire.COPY_BINARY_HEADER + struct.pack("!II", 0, 0) + struct.pack("!h", 1) + struct.pack("!i", 5) + b"abc")
        header = pgwire.COPY_BINARY_HEADER + struct.pack("!II", 0, 0)
        with self.assertRaises(CorruptChunk):
            pgwire.parse_copy_binary(header + struct.pack("!h", -1) + b"trailing")

    def test_sql_literal_escaping(self):
        self.assertEqual(pgwire.sql_literal("a'b"), "'a''b'")
        self.assertEqual(pgwire.sql_literal(None), "NULL")
        self.assertEqual(pgwire.sql_literal(12), "12")
        self.assertEqual(pgwire.sql_literal(True), "TRUE")


class StatsTest(unittest.TestCase):
    def test_nearest_rank_percentiles(self):
        self.assertEqual(stats.nearest_rank_percentile([1, 2, 3, 4, 5], 0), 1)
        self.assertEqual(stats.nearest_rank_percentile([1, 2, 3, 4, 5], 50), 3)
        self.assertEqual(stats.nearest_rank_percentile([1, 2, 3, 4, 5], 95), 5)
        self.assertEqual(stats.nearest_rank_percentile([5, 4, 3, 2, 1], 100), 5)
        with self.assertRaises(ValueError):
            stats.nearest_rank_percentile([1], 101)
        with self.assertRaises(ValueError):
            stats.nearest_rank_percentile([], 50)

    def test_summarize_metric_and_variance(self):
        samples = {1: [10, 11, 12], 2: [20, 21, 22], 3: [30, 31, 32], 4: [40, 41, 42], 5: [50, 51, 52]}
        summary = stats.summarize_metric(samples)
        self.assertEqual(summary["runs"], 5)
        self.assertEqual(summary["samples_per_run"], 3)
        self.assertEqual(summary["per_run_median"], [11, 21, 31, 41, 51])
        self.assertEqual(summary["median_of_run_medians"], 31.0)
        self.assertEqual(summary["min_run_median"], 11.0)
        self.assertEqual(summary["max_run_median"], 51.0)
        self.assertAlmostEqual(summary["variance_range_pct"], (51 - 11) / 31.0 * 100)
        self.assertTrue(summary["variance_gt_20_pct"])
        summary2 = stats.summarize_metric({iry: [100, 101, 102] for iry in range(1, 6)})
        self.assertFalse(summary2["variance_gt_20_pct"])
        self.assertEqual(summary2["p95"], 102)

    def test_decision_rule_thresholds(self):
        def variant(layout, dataset, qclass, median_ms, bytes_fetched):
            return {
                "layout": layout,
                "dataset": dataset,
                "query_class": qclass,
                "bytes_fetched": bytes_fetched,
                "total_ms": {
                    "median_of_run_medians": median_ms,
                    "p50": median_ms,
                    "p95": median_ms,
                },
            }
        variants = [
            variant("whole_block", "reference", "narrow_projection", 30.0, 18000000),
            variant("column_chunks", "reference", "narrow_projection", 10.0, 500000),
            variant("whole_block", "reference", "wide_projection", 100.0, 18000000),
            variant("column_chunks", "reference", "wide_projection", 110.0, 19000000),
            variant("whole_block", "reference", "narrow_filtered_aggregate", 32.0, 18000000),
            variant("column_chunks", "reference", "narrow_filtered_aggregate", 12.0, 500000),
            variant("whole_block", "typical", "narrow_projection", 40.0, 30000000),
            variant("column_chunks", "typical", "narrow_projection", 10.0, 500000),
            variant("whole_block", "typical", "narrow_filtered_aggregate", 42.0, 30000000),
            variant("column_chunks", "typical", "narrow_filtered_aggregate", 12.0, 500000),
        ]
        decision = stats.compute_decision(variants)
        ratio = decision["ratios"]["reference"]["narrow_projection"]
        self.assertEqual(ratio["bytes_whole_over_chunked"], 36.0)
        self.assertAlmostEqual(ratio["latency_whole_over_chunked_p50"], 3.0)
        self.assertAlmostEqual(ratio["latency_whole_over_chunked_p95"], 3.0)
        self.assertTrue(decision["narrow_latency_gt_2x"])
        self.assertTrue(decision["narrow_transfer_gt_4x"])
        self.assertTrue(decision["chunked_latency_materially_lower"])
        self.assertTrue(decision["chunking_condition_met"])
        self.assertIn("column", decision["recommendation"].lower())
        # A fast whole-block case keeps whole-block.
        variants2 = [
            variant("whole_block", "reference", "narrow_projection", 11.0, 18000000),
            variant("column_chunks", "reference", "narrow_projection", 10.0, 500000),
            variant("whole_block", "reference", "narrow_filtered_aggregate", 11.0, 18000000),
            variant("column_chunks", "reference", "narrow_filtered_aggregate", 10.0, 500000),
            variant("whole_block", "reference", "wide_projection", 100.0, 18000000),
            variant("column_chunks", "reference", "wide_projection", 110.0, 19000000),
        ]
        decision2 = stats.compute_decision(variants2)
        self.assertFalse(decision2["narrow_latency_gt_2x"])
        self.assertFalse(decision2["chunked_latency_materially_lower"])
        self.assertFalse(decision2["chunking_condition_met"])
        self.assertIn("whole-block", decision2["recommendation"].lower())

    def test_decision_rule_requires_all_datasets_and_narrow_classes(self):
        def variant(layout, dataset, qclass, median_ms, bytes_fetched):
            return {
                "layout": layout,
                "dataset": dataset,
                "query_class": qclass,
                "bytes_fetched": bytes_fetched,
                "total_ms": {
                    "median_of_run_medians": median_ms,
                    "p50": median_ms,
                    "p95": median_ms,
                },
            }

        def narrow_pair(dataset, projection_whole, aggregate_whole, chunked_bytes, whole_bytes):
            return [
                variant("whole_block", dataset, "narrow_projection", projection_whole, whole_bytes),
                variant("column_chunks", dataset, "narrow_projection", 10.0, chunked_bytes),
                variant("whole_block", dataset, "narrow_filtered_aggregate", aggregate_whole, whole_bytes),
                variant("column_chunks", dataset, "narrow_filtered_aggregate", 12.0, chunked_bytes),
            ]

        # One dataset meets the rule, the other does not: must not pass on `any`.
        variants = narrow_pair("reference", 30.0, 32.0, 500000, 18000000) + narrow_pair(
            "typical", 11.0, 13.0, 500000, 1000000
        )
        decision = stats.compute_decision(variants)
        self.assertTrue(decision["ratios"]["reference"]["narrow_projection"]["bytes_whole_over_chunked"] > 4.0)
        self.assertFalse(decision["narrow_latency_gt_2x"])
        self.assertFalse(decision["narrow_transfer_gt_4x"])
        self.assertFalse(decision["chunked_latency_materially_lower"])
        self.assertFalse(decision["chunking_condition_met"])
        self.assertIn("whole-block", decision["recommendation"].lower())

        # Both datasets pass projection, but one aggregate narrow class does not: must not pass.
        variants = narrow_pair("reference", 30.0, 32.0, 500000, 18000000) + narrow_pair(
            "typical", 40.0, 12.0, 500000, 18000000
        )
        decision = stats.compute_decision(variants)
        self.assertFalse(decision["narrow_latency_gt_2x"])
        self.assertFalse(decision["chunked_latency_materially_lower"])
        self.assertFalse(decision["chunking_condition_met"])


class BuildTest(unittest.TestCase):
    def test_build_fixture_manifest_files_and_determinism(self):
        config = codec.ParquetConfig(row_group_size=40)
        with tempfile.TemporaryDirectory() as t1, tempfile.TemporaryDirectory() as t2:
            built = build.build_fixture(
                Path(t1),
                payload_classes=("reference", "typical"),
                block_rows=60,
                blocks_per_dataset=2,
                config=config,
            )
            built2 = build.build_fixture(
                Path(t2),
                payload_classes=("reference", "typical"),
                block_rows=60,
                blocks_per_dataset=2,
                config=config,
            )
            self.assertEqual(
                json.dumps(built["manifest"], sort_keys=True),
                json.dumps(built2["manifest"], sort_keys=True),
            )
        # Rebuild in a persistent temp dir to inspect files.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            built = build.build_fixture(
                root,
                payload_classes=("reference",),
                block_rows=60,
                blocks_per_dataset=2,
                config=config,
            )
            manifest = built["manifest"]
            self.assertEqual(manifest["experiment"], "EXP-003")
            self.assertEqual(len(manifest["schema"]["fields"]), 16)
            self.assertEqual(len(manifest["schema"]["fingerprint_sha256"]), 64)
            self.assertEqual(manifest["fixture"]["block_rows"], 60)
            self.assertEqual(manifest["fixture"]["blocks_per_dataset"], 2)
            ds = manifest["datasets"]["reference"]
            self.assertEqual(len(ds["blocks"]), 2)
            self.assertEqual(ds["rows"], 120)
            expected = queries.compute_aggregate(
                fixture.table("reference", 120, start_index=0),
                queries.filter_spec(base_index=0, total_rows=120),
            )
            self.assertTrue(queries.aggregate_matches(ds["expected_aggregate"], expected))
            for block in ds["blocks"]:
                block_id = block["block_id"]
                whole_path = built["whole_paths"][block_id]
                data = whole_path.read_bytes()
                self.assertEqual(block["whole"]["bytes"], len(data))
                self.assertEqual(block["whole"]["sha256"], hashlib.sha256(data).hexdigest())
                self.assertEqual(block["row_count"], 60)
                self.assertEqual(len(block["chunks"]), 16)
                for chunk in block["chunks"]:
                    cpath = built["chunk_paths"][block_id][chunk["column_name"]]
                    cdata = cpath.read_bytes()
                    self.assertEqual(chunk["bytes"], len(cdata))
                    self.assertEqual(chunk["sha256"], hashlib.sha256(cdata).hexdigest())
            self.assertEqual(len(built["chunk_paths"]["reference-0"]), 16)


class ReportTest(unittest.TestCase):
    def test_render_summary_and_checksums(self):
        summary = {
            "experiment": "EXP-003",
            "run_id": "testrun",
            "evidence_label": "Measured (this goal)",
            "fixture_summary": {"seed": 20261231, "block_rows": 100000, "blocks_per_dataset": 2},
            "storage": {"whole_block": {"total_bytes": 1000}, "column_chunks": {"total_bytes": 1100}},
            "variants": [
                {
                    "layout": "whole_block",
                    "dataset": "reference",
                    "query_class": "narrow_projection",
                    "bytes_fetched": 1000,
                    "total_ms": {"median_of_run_medians": 2.5, "p95": 2.8},
                    "variance_range_pct": 1.0,
                }
            ],
            "decision": {
                "ratios": {"reference": {"narrow_projection": {"bytes_whole_over_chunked": 4.0}}},
                "narrow_latency_gt_2x": False,
                "narrow_transfer_gt_4x": False,
                "chunking_condition_met": False,
                "recommendation": "keep whole-block BYTEA per measured rule",
            },
            "checks": {"total": 3, "passed": 3, "required_failures": 0},
            "limitations": ["synthetic fixture"],
        }
        rendered = report.render_summary_md(summary)
        self.assertIn("EXP-003", rendered)
        self.assertIn("Measured (this goal)", rendered)
        self.assertIn("keep whole-block BYTEA per measured rule", rendered)
        self.assertIn("narrow_projection", rendered)
        table = [line for line in rendered.splitlines() if line.startswith("| Layout | Dataset |")]
        self.assertEqual(len(table), 1)
        headers = [cell.strip() for cell in table[0].strip("|").split("|")]
        self.assertEqual(len(headers), len(set(headers)))
        self.assertIn("Total median (ms)", headers)
        self.assertNotIn("Total (ms)", headers)
        self.assertNotIn("Median (ms)", headers)
        readme = report.render_readme(summary)
        self.assertIn("Measured (this goal)", readme)
        self.assertIn("Reproduce", readme)
        self.assertIn("Limitations", readme)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "a.txt").write_text("hello", encoding="utf-8")
            (root / "sub").mkdir()
            (root / "sub" / "b.txt").write_text("world", encoding="utf-8")
            report.write_sha256sums(root)
            lines = (root / "SHA256SUMS").read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertIn(hashlib.sha256(b"hello").hexdigest() + "  a.txt", lines)
            self.assertIn(hashlib.sha256(b"world").hexdigest() + "  sub/b.txt", lines)
            self.assertEqual(report.verify_sha256sums(root), [])


if __name__ == "__main__":
    unittest.main()
