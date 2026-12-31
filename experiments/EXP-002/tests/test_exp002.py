"""Correctness tests for the EXP-002 block-format/compression harness.

Written before the harness implementation (TDD). These tests cover deterministic fixtures,
Parquet+Zstd and Arrow IPC round-trips, checksums, row-group statistics/pruning, block
splitting, malformed input handling, determinism and the row-log JSON representation.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa  # noqa: E402
import pyarrow.compute as pc  # noqa: E402

from exp002 import codecs as blockcodecs  # noqa: E402
from exp002 import fixture, rowlog  # noqa: E402
from exp002.errors import ChecksumMismatch, CodecError  # noqa: E402


def batches_of(table, size=2000):
    for offset in range(0, table.num_rows, size):
        yield table.slice(offset, min(size, table.num_rows - offset)).to_batches()[0]


class FixtureTest(unittest.TestCase):
    def test_distributions_cover_required_payload_sizes(self):
        expected = {"sparse": 256, "reference": 512, "typical": 1024, "verbose": 4096}
        self.assertEqual(fixture.DISTRIBUTIONS, expected)
        for name, target in expected.items():
            table = fixture.table(name, 400, batch_size=137)
            self.assertEqual(table.num_rows, 400)
            props = table.column("properties").to_pylist()
            sizes = [len(p.encode("utf-8")) for p in props]
            median = sorted(sizes)[len(sizes) // 2]
            self.assertLessEqual(abs(median - target), 16, f"{name}: median {median} vs {target}")
            self.assertTrue(
                all(abs(s - target) <= 32 for s in sizes),
                f"{name}: size range {min(sizes)}..{max(sizes)} vs {target}",
            )

    def test_fixture_is_deterministic_across_batch_sizes(self):
        a = fixture.table("reference", 300, batch_size=64)
        b = fixture.table("reference", 300, batch_size=300)
        self.assertEqual(fixture.logical_digest(a), fixture.logical_digest(b))
        self.assertTrue(fixture.tables_logically_equal(a, b))
        # Streaming iterator yields the same logical fixture in batches.
        streamed = pa.Table.from_batches(list(fixture.iter_batches("reference", 300, 70)))
        self.assertEqual(fixture.logical_digest(streamed), fixture.logical_digest(a))
        # Different distribution differs.
        self.assertNotEqual(
            fixture.logical_digest(a), fixture.logical_digest(fixture.table("sparse", 300))
        )

    def test_canonical_event_shape_and_schema(self):
        table = fixture.table("typical", 300)
        schema = table.schema
        self.assertEqual(schema.field("event_id").type, pa.binary(16))
        self.assertEqual(schema.field("occurred_at").type, pa.timestamp("us", tz="UTC"))
        self.assertEqual(schema.field("received_at").type, pa.timestamp("us", tz="UTC"))
        self.assertEqual(
            schema.field("event_type").type, pa.dictionary(pa.uint16(), pa.utf8())
        )
        self.assertEqual(schema.field("source").type, pa.dictionary(pa.uint8(), pa.utf8()))
        self.assertEqual(schema.field("schema_version").type, pa.uint16())
        self.assertEqual(schema.field("format_version").type, pa.uint16())
        self.assertEqual(schema.field("customer_id").type, pa.binary(16))
        self.assertEqual(schema.field("ingest_seq").type, pa.uint64())
        self.assertEqual(schema.field("properties").type, pa.utf8())
        promoted = [f.name for f in schema if f.name.startswith("promoted_")]
        self.assertGreaterEqual(len(promoted), 3)
        for field in schema:
            self.assertEqual(field.metadata, None)

        occurred = table.column("occurred_at").to_pylist()
        self.assertEqual(occurred, sorted(occurred))
        ids = table.column("event_id").to_pylist()
        self.assertEqual(len(set(ids)), len(ids))
        self.assertTrue(all(isinstance(i, bytes) and len(i) == 16 for i in ids))
        self.assertTrue(all(s in set(fixture.SOURCES) for s in table.column("source").to_pylist()))
        self.assertTrue(set(table.column("event_type").to_pylist()) <= set(fixture.EVENT_TYPES))

        props = table.column("properties").to_pylist()
        for raw in props[:50]:
            obj = json.loads(raw)
            self.assertIsInstance(obj, dict)
            self.assertEqual(fixture.canonical_json_bytes(obj).decode("utf-8"), raw)

        # Promoted values must be deterministically derived from canonical properties and
        # missing/wrong-typed values must be null, never coerced.
        extracted = fixture.extract_promoted(props)
        for name, values in extracted.items():
            self.assertEqual(table.column(name).to_pylist(), values)

        # JSON numbers/strings/unicode/null/bool are represented without lossy coercion.
        all_props = [json.loads(p) for p in table.column("properties").to_pylist()]
        self.assertTrue(any(isinstance(p.get("revenue_usd"), float) for p in all_props))
        self.assertTrue(any(isinstance(p.get("revenue_usd"), int) for p in all_props))
        self.assertTrue(any(isinstance(p.get("revenue_usd"), str) for p in all_props))
        self.assertTrue(any(p.get("_note") and "é" in p["_note"] for p in all_props))
        self.assertTrue(any(p.get("_quote") == 'say "hi"' for p in all_props))

    def test_fixed_clock_anchor_is_documented_utc_date(self):
        from datetime import datetime, timezone

        anchor = datetime.fromtimestamp(fixture.CLOCK_ANCHOR_US / 1_000_000, tz=timezone.utc)
        self.assertEqual(anchor, datetime(2026, 12, 31, tzinfo=timezone.utc))

    def test_canonical_json_profile(self):
        self.assertEqual(fixture.canonical_json_bytes({"b": 1, "a": "é"}), b'{"a":"\xc3\xa9","b":1}')
        self.assertEqual(fixture.canonical_json_bytes({"x": -0.0}), b'{"x":0}')
        self.assertEqual(fixture.canonical_json_bytes({"n": None, "t": True}), b'{"n":null,"t":true}')
        with self.assertRaises(ValueError):
            fixture.canonical_json_bytes({"bad": float("nan")})
        with self.assertRaises(ValueError):
            fixture.canonical_json_bytes({"bad": float("inf")})

    def test_logical_helpers_detect_difference(self):
        t = fixture.table("reference", 100)
        self.assertTrue(fixture.tables_logically_equal(t, t))
        mutated = t.set_column(
            t.schema.get_field_index("properties"),
            "properties",
            pa.array([p + " " for p in t.column("properties").to_pylist()], pa.utf8()),
        )
        self.assertFalse(fixture.tables_logically_equal(t, mutated))
        self.assertNotEqual(fixture.logical_digest(t), fixture.logical_digest(mutated))
        batch = next(fixture.iter_batches("reference", 100, 40))
        self.assertTrue(fixture.record_batches_logically_equal(batch, batch))
        mutated_batch = pa.RecordBatch.from_arrays(
            [
                batch.column(i) if i != batch.schema.get_field_index("properties")
                else pa.array(
                    [p + " " for p in batch.column("properties").to_pylist()], pa.utf8()
                )
                for i in range(batch.num_columns)
            ],
            schema=batch.schema,
        )
        self.assertFalse(fixture.record_batches_logically_equal(batch, mutated_batch))
        self.assertFalse(fixture.record_batches_logically_equal(batch, batch.slice(0, 39)))


class ParquetCodecTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.table = fixture.table("reference", 5000, batch_size=1000)

    def test_zstd_roundtrip_logical_equality_and_schema(self):
        cfg = blockcodecs.ParquetConfig(zstd_level=3, row_group_size=1000)
        data = blockcodecs.parquet_encode_bytes(self.table, cfg)
        self.assertTrue(data.startswith(b"PAR1"))
        self.assertTrue(data.endswith(b"PAR1"))
        self.assertEqual(blockcodecs.sha256_bytes(data), hashlib.sha256(data).hexdigest())
        decoded = blockcodecs.parquet_decode_bytes(data, expected_sha256=hashlib.sha256(data).hexdigest())
        self.assertEqual(decoded.num_rows, self.table.num_rows)
        self.assertEqual(
            [(f.name, f.type) for f in decoded.schema],
            [(f.name, f.type) for f in self.table.schema],
        )
        self.assertTrue(fixture.tables_logically_equal(self.table, decoded))
        self.assertEqual(fixture.logical_digest(decoded), fixture.logical_digest(self.table))

    def test_row_groups_rechunk_batches_smaller_than_row_group_size(self):
        table = fixture.table("reference", 5000, batch_size=700)
        cfg = blockcodecs.ParquetConfig(zstd_level=3, row_group_size=2100)
        expected_rows = [2100, 2100, 800]

        data = blockcodecs.parquet_encode_bytes(
            batches_of(table, 700), cfg, schema=table.schema
        )
        meta = blockcodecs.parquet_metadata(data)
        self.assertEqual(
            [meta.row_group(i).num_rows for i in range(meta.num_row_groups)],
            expected_rows,
        )
        self.assertTrue(
            fixture.tables_logically_equal(table, blockcodecs.parquet_decode_bytes(data))
        )

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "rechunked.parquet"
            blockcodecs.parquet_encode_file(
                batches_of(table, 700), cfg, path, schema=table.schema
            )
            meta = blockcodecs.parquet_metadata(path)
            self.assertEqual(
                [meta.row_group(i).num_rows for i in range(meta.num_row_groups)],
                expected_rows,
            )

    def test_parquet_determinism(self):
        cfg = blockcodecs.ParquetConfig(zstd_level=3, row_group_size=1000)
        a = blockcodecs.parquet_encode_bytes(self.table, cfg)
        b = blockcodecs.parquet_encode_bytes(self.table, cfg)
        self.assertEqual(hashlib.sha256(a).hexdigest(), hashlib.sha256(b).hexdigest())

    def test_checksum_and_malformed_input_fail_loudly(self):
        cfg = blockcodecs.ParquetConfig(zstd_level=3, row_group_size=1000)
        data = blockcodecs.parquet_encode_bytes(self.table, cfg)
        good = hashlib.sha256(data).hexdigest()
        blockcodecs.verify_checksum(data, good)
        with self.assertRaises(ChecksumMismatch):
            blockcodecs.verify_checksum(data, "0" * 64)
        tampered = bytearray(data)
        tampered[len(tampered) // 2] ^= 0xFF
        with self.assertRaises(ChecksumMismatch):
            blockcodecs.parquet_decode_bytes(bytes(tampered), expected_sha256=good)
        with self.assertRaises(CodecError):
            blockcodecs.parquet_decode_bytes(data[: len(data) // 2])
        with self.assertRaises(CodecError):
            blockcodecs.parquet_decode_bytes(b"not a parquet block at all")
        with self.assertRaises(CodecError):
            blockcodecs.parquet_decode_bytes(b"")
        # Even without checksum verification a corrupt body must fail loudly.
        with self.assertRaises(CodecError):
            blockcodecs.parquet_decode_bytes(bytes(tampered))

    def test_row_group_stats_and_selective_pruning(self):
        cfg = blockcodecs.ParquetConfig(zstd_level=3, row_group_size=1000)
        data = blockcodecs.parquet_encode_bytes(self.table, cfg)
        meta = blockcodecs.parquet_metadata(data)
        self.assertEqual(meta.num_row_groups, 5)
        self.assertEqual(meta.num_rows, 5000)
        for rg_index in range(meta.num_row_groups):
            rg = meta.row_group(rg_index)
            self.assertEqual(rg.num_rows, 1000)
            expected = self.table.slice(rg_index * 1000, 1000)
            stats = blockcodecs.row_group_statistics(data)
            entry = stats[rg_index]
            for name in ("occurred_at", "received_at", "event_type", "customer_id"):
                col = expected.column(name)
                self.assertIn(name, entry)
                self.assertEqual(entry[name]["null_count"], col.null_count, f"{name} nulls")
                values = col.to_pylist()
                present = [v for v in values if v is not None]
                self.assertIsNotNone(present)
                self.assertEqual(entry[name]["min"], min(present), f"{name} min rg {rg_index}")
                self.assertEqual(entry[name]["max"], max(present), f"{name} max rg {rg_index}")
            plan_vals = expected.column("promoted_plan").to_pylist()
            self.assertEqual(entry["promoted_plan"]["null_count"], sum(v is None for v in plan_vals))
        # Selective time-range predicate must touch only the matching row group(s).
        target_time = self.table.column("occurred_at")[2500].as_py()
        predicate = ("occurred_at", "==", target_time)
        selected = blockcodecs.prune_row_groups(data, [predicate])
        self.assertLess(len(selected), meta.num_row_groups)
        self.assertIn(2, selected)
        filtered = blockcodecs.parquet_decode_bytes(data, filters=[predicate])
        expected_rows = self.table.filter(pc.equal(self.table.column("occurred_at"), target_time))
        self.assertTrue(fixture.tables_logically_equal(filtered, expected_rows))
        self.assertGreater(expected_rows.num_rows, 0)

    def test_file_and_block_encoding_can_defer_checksum(self):
        cfg = blockcodecs.ParquetConfig(zstd_level=1, row_group_size=500)
        with tempfile.TemporaryDirectory() as tmp:
            single = Path(tmp) / "single.parquet"
            info = blockcodecs.parquet_encode_file(
                self.table, cfg, single, compute_sha=False
            )
            self.assertEqual(info["size_bytes"], single.stat().st_size)
            self.assertIsNone(info["sha256"])
            self.assertEqual(len(blockcodecs.sha256_file(single)), 64)

            blocks = blockcodecs.parquet_encode_blocks(
                self.table,
                cfg,
                target_uncompressed_bytes=250_000,
                workdir=Path(tmp) / "blocks",
                compute_sha=False,
            )
            self.assertGreater(len(blocks), 0)
            for block in blocks:
                self.assertIsNone(block["sha256"])
                self.assertEqual(len(blockcodecs.sha256_file(block["path"])), 64)

    def test_block_splitting_keeps_files_under_target_and_roundtrips(self):
        table = fixture.table("reference", 1200, batch_size=100)
        cfg = blockcodecs.ParquetConfig(zstd_level=1, row_group_size=200)
        with tempfile.TemporaryDirectory() as tmp:
            blocks = blockcodecs.parquet_encode_blocks(
                table,
                cfg,
                target_uncompressed_bytes=250_000,
                workdir=Path(tmp),
            )
            self.assertGreaterEqual(len(blocks), 2)
            self.assertEqual(sum(b["row_count"] for b in blocks), table.num_rows)
            total = 0
            decoded_parts = []
            for block in blocks:
                path = Path(block["path"])
                self.assertTrue(path.exists())
                self.assertLessEqual(block["uncompressed_bytes"], 250_000)
                self.assertEqual(block["size_bytes"], path.stat().st_size)
                self.assertEqual(block["sha256"], blockcodecs.sha256_file(path))
                meta = blockcodecs.parquet_metadata(path)
                self.assertEqual(meta.num_row_groups, block["row_groups"])
                self.assertEqual(
                    [meta.row_group(i).num_rows for i in range(meta.num_row_groups)],
                    [200] * block["row_groups"],
                    f"row groups in {path.name} must honor row_group_size",
                )
                decoded = blockcodecs.parquet_decode_file(path, expected_sha256=block["sha256"])
                decoded_parts.append(decoded)
                total += block["size_bytes"]
            self.assertEqual(total, sum(b["size_bytes"] for b in blocks))
            combined = pa.concat_tables(decoded_parts)
            self.assertTrue(fixture.tables_logically_equal(combined, table))


class ArrowIpcCodecTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.table = fixture.table("reference", 3000, batch_size=700)

    def test_ipc_uncompressed_roundtrip_and_determinism(self):
        a = blockcodecs.ipc_encode_bytes(self.table, compression="none")
        b = blockcodecs.ipc_encode_bytes(self.table, compression="none")
        self.assertTrue(a.startswith(b"ARROW1"))
        self.assertEqual(
            blockcodecs.ipc_encode_count(self.table, compression="none"),
            len(a),
            "counting sink must produce exact IPC file byte length",
        )
        self.assertEqual(hashlib.sha256(a).hexdigest(), hashlib.sha256(b).hexdigest())
        decoded = blockcodecs.ipc_decode_bytes(a, expected_sha256=hashlib.sha256(a).hexdigest())
        self.assertEqual(decoded.num_rows, self.table.num_rows)
        self.assertEqual(
            [(f.name, f.type) for f in decoded.schema],
            [(f.name, f.type) for f in self.table.schema],
        )
        self.assertTrue(fixture.tables_logically_equal(self.table, decoded))

    def test_ipc_compressed_variant_roundtrip_and_determinism(self):
        a = blockcodecs.ipc_encode_bytes(self.table, compression="zstd", level=3)
        b = blockcodecs.ipc_encode_bytes(self.table, compression="zstd", level=3)
        self.assertEqual(hashlib.sha256(a).hexdigest(), hashlib.sha256(b).hexdigest())
        self.assertLess(len(a), len(blockcodecs.ipc_encode_bytes(self.table, compression="none")))
        decoded = blockcodecs.ipc_decode_bytes(a, expected_sha256=hashlib.sha256(a).hexdigest())
        self.assertTrue(fixture.tables_logically_equal(self.table, decoded))

    def test_ipc_file_encoding_can_defer_checksum(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.arrow"
            info = blockcodecs.ipc_encode_file(
                self.table, path, compression="zstd", level=3, compute_sha=False
            )
            self.assertEqual(info["size_bytes"], path.stat().st_size)
            self.assertIsNone(info["sha256"])
            self.assertEqual(len(blockcodecs.sha256_file(path)), 64)

    def test_ipc_corruption_and_malformed_input_fail_loudly(self):
        data = blockcodecs.ipc_encode_bytes(self.table, compression="zstd", level=3)
        good = hashlib.sha256(data).hexdigest()
        blockcodecs.verify_checksum(data, good)
        tampered = bytearray(data)
        tampered[len(tampered) // 2] ^= 0xFF
        with self.assertRaises(ChecksumMismatch):
            blockcodecs.ipc_decode_bytes(bytes(tampered), expected_sha256=good)
        with self.assertRaises(CodecError):
            blockcodecs.ipc_decode_bytes(data[: len(data) // 3])
        with self.assertRaises(CodecError):
            blockcodecs.ipc_decode_bytes(b"garbage")
        with self.assertRaises(CodecError):
            blockcodecs.ipc_decode_bytes(b"")
        # Arrow IPC has no built-in page/frame checksum, so a silent bit flip in an
        # otherwise valid file is detected by the mandatory external SHA-256 check
        # asserted above (ADR-004), not by the raw IPC decoder alone.


class RowLogTest(unittest.TestCase):
    def test_row_json_roundtrip_preserves_canonical_event(self):
        table = fixture.table("typical", 200)
        rows = rowlog.table_to_rows(table)
        self.assertEqual(len(rows), 200)
        for row in rows[:20]:
            raw = rowlog.serialize_row(row)
            self.assertEqual(rowlog.canonical_json_bytes(json.loads(raw.decode("utf-8"))), raw)
            back = rowlog.deserialize_row(raw)
            self.assertEqual(back, row)
            props = json.loads(back["properties"])
            self.assertIsInstance(props, dict)
        with self.assertRaises(ValueError):
            rowlog.deserialize_row(b"{not json")
        with self.assertRaises(ValueError):
            rowlog.deserialize_row(json.dumps({"event_id": "x"}).encode())
        bad = dict(rows[0])
        bad["source"] = "not_a_source"
        with self.assertRaises(ValueError):
            rowlog.serialize_row(bad)
        bad = dict(rows[0])
        bad["type"] = "Not Snake"
        with self.assertRaises(ValueError):
            rowlog.serialize_row(bad)
        bad = dict(rows[0])
        bad["properties"] = json.dumps({"blob": "x" * 33000})
        with self.assertRaises(ValueError):
            rowlog.serialize_row(bad)

    def test_copy_script_timings_are_per_chunk_and_hash_matches(self):
        from unittest import mock

        table = fixture.table("sparse", 4)
        rows = rowlog.table_to_rows(table)
        hasher = hashlib.sha256()
        with mock.patch.object(rowlog.time, "perf_counter_ns", side_effect=iter(range(1, 100))):
            chunks = list(rowlog._copy_script("schema", rows, chunk_rows=2, hasher=hasher))
        timing = [item[1] for item in chunks if item[1]]
        self.assertEqual(len(timing), 2)
        # Each chunk's timing tuple is a per-chunk delta: (rows, encode_ns, serialize_ns).
        self.assertEqual([(t[0], t[1], t[2]) for t in timing], [(2, 2, 1), (2, 2, 1)])
        self.assertEqual(hasher.hexdigest(), rowlog.hashlib_sha256_rows(rows))

    @unittest.skipUnless(
        os.environ.get("EXP002_PG_CONTAINER"), "EXP002_PG_CONTAINER not set (disposable PG test)"
    )
    def test_postgres_row_log_path_roundtrip_and_size(self):
        table = fixture.table("reference", 250, batch_size=100)
        rows = rowlog.table_to_rows(table)
        result = rowlog.pg_measure_rows(
            rows,
            container=os.environ["EXP002_PG_CONTAINER"],
            port=os.environ.get("EXP002_PG_PORT", "55438"),
            run_suffix="unittest",
            keep_table=False,
        )
        self.assertEqual(result["row_count"], 250)
        self.assertEqual(result["roundtrip_mismatches"], 0)
        self.assertGreater(result["total_bytes_per_event"], 0)
        self.assertGreater(result["heap_plus_toast_bytes"], 0)
        self.assertGreater(result["index_bytes"], 0)


class ReportTest(unittest.TestCase):
    def test_disposable_pg_command_uses_configured_container_and_port(self):
        import run

        config = {"cli_args": {"pg_container": "oe-pg18-test", "pg_port": "55555"}}
        for action in ("up", "down"):
            self.assertEqual(
                run.disposable_pg_command(config, action),
                "OPENENGAGE_PG18_CONTAINER=oe-pg18-test OPENENGAGE_PG18_PORT=55555 "
                f"bash bench/postgres18/disposable.sh {action}",
            )

    def test_block_configs_use_calibrated_fixed_labels(self):
        import run

        labels = {c["row_group_selection"] for c in run.BLOCK_CONFIGS}
        self.assertEqual(labels, {"fixed_65536_rows", "calibrated_fixed_rows"})
        args = run.build_parser().parse_args(["--out-dir", "benchmarks/results/EXP-002/test"])
        payload = run.config_payload(args)
        serialized = json.dumps(payload)
        self.assertNotIn("adaptive", serialized)
        self.assertIn("calibrated_fixed_configs", payload["blocks"])
        self.assertEqual(
            len(payload["blocks"]["calibrated_fixed_configs"]), 3
        )

    def test_reproduce_commands_are_repo_relative(self):
        import run

        config = {
            "cli_args": {
                "runs": 5,
                "timing_n": 100000,
                "full_n": 1000000,
                "pg_n": 50000,
                "pg_runs": 5,
                "pg_container": "oe-pg18-test",
                "pg_port": "55555",
            }
        }
        lines = run.reproduce_commands(config, "benchmarks/results/EXP-002/run")
        self.assertEqual(lines[0], 'cd "$(git rev-parse --show-toplevel)"')
        joined = "\n".join(lines)
        self.assertNotIn("/Users/", joined)
        self.assertIn("--out-dir benchmarks/results/EXP-002/run", joined)
        self.assertIn(
            "OPENENGAGE_PG18_CONTAINER=oe-pg18-test OPENENGAGE_PG18_PORT=55555 "
            "bash bench/postgres18/disposable.sh up",
            joined,
        )
        self.assertIn(
            "OPENENGAGE_PG18_CONTAINER=oe-pg18-test OPENENGAGE_PG18_PORT=55555 "
            "bash bench/postgres18/disposable.sh down",
            joined,
        )

    def test_full_encode_timing_hidden_for_counting_sink(self):
        import run

        self.assertEqual(run.render_full_encode_us({"encode_us_per_event": 1.414}), "1.41")
        self.assertEqual(
            run.render_full_encode_us(
                {"encode_us_per_event": 0.001, "encode_includes_file_write": False}
            ),
            "—",
        )
        self.assertEqual(
            run.render_full_encode_us(
                {
                    "encode_us_per_event": 0.001,
                    "verification": "size_only_counting_sink_no_disk_file",
                }
            ),
            "—",
        )
        self.assertEqual(run.render_full_encode_us({"encode_us_per_event": None}), "—")
        self.assertEqual(
            run.render_full_encode_us(
                {"encode_us_per_event": 1.2, "encode_timing_valid": False}
            ),
            "—",
        )

    def test_cleanup_summary_drops_unverified_dataset_claim(self):
        import run

        cleanup = run.build_cleanup_summary(
            [{"temp_peak_bytes": 123, "disk_free_bytes": 1000}],
            [{"temp_cleaned": True}],
            [{"temp_cleaned": False}],
            900,
            555,
        )
        self.assertNotIn("no_datasets_committed", cleanup)
        self.assertEqual(cleanup["temp_peak_bytes"], 123)
        self.assertEqual(cleanup["disk_free_before_bytes"], 1000)
        self.assertEqual(cleanup["disk_free_after_bytes"], 900)
        self.assertEqual(cleanup["process_max_rss_bytes"], 555)
        self.assertFalse(cleanup["temp_files_cleaned"])

    def test_mark_check_required_sets_flag(self):
        import run

        check = {"check": "x", "passed": True}
        self.assertIs(run.mark_check_required(check), check)
        self.assertTrue(check["required"])

    def test_errata_provenance_rendering(self):
        import run

        lines = run.render_errata_provenance(
            {
                "errata": ["excluded invalid variant rows"],
                "provenance": {
                    "run_harness_source_sha256": "runhash",
                    "committed_harness_source_sha256": "committedhash",
                    "post_run_changes": ["fixed row-group rechunking"],
                    "raw_files_immutable": True,
                    "host_metadata_note": "raw files include host metadata",
                    "raw_checks_schema_note": "raw checks omit required on old rows",
                },
            }
        )
        text = "\n".join(lines)
        for expected in (
            "## Errata and provenance",
            "**Erratum:** excluded invalid variant rows",
            "runhash",
            "committedhash",
            "fixed row-group rechunking",
            "Raw immutability",
            "Host metadata",
            "Raw checks schema",
        ):
            self.assertIn(expected, text)

    def test_report_dynamically_filters_variants_and_invalid_timing(self):
        import run

        def stat(value):
            return {"median": value, "min": value, "max": value}

        dists = list(fixture.DISTRIBUTIONS)
        by_dist = {}
        timing = {}
        full = {}
        rowlog = {}
        for dist in dists:
            by_dist[dist] = {
                "parquet_full_default_bytes_per_event": 100.0,
                "rowlog_total_bytes_per_event_median": 1000.0,
                "row_over_parquet_ratio": 10.0,
                "parquet_timing_default_encode_us_per_event_median": 1.0,
                "parquet_timing_default_decode_us_per_event_median": 0.5,
            }
            timing.setdefault("ipc_uncompressed", {})[dist] = {
                "roundtrip_all": True,
                "deterministic": True,
                "stats": {
                    "encoded_bytes_per_event": stat(2.0),
                    "compressed_ratio_vs_payload": stat(0.5),
                    "encode_us_per_event": stat(1.0),
                    "decode_us_per_event": stat(0.5),
                    "encoded_mb_per_s": stat(10.0),
                },
            }
            full.setdefault("parquet_zstd3_rg65536", {})[dist] = {
                "encoded_bytes_per_event": 100.0,
                "compressed_ratio_vs_payload": 0.2,
                "encode_us_per_event": 1.0,
                "decode_us_per_event": 0.5,
                "verification": "file_encode_size_sha_stream_roundtrip",
                "metadata_checks": {"actual_row_groups": 1, "passed": True},
                "pruning": {
                    "row_groups_selected_time_eq": 1,
                    "total_row_groups": 1,
                    "filtered_read_rows": 1,
                    "filtered_read_wall_ms": 1.0,
                    "row_groups_selected_time_ge": 1,
                    "row_groups_selected_event_type_eq": 1,
                },
            }
            full.setdefault("ipc_uncompressed", {})[dist] = {
                "encoded_bytes_per_event": 2.0,
                "compressed_ratio_vs_payload": 0.5,
                "encode_us_per_event": 0.001,
                "encode_includes_file_write": False,
                "verification": "size_only_counting_sink_no_disk_file",
                "decode_us_per_event": None,
            }
            rowlog[dist] = {
                "roundtrip_all": True,
                "stats": {
                    name: stat(1.0)
                    for name in (
                        "total_bytes_per_event",
                        "heap_plus_toast_per_event",
                        "index_bytes_per_event",
                        "properties_pg_column_size_avg",
                        "encode_cpu_us_per_event",
                        "insert_net_wall_us_per_event",
                        "scan_net_us_per_event",
                    )
                },
            }
        summary = {
            "artifact_path": "benchmarks/results/EXP-002/test",
            "fixture": {},
            "timing": timing,
            "full": full,
            "blocks": {},
            "rowlog": rowlog,
            "comparison": {
                "by_distribution": by_dist,
                "acceptance": {
                    "reference_ratio": 10.0,
                    "reference_at_least_2x": True,
                    "reference_default_encode_us_per_event_median": 1.0,
                    "default_encode_under_100us": True,
                    "verdict": "ok",
                },
            },
            "checks": {
                "total": 1,
                "passed_count": 1,
                "required_failed": 0,
            },
            "errata": ["raw invalid variant rows are excluded"],
            "provenance": {
                "run_harness_source_sha256": "runhash",
                "committed_harness_source_sha256": "committedhash",
            },
        }
        config = {
            "fixture": {"clock_anchor_utc": "2026-12-31T00:00:00+00:00"},
            "cli_args": {
                "runs": 5,
                "timing_n": 100000,
                "full_n": 1000000,
                "pg_n": 50000,
                "pg_runs": 5,
                "pg_container": "oe-pg18-test",
                "pg_port": "55555",
            },
        }
        report, _ = run.render_markdown_report(Path("."), summary, config)
        self.assertIn('cd "$(git rev-parse --show-toplevel)"', report)
        self.assertNotIn("/Users/", report)
        self.assertNotIn("parquet_zstd3_rg131072", report)
        self.assertNotIn("adaptive", report.lower())
        self.assertIn("calibrated fixed-row-group", report)
        self.assertIn("| sparse | ipc_uncompressed | 2.0 | 0.500 | — | — |", report)
        self.assertIn("raw invalid variant rows are excluded", report)
        self.assertIn("## Errata and provenance", report)


if __name__ == "__main__":
    unittest.main()
