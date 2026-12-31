"""Correctness tests for the EXP-004 WAL/storage/amplification harness.

Written before the harness implementation (TDD). Covers deterministic fixtures and
digests, WAL/LSN parsing and aggregation statistics, block protocol/visibility
invariants (INV-D2/D3), checksum corruption detection, summary consistency and report
generation. PostgreSQL-backed tests are gated on EXP004_PG_CONTAINER/EXP004_PG_PORT and
skip cleanly when unset.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import struct
import sys
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ROOT.parents[1]
sys.path.insert(0, str(ROOT))

import pyarrow as pa  # noqa: E402

from exp004 import blocks as blockmod  # noqa: E402
from exp004 import model, wal  # noqa: E402
from exp002 import fixture, rowlog  # noqa: E402
from exp002.errors import ChecksumMismatch, CodecError  # noqa: E402


class WalUtilTest(unittest.TestCase):
    def test_parse_lsn_and_wal_delta(self):
        self.assertEqual(wal.lsn_to_int("0/1000"), 0x1000)
        self.assertEqual(wal.lsn_to_int("0/1A2B3C4"), 0x1A2B3C4)
        self.assertEqual(wal.lsn_to_int("1/0"), 1 << 32)
        for bad in ("", "0", "0/ZZ", "0/1000/1", "x/10"):
            with self.assertRaises(ValueError):
                wal.lsn_to_int(bad)

        before = wal.WalSnapshot(
            lsn="0/1000",
            wal_bytes=1000,
            wal_records=10,
            wal_fpi=2,
            checkpoint_timed=1,
            checkpoint_requested=0,
            db_size_bytes=10_000,
        )
        after = wal.WalSnapshot(
            lsn="0/2000",
            wal_bytes=4000,
            wal_records=40,
            wal_fpi=5,
            checkpoint_timed=2,
            checkpoint_requested=1,
            db_size_bytes=12_500,
        )
        delta = wal.wal_delta(before, after)
        self.assertEqual(delta["lsn_bytes"], 0x1000)
        self.assertEqual(delta["wal_bytes"], 3000)
        self.assertEqual(delta["wal_records"], 30)
        self.assertEqual(delta["wal_fpi"], 3)
        self.assertEqual(delta["checkpoint_timed"], 1)
        self.assertEqual(delta["checkpoint_requested"], 1)
        self.assertEqual(delta["db_size_bytes"], 2500)
        with self.assertRaises(ValueError):
            wal.wal_delta(after, before)

    def test_per_unit_and_stats_consistency(self):
        self.assertAlmostEqual(wal.per_unit(1000, 250), 4.0)
        with self.assertRaises(ValueError):
            wal.per_unit(1000, 0)
        with self.assertRaises(ValueError):
            wal.per_unit(-1, 10)

        values = [1.0, 2.0, 3.0, 4.0, 5.0]
        stats = wal.summarize(values)
        self.assertEqual(stats["n"], 5)
        self.assertEqual(stats["median"], 3.0)
        self.assertEqual(stats["min"], 1.0)
        self.assertEqual(stats["max"], 5.0)
        self.assertEqual(stats["p50"], 3.0)
        self.assertEqual(stats["p95"], 5.0)
        self.assertEqual(wal.nearest_rank([1, 2, 3, 4, 5], 0), 1)
        self.assertEqual(wal.nearest_rank([1, 2, 3, 4, 5], 100), 5)
        self.assertEqual(wal.nearest_rank([1, 2, 3, 4, 5], 99), 5)
        self.assertEqual(wal.nearest_rank(list(range(1, 11)), 95), 10)
        self.assertEqual(wal.nearest_rank(list(range(1, 11)), 50), 5)
        with self.assertRaises(ValueError):
            wal.nearest_rank([], 50)
        with self.assertRaises(ValueError):
            wal.nearest_rank([1, 2], 101)
        with self.assertRaises(ValueError):
            wal.summarize([])

    def test_parse_pipe_rows(self):
        rows = wal.parse_pipe_rows("a|1||3\n\nb|2|4|5\n")
        self.assertEqual(rows, [["a", "1", "", "3"], ["b", "2", "4", "5"]])
        self.assertEqual(wal.parse_pipe_rows(""), [])


class ProtocolModelTest(unittest.TestCase):
    def test_amplification_formulas(self):
        amp = model.amplification(
            logical_uncompressed_input_bytes=1000,
            bytes_read=400,
            bytes_written=300,
            wal_bytes=200,
        )
        self.assertAlmostEqual(amp["read_amplification"], 0.4)
        self.assertAlmostEqual(amp["write_amplification"], 0.5)
        self.assertEqual(amp["bytes_total_written_with_wal"], 500)
        for kwargs in (
            {"logical_uncompressed_input_bytes": 0, "bytes_read": 1, "bytes_written": 1, "wal_bytes": 1},
            {"logical_uncompressed_input_bytes": 10, "bytes_read": -1, "bytes_written": 1, "wal_bytes": 1},
            {"logical_uncompressed_input_bytes": 10, "bytes_read": 1, "bytes_written": 1, "wal_bytes": -1},
        ):
            with self.assertRaises(ValueError):
                model.amplification(**kwargs)

    def test_visibility_manifest_ready_cutoff_and_no_dup(self):
        blocks = {
            "b1": {"state": "ready", "event_ids": ["e1", "e2"]},
            "b2": {"state": "building", "event_ids": ["e9"]},
        }
        manifest = {"visible_blocks": ["b1"], "cutoff": 10}
        log_rows = [
            {"event_id": "e3", "occurred_at": 5},
            {"event_id": "e4", "occurred_at": 10},
        ]
        ids = model.visible_event_ids(blocks, manifest, log_rows)
        self.assertEqual(ids, ["e1", "e2", "e4"])
        self.assertEqual(model.visible_event_ids(blocks, None, log_rows), ["e3", "e4"])

        # A manifest must never expose a building or missing block.
        with self.assertRaises(model.ProtocolError):
            model.visible_event_ids(blocks, {"visible_blocks": ["b2"], "cutoff": 10}, [])
        with self.assertRaises(model.ProtocolError):
            model.visible_event_ids(blocks, {"visible_blocks": ["missing"], "cutoff": 10}, [])
        with self.assertRaises(model.ProtocolError):
            model.visible_event_ids(
                {"b2": {"state": "retiring", "event_ids": []}},
                {"visible_blocks": ["b2"], "cutoff": 10},
                [],
            )
        # Manifest cutoff excludes log rows strictly below cutoff only.
        self.assertEqual(
            model.visible_event_ids({}, {"visible_blocks": [], "cutoff": 10}, log_rows),
            ["e4"],
        )

    def test_reconcile_ids_detects_loss_duplicates_and_extra(self):
        ok = model.reconcile_ids(["e1", "e2"], ["e2", "e1"])
        self.assertTrue(ok["ok"])
        self.assertEqual(ok["missing"], [])
        self.assertEqual(ok["unexpected"], [])
        self.assertEqual(ok["duplicates"], [])
        bad = model.reconcile_ids(["e1", "e2", "e3"], ["e1", "e1", "e4"])
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["missing"], ["e2", "e3"])
        self.assertEqual(bad["unexpected"], ["e4"])
        self.assertEqual(bad["duplicates"], ["e1"])

    def test_delete_guard_requires_ready_manifest(self):
        model.assert_cleanup_allowed(["ready"], manifest_committed=True)
        with self.assertRaises(model.ProtocolError):
            model.assert_cleanup_allowed(["building"], manifest_committed=True)
        with self.assertRaises(model.ProtocolError):
            model.assert_cleanup_allowed(["retiring"], manifest_committed=True)
        with self.assertRaises(model.ProtocolError):
            model.assert_cleanup_allowed(["ready"], manifest_committed=False)
        with self.assertRaises(model.ProtocolError):
            model.assert_cleanup_allowed([], manifest_committed=True)

    def test_peak_ratios(self):
        ratios = model.peak_ratios(peak_db_bytes=220, pre_db_bytes=110, steady_db_bytes=100)
        self.assertAlmostEqual(ratios["peak_vs_pre"], 2.0)
        self.assertAlmostEqual(ratios["peak_vs_steady"], 2.2)
        with self.assertRaises(ValueError):
            model.peak_ratios(peak_db_bytes=100, pre_db_bytes=0, steady_db_bytes=100)
        with self.assertRaises(ValueError):
            model.peak_ratios(peak_db_bytes=100, pre_db_bytes=100, steady_db_bytes=0)


class BlockCodecTest(unittest.TestCase):
    def test_fixture_digest_batch_independence_and_canonical_order(self):
        a = fixture.table("reference", 300, batch_size=64)
        b = fixture.table("reference", 300, batch_size=300)
        self.assertEqual(fixture.logical_digest(a), fixture.logical_digest(b))
        self.assertNotEqual(fixture.logical_digest(a), fixture.logical_digest(fixture.table("sparse", 300)))

        canon = blockmod.canonical_sorted(a)
        reversed_table = a.take(list(reversed(range(a.num_rows))))
        self.assertEqual(blockmod.canonical_digest(a), blockmod.canonical_digest(reversed_table))
        self.assertEqual(blockmod.canonical_digest(a), blockmod.logical_digest(canon))
        self.assertEqual(blockmod.logical_digest(a), blockmod.logical_digest(canon))
        big = fixture.table("reference", 131072)
        sorted_big = blockmod.union_sorted([big.slice(0, 65536), big.slice(65536, 65536)])
        self.assertEqual(blockmod.logical_digest(big), blockmod.logical_digest(sorted_big))
        self.assertNotEqual(blockmod.canonical_digest(a), blockmod.canonical_digest(a.slice(0, 299)))

        digest_a = blockmod.row_log_digest(a)
        digest_b = blockmod.row_log_digest(b)
        self.assertEqual(digest_a, digest_b)
        self.assertEqual(len(digest_a), 64)
        manual = hashlib.sha256()
        for row in rowlog.table_to_rows(a):
            manual.update(rowlog.serialize_row(row))
            manual.update(b"\n")
        self.assertEqual(digest_a, manual.hexdigest())
        mutated = a.set_column(
            a.schema.get_field_index("properties"),
            "properties",
            pa.array([p + " " for p in a.column("properties").to_pylist()], pa.utf8()),
        )
        self.assertNotEqual(digest_a, blockmod.row_log_digest(mutated))

    def test_logical_digest_ignores_null_slot_garbage(self):
        def fixed_width(dtype, values, width, garbage):
            arr = pa.array(values, type=dtype)
            data = bytearray(arr.buffers()[1].to_pybytes())
            for i, value in enumerate(values):
                if value is None:
                    data[i * width : (i + 1) * width] = garbage[:width]
            return pa.Array.from_buffers(
                dtype, len(values), [arr.buffers()[0], pa.py_buffer(bytes(data))]
            )

        def boolean(values, garbage_bits):
            arr = pa.array(values, type=pa.bool_())
            raw = bytearray(arr.buffers()[1].to_pybytes())
            for i, value in enumerate(values):
                if value is None:
                    bit = (garbage_bits >> i) & 1
                    if bit:
                        raw[i // 8] |= 1 << (i % 8)
                    else:
                        raw[i // 8] &= ~(1 << (i % 8))
            return pa.Array.from_buffers(
                pa.bool_(), len(values), [arr.buffers()[0], pa.py_buffer(bytes(raw))]
            )

        def string_with_null_garbage(garbage):
            validity = pa.py_buffer(bytes([0b101]))
            offsets = struct.pack("<4i", 0, 1, 1 + len(garbage), 2 + len(garbage))
            data = b"a" + garbage + b"c"
            return pa.Array.from_buffers(
                pa.utf8(),
                3,
                [validity, pa.py_buffer(offsets), pa.py_buffer(data)],
            )

        cases = [
            ("int64", fixed_width(pa.int64(), [1, None, 3], 8, b"\x00" * 8),
             fixed_width(pa.int64(), [1, None, 3], 8, b"\x11" * 8)),
            ("float64", fixed_width(pa.float64(), [1.5, None, 2.5], 8, b"\x00" * 8),
             fixed_width(pa.float64(), [1.5, None, 2.5], 8, b"\x7f" * 8)),
            ("bool", boolean([True, None, False], 0), boolean([True, None, False], 0b10)),
            ("timestamp", fixed_width(pa.timestamp("us"), [0, None, 1000], 8, b"\x00" * 8),
             fixed_width(pa.timestamp("us"), [0, None, 1000], 8, b"\xfe" * 8)),
            ("fixed_size_binary", fixed_width(pa.binary(4), [b"AAAA", None, b"CCCC"], 4, b"\x00" * 4),
             fixed_width(pa.binary(4), [b"AAAA", None, b"CCCC"], 4, b"\xff" * 4)),
            ("string", string_with_null_garbage(b"XX"), string_with_null_garbage(b"YY")),
        ]
        for name, left, right in cases:
            self.assertEqual(
                blockmod.logical_digest(pa.table({"x": left})),
                blockmod.logical_digest(pa.table({"x": right})),
                name,
            )
        # Null-filled arrays match their clean counterpart; null positions and values still matter.
        clean = pa.array([1, None, 3], type=pa.int64())
        filled = fixed_width(pa.int64(), [1, None, 3], 8, b"\x00" * 8)
        self.assertEqual(
            blockmod.logical_digest(pa.table({"x": clean})),
            blockmod.logical_digest(pa.table({"x": filled})),
        )
        self.assertNotEqual(
            blockmod.logical_digest(pa.table({"x": clean})),
            blockmod.logical_digest(pa.table({"x": pa.array([1, 0, 3], type=pa.int64())})),
        )
        self.assertNotEqual(
            blockmod.logical_digest(pa.table({"x": clean})),
            blockmod.logical_digest(pa.table({"x": pa.array([None, 1, 3], type=pa.int64())})),
        )
        self.assertNotEqual(
            blockmod.logical_digest(pa.table({"x": clean})),
            blockmod.logical_digest(pa.table({"x": pa.array([1, None, 4], type=pa.int64())})),
        )
        self.assertEqual(
            blockmod.logical_digest(pa.table({"x": string_with_null_garbage(b"XX")})),
            blockmod.logical_digest(pa.table({"x": pa.array(["a", None, "c"], type=pa.utf8())})),
        )
        self.assertNotEqual(
            blockmod.logical_digest(pa.table({"x": string_with_null_garbage(b"XX")})),
            blockmod.logical_digest(pa.table({"x": pa.array(["a", None, "d"], type=pa.utf8())})),
        )

    def test_logical_digest_roundtrip_with_garbage_null_slots(self):
        table = fixture.table("reference", 1000, batch_size=300)
        qty = table.column("promoted_quantity").combine_chunks()
        data = bytearray(qty.buffers()[1].to_pybytes())
        nulls = qty.is_null().to_pylist()
        for i, is_null in enumerate(nulls):
            if is_null:
                data[i * 8 : (i + 1) * 8] = b"\xab" * 8
        dirty = pa.Array.from_buffers(
            qty.type, len(qty), [qty.buffers()[0], pa.py_buffer(bytes(data))]
        )
        qty_index = table.schema.get_field_index("promoted_quantity")
        table = table.set_column(
            qty_index, table.schema.field(qty_index), pa.chunked_array([dirty])
        )
        encoded = blockmod.encode_block(table, config=blockmod.PARQUET_CONFIG)
        decoded = blockmod.decode_block(encoded["data"], encoded["sha256"])
        self.assertEqual(blockmod.logical_digest(decoded), blockmod.logical_digest(table))
        self.assertEqual(encoded["logical_digest"], blockmod.logical_digest(table))

    def test_encode_block_roundtrip_checksum_and_corruption(self):
        table = fixture.table("reference", 700, batch_size=300)
        encoded = blockmod.encode_block(table, config=blockmod.PARQUET_CONFIG)
        self.assertEqual(encoded["row_count"], 700)
        self.assertEqual(encoded["compressed_bytes"], len(encoded["data"]))
        self.assertEqual(encoded["uncompressed_bytes"], table.nbytes)
        self.assertEqual(encoded["sha256"], hashlib.sha256(encoded["data"]).hexdigest())
        self.assertEqual(len(encoded["sha256"]), 64)
        self.assertGreater(encoded["window_end_us"], encoded["window_start_us"])
        decoded = blockmod.decode_block(encoded["data"], encoded["sha256"])
        self.assertEqual(decoded.num_rows, 700)
        self.assertEqual(blockmod.logical_digest(decoded), blockmod.logical_digest(table))
        with self.assertRaises(ChecksumMismatch):
            blockmod.decode_block(encoded["data"], "0" * 64)
        tampered = bytearray(encoded["data"])
        tampered[len(tampered) // 2] ^= 0xFF
        with self.assertRaises(ChecksumMismatch):
            blockmod.decode_block(bytes(tampered), encoded["sha256"])
        with self.assertRaises(CodecError):
            blockmod.decode_block(encoded["data"][: len(encoded["data"]) // 2], encoded["sha256"])

        blocks = blockmod.encode_blocks(table, rows_per_block=250, config=blockmod.PARQUET_CONFIG)
        self.assertEqual([b["row_count"] for b in blocks], [250, 250, 200])
        self.assertEqual(sum(b["row_count"] for b in blocks), 700)
        # Deterministic encoding.
        again = blockmod.encode_block(table, config=blockmod.PARQUET_CONFIG)
        self.assertEqual(again["sha256"], encoded["sha256"])

    def test_late_fixture_deterministic_and_windowed(self):
        base1, late1 = blockmod.late_fixture(window_rows=500, late_rows=10, distribution="reference")
        base2, late2 = blockmod.late_fixture(window_rows=500, late_rows=10, distribution="reference")
        self.assertEqual(base1.num_rows, 500)
        self.assertEqual(late1.num_rows, 10)
        self.assertEqual(blockmod.logical_digest(base1), blockmod.logical_digest(base2))
        self.assertEqual(blockmod.logical_digest(late1), blockmod.logical_digest(late2))
        base_ids = set(base1.column("event_id").to_pylist())
        late_ids = set(late1.column("event_id").to_pylist())
        self.assertEqual(len(late_ids), 10)
        self.assertTrue(base_ids.isdisjoint(late_ids))
        base_min = min(base1.column("occurred_at").to_pylist())
        base_max = max(base1.column("occurred_at").to_pylist())
        for value in late1.column("occurred_at").to_pylist():
            self.assertGreaterEqual(value, base_min)
            self.assertLessEqual(value, base_max)
        union = blockmod.union_sorted([base1, late1])
        self.assertEqual(union.num_rows, 510)
        self.assertNotEqual(blockmod.canonical_digest(union), blockmod.canonical_digest(base1))
        # Late rows preserve canonical properties.
        for raw in late1.column("properties").to_pylist()[:5]:
            obj = json.loads(raw)
            self.assertEqual(fixture.canonical_json_bytes(obj).decode("utf-8"), raw)

    def test_promoted_columns_cost_and_schema(self):
        table = fixture.table("reference", 2000, batch_size=1000)
        full = blockmod.encode_block(table, config=blockmod.PARQUET_CONFIG)
        without = blockmod.drop_promoted_columns(table)
        self.assertEqual(without.num_rows, table.num_rows)
        self.assertEqual(
            [f.name for f in without.schema],
            [f.name for f in fixture.SCHEMA if not f.name.startswith("promoted_")],
        )
        reduced = blockmod.encode_block(without, config=blockmod.PARQUET_CONFIG, schema=without.schema)
        self.assertGreater(full["compressed_bytes"], reduced["compressed_bytes"])
        decoded = blockmod.decode_block(reduced["data"], reduced["sha256"])
        self.assertEqual(decoded.num_rows, 2000)
        self.assertEqual(blockmod.logical_digest(decoded), blockmod.logical_digest(without))


@unittest.skipUnless(
    os.environ.get("EXP004_PG_CONTAINER") and os.environ.get("EXP004_PG_PORT"),
    "EXP004_PG_CONTAINER/EXP004_PG_PORT not set; skipping PostgreSQL integration test",
)
class PgIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from exp004 import pg as pgmod

        cls.pgmod = pgmod
        cls.container = os.environ["EXP004_PG_CONTAINER"]
        cls.port = os.environ["EXP004_PG_PORT"]
        cls.pg = pgmod.Pg(cls.container, cls.port)
        if not cls.pg.available():
            raise unittest.SkipTest("disposable PostgreSQL container is not reachable")
        cls.table = fixture.table("reference", 1000, batch_size=400)

    def _fresh_db(self):
        name = f"oe_exp004_test_{uuid.uuid4().hex[:10]}"
        self.pg.create_database(name)
        self.addCleanup(self.pg.drop_database, name)
        return name

    def test_row_log_ingest_wal_snapshot_and_canonical_digest(self):
        db = self._fresh_db()
        schema = "exp004"
        self.pg.create_schema(db, schema, row_log=True, blocks=False)
        self.pg.checkpoint(db)
        before = self.pg.snapshot(db)
        ingest = self.pg.ingest_row_log(db, schema, self.table, batch_rows=250)
        after = self.pg.snapshot(db)
        self.assertEqual(ingest["commits"], 4)
        self.assertEqual(ingest["rows_ingested"], 1000)
        self.assertGreater(ingest["wall_s"], 0)
        delta = wal.wal_delta(before, after)
        self.assertGreater(delta["wal_bytes"], 0)
        self.assertGreater(delta["lsn_bytes"], 0)

        verify = self.pg.verify_row_log(db, schema)
        self.assertEqual(verify["row_count"], 1000)
        self.assertEqual(verify["digest"], blockmod.row_log_digest(self.table))
        sizes = self.pg.relation_sizes(db, schema)
        self.assertGreater(sizes["row_log"]["total_bytes"], 0)
        self.assertGreater(sizes["db_size_bytes"], before.db_size_bytes)

    def test_block_protocol_manifest_visibility_checksum_and_corruption(self):
        db = self._fresh_db()
        schema = "exp004"
        self.pg.create_schema(db, schema, row_log=False, blocks=True, block_storage="EXTERNAL")
        encoded = blockmod.encode_blocks(self.table, rows_per_block=500, config=blockmod.PARQUET_CONFIG)
        self.assertEqual(len(encoded), 2)
        ids = self.pg.insert_building_blocks(db, schema, encoded)
        self.assertEqual(len(ids), 2)
        check = self.pg.verify_block_checksums(db, schema)
        self.assertTrue(check["all_match"])
        self.assertEqual(len(check["blocks"]), 2)
        # No manifest yet -> no visible blocks.
        self.assertEqual(self.pg.fetch_visible_blocks(db, schema, with_data=False), [])

        epoch = self.pg.commit_manifest(
            db,
            schema,
            visible_block_ids=ids,
            window_start_iso=min(b["window_start_iso"] for b in encoded),
            window_end_iso=max(b["window_end_iso"] for b in encoded),
            cutoff_iso=max(b["window_end_iso"] for b in encoded),
        )
        self.assertEqual(epoch, 1)
        visible = self.pg.fetch_visible_blocks(db, schema, with_data=True)
        self.assertEqual([b["block_id"] for b in visible], ids)
        self.assertEqual(sum(b["row_count"] for b in visible), 1000)
        tables = [
            blockmod.decode_block(b["data"], b["checksum_sha256_hex"]) for b in visible
        ]
        self.assertEqual(
            sum(t.num_rows for t in tables), 1000
        )
        # Tampering a building block's data is detected by SQL sha256 + Python verification.
        bad = blockmod.encode_block(self.table.slice(0, 100), config=blockmod.PARQUET_CONFIG)
        bad_id = self.pg.insert_building_blocks(db, schema, [bad])[0]
        tampered = bytearray(bad["data"])
        tampered[10] ^= 0xFF
        self.pg.exec_sql(
            db,
            f"UPDATE {schema}.event_blocks SET data = decode('{bytes(tampered).hex()}', 'hex') "
            f"WHERE block_id = '{bad_id}'::uuid;",
        )
        check2 = self.pg.verify_block_checksums(db, schema)
        self.assertFalse(check2["all_match"])
        self.assertIn(bad_id, check2["mismatched"])
        # Building blocks stay invisible even if bytes/checksum disagree.
        visible_after = self.pg.fetch_visible_blocks(db, schema, with_data=False)
        self.assertEqual([b["block_id"] for b in visible_after], ids)

    def test_fault_injection_crash_boundaries_and_delete_guard(self):
        db = self._fresh_db()
        schema = "exp004"
        self.pg.create_schema(db, schema, row_log=True, blocks=True, block_storage="EXTERNAL")
        self.pg.ingest_row_log(db, schema, self.table, batch_rows=250)
        expected_digest = blockmod.row_log_digest(self.table)
        encoded = blockmod.encode_blocks(self.table, rows_per_block=500, config=blockmod.PARQUET_CONFIG)
        expected_ids = sorted(
            str(uuid.UUID(bytes=v)) for v in self.table.column("event_id").to_pylist()
        )
        cutoff = max(b["window_end_iso"] for b in encoded)
        window_start = min(b["window_start_iso"] for b in encoded)

        # Crash point A: block bytes committed as 'building', manifest not committed.
        ids = self.pg.insert_building_blocks(db, schema, encoded)
        self.assertEqual(self.pg.fetch_visible_blocks(db, schema, with_data=False), [])
        log_rows = self.pg.fetch_log_events(db, schema)
        block_events = {
            bid: {
                "state": "building",
                "event_ids": [str(uuid.UUID(bytes=v)) for v in self.table.column("event_id").to_pylist()],
            }
            for bid in ids
        }
        vis_a = model.visible_event_ids(block_events, None, log_rows)
        self.assertTrue(model.reconcile_ids(expected_ids, vis_a)["ok"])
        # Delete guard refuses cleanup before manifest commit; rows remain.
        with self.assertRaises(model.ProtocolError):
            self.pg.delete_row_log_after_manifest(db, schema, batch_rows=200)
        self.assertEqual(self.pg.verify_row_log(db, schema)["row_count"], 1000)

        # Commit manifest: visibility transition makes blocks live and excludes log rows.
        epoch = self.pg.commit_manifest(
            db,
            schema,
            visible_block_ids=ids,
            window_start_iso=window_start,
            window_end_iso=cutoff,
            cutoff_iso=cutoff,
        )
        self.assertEqual(epoch, 1)
        visible = self.pg.fetch_visible_blocks(db, schema, with_data=True)
        self.assertEqual([b["block_id"] for b in visible], ids)
        fetched_tables = [
            blockmod.decode_block(b["data"], b["checksum_sha256_hex"]) for b in visible
        ]
        self.assertEqual(
            blockmod.logical_digest(pa.concat_tables(fetched_tables)),
            blockmod.logical_digest(self.table),
        )
        block_state = {}
        for block, decoded in zip(visible, fetched_tables):
            block_state[block["block_id"]] = {
                "state": "ready",
                "event_ids": [
                    str(uuid.UUID(bytes=v)) for v in decoded.column("event_id").to_pylist()
                ],
            }
        manifest = {"visible_blocks": ids, "cutoff": wal_iso_to_us(cutoff)}
        vis_b = model.visible_event_ids(block_state, manifest, log_rows)
        self.assertEqual(len(vis_b), 1000)
        self.assertEqual(len(set(vis_b)), 1000)
        self.assertTrue(model.reconcile_ids(expected_ids, vis_b)["ok"])

        # Crash point C: partial cleanup still yields the same visible set (no dup/loss).
        self.pg.exec_sql(
            db,
            f"DELETE FROM {schema}.row_log WHERE ctid IN "
            f"(SELECT ctid FROM {schema}.row_log ORDER BY occurred_at, event_id LIMIT 400);",
        )
        self.assertEqual(self.pg.verify_row_log(db, schema)["row_count"], 600)
        vis_c = model.visible_event_ids(block_state, manifest, self.pg.fetch_log_events(db, schema))
        self.assertTrue(model.reconcile_ids(expected_ids, vis_c)["ok"])

        # Complete cleanup in bounded batches; block digest and manifest remain intact.
        cleanup = self.pg.delete_row_log_after_manifest(db, schema, batch_rows=250)
        self.assertEqual(cleanup["deleted_rows"], 600)
        self.assertEqual(self.pg.verify_row_log(db, schema)["row_count"], 0)
        vis_d = model.visible_event_ids(block_state, manifest, [])
        self.assertTrue(model.reconcile_ids(expected_ids, vis_d)["ok"])
        self.assertEqual(
            self.pg.verify_row_log(db, schema)["digest"], hashlib.sha256().hexdigest()
        )


class SummaryAndReportTest(unittest.TestCase):
    def _stats(self, value):
        return {
            "n": 5,
            "median": value,
            "min": value * 0.9,
            "max": value * 1.1,
            "p50": value,
            "p95": value * 1.1,
        }

    def _summary(self):
        stats = {
            name: self._stats(value)
            for name, value in {
                "wal_bytes_per_event": 900.0,
                "wal_bytes_per_commit": 225000.0,
                "wal_lsn_bytes_per_event": 910.0,
                "db_size_delta_per_event": 1000.0,
                "compressed_bytes_per_event": 91.0,
                "write_amplification": 0.25,
                "read_amplification": 0.5,
                "peak_vs_pre": 1.1,
                "peak_vs_steady": 11.0,
                "seal_visibility_latency_s": 2.0,
                "seal_total_wall_s": 3.0,
            }.items()
        }
        return {
            "experiment": "EXP-004",
            "run_id": "test",
            "artifact_path": "benchmarks/results/EXP-004/test",
            "created_at": "2026-12-31T00:00:00Z",
            "labels": {
                "measured": "Measured (this goal)",
                "calculated": "Calculated",
                "modelled": "Modelled",
            },
            "fixture": {
                "seed": fixture.SEED,
                "clock_anchor_utc": "2026-12-31T00:00:00+00:00",
                "distributions": fixture.DISTRIBUTIONS,
            },
            "variants": {
                "row_log_1m_reference": {
                    "variant": "row_log",
                    "distribution": "reference",
                    "row_count": 1000000,
                    "runs": 5,
                    "stats": stats,
                },
                "block_direct_external_1m_reference": {
                    "variant": "block_direct",
                    "distribution": "reference",
                    "row_count": 1000000,
                    "runs": 5,
                    "stats": stats,
                },
                "hybrid_seal_1m_reference": {
                    "variant": "hybrid_seal",
                    "distribution": "reference",
                    "row_count": 1000000,
                    "runs": 5,
                    "stats": stats,
                },
                "level_merge": {
                    "variant": "level_merge",
                    "distribution": "reference",
                    "row_count": 131072,
                    "runs": 5,
                    "stats": stats,
                },
                "late_reseal": {
                    "variant": "late_reseal",
                    "distribution": "reference",
                    "row_count": 45000,
                    "runs": 5,
                    "stats": stats,
                },
            },
            "compaction": {
                "hybrid_seal": {"stats": stats},
                "level_merge": {"stats": stats},
                "late_reseal": {"stats": stats},
            },
            "promoted_columns": {
                "with_promoted_bytes_per_event": 91.0,
                "without_promoted_bytes_per_event": 85.0,
                "overhead_bytes_per_event": 6.0,
                "overhead_pct": 7.0,
            },
            "historical_comparison": [
                {
                    "metric": "row_log_db_bytes_per_event",
                    "historical": 1124.0,
                    "measured": 1000.0,
                    "delta_pct": -11.03,
                    "source": "historical baseline [H]",
                }
            ],
            "modelled": {
                "late_reseal_daily": {
                    "label": "Modelled",
                    "formula": "hourly measured reseal cost x (daily rows / hourly rows)",
                    "estimated_write_amplification": 0.25,
                    "estimated_wal_bytes_per_event": 100.0,
                }
            },
            "checks": {
                "total": 3,
                "passed_count": 3,
                "failed_count": 0,
                "required_failed": 0,
                "items_file": "raw/checks.jsonl",
            },
            "cleanup": {"temp_peak_bytes": 0, "temp_files_cleaned": True},
            "limitations": ["Synthetic deterministic fixture; single host."],
        }

    def test_validate_summary_accepts_consistent_and_rejects_broken(self):
        import run

        summary = self._summary()
        run.validate_summary(summary)
        broken = json.loads(json.dumps(summary))
        broken["variants"]["row_log_1m_reference"]["stats"]["wal_bytes_per_event"]["median"] = 99999.0
        with self.assertRaises(ValueError):
            run.validate_summary(broken)
        broken_checks = json.loads(json.dumps(summary))
        broken_checks["checks"]["passed_count"] = 4
        with self.assertRaises(ValueError):
            run.validate_summary(broken_checks)
        missing = json.loads(json.dumps(summary))
        del missing["checks"]
        with self.assertRaises(ValueError):
            run.validate_summary(missing)

    def test_report_rendering_labels_and_reproduce_commands(self):
        import run

        summary = self._summary()
        config = {
            "cli_args": {
                "runs": 5,
                "n": 1000000,
                "cross_n": 100000,
                "late_window": 45000,
                "late_count": 45,
                "pg_container": "oe-pg18-test",
                "pg_port": "55555",
            },
            "fixture": {"clock_anchor_utc": "2026-12-31T00:00:00+00:00"},
        }
        readme, summary_md = run.render_markdown_report(Path("."), summary, config)
        self.assertIn("# EXP-004", readme)
        self.assertIn("Measured (this goal)", readme)
        self.assertIn("Row log", readme)
        self.assertIn("Block direct", readme)
        self.assertIn("Hybrid seal", readme)
        self.assertIn("900.0", readme)
        self.assertIn("Modelled", readme)
        self.assertIn("late_reseal_daily", readme)
        self.assertIn("Historical comparison", readme)
        self.assertIn("1,124", readme)
        self.assertIn("Limitations", readme)
        self.assertIn('cd "$(git rev-parse --show-toplevel)"', readme)
        self.assertIn("python3 experiments/EXP-004/run.py", readme)
        self.assertIn("OPENENGAGE_PG18_CONTAINER=oe-pg18-test", readme)
        self.assertIn("OPENENGAGE_PG18_PORT=55555", readme)
        self.assertNotIn("/Users/", readme)
        self.assertIn("Measured (this goal)", summary_md)
        cmds = "\n".join(run.reproduce_commands(config, "benchmarks/results/EXP-004/test"))
        self.assertIn("disposable.sh down", cmds)
        self.assertIn("--out-dir benchmarks/results/EXP-004/test", cmds)


def wal_iso_to_us(text: str) -> int:
    from datetime import datetime, timezone

    dt = datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = dt - epoch
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


if __name__ == "__main__":
    unittest.main()
