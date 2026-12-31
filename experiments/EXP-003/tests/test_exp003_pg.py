"""PostgreSQL-backed correctness tests for EXP-003 (skipped without a PG container).

Requires the disposable PostgreSQL 18 container referenced by EXP003_PG_CONTAINER /
EXP003_PG_PORT (same settings as the harness). Exercises real binary COPY IN/OUT,
STORAGE EXTERNAL, whole-block vs column-chunk retrieval, checksum verification,
chunk reassembly, missing-chunk/corrupt-data failure paths and query parity.
"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa  # noqa: E402

from exp003 import codec, fixture, measure, queries, store, verify  # noqa: E402
from exp003.errors import ChecksumMismatch, MissingChunk  # noqa: E402
from exp003.pgwire import PgConnection  # noqa: E402

CONTAINER = os.environ.get("EXP003_PG_CONTAINER")
PORT = int(os.environ.get("EXP003_PG_PORT", "55455"))


@unittest.skipUnless(CONTAINER, "EXP003_PG_CONTAINER not set")
class PostgresIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.schema = f"exp003_test_{uuid.uuid4().hex[:12]}"
        self.conn = PgConnection(
            host="127.0.0.1",
            port=PORT,
            user="openengage",
            password="oe_test_pass",
            database="postgres",
        ).connect()
        store.create_schema(self.conn, self.schema)
        self.table = fixture.table("reference", 300, start_index=0)
        self.config = codec.ParquetConfig(row_group_size=128)
        self.whole = codec.encode_whole_block(self.table, "reference", 0, self.config)
        self.chunked = codec.encode_chunked_block(self.table, "reference", 0, self.config)
        self.filter_spec = queries.filter_spec(base_index=0, total_rows=300)
        self.expected_aggregate = queries.compute_aggregate(self.table, self.filter_spec)
        self.manifest = {
            "datasets": {
                "reference": {
                    "rows": 300,
                    "filter_spec": self.filter_spec,
                    "expected_aggregate": self.expected_aggregate,
                    "blocks": [
                        {
                            "block_id": "reference-0",
                            "block_index": 0,
                            "row_count": 300,
                            "row_groups": 3,
                            "digests": {
                                "full": fixture.logical_digest(self.table),
                                "narrow": fixture.logical_digest(
                                    self.table.select(queries.NARROW_COLUMNS)
                                ),
                            },
                            "whole": {
                                "bytes": len(self.whole.data),
                                "sha256": self.whole.sha256,
                                "row_groups": self.whole.row_groups,
                            },
                            "chunks": [
                                {
                                    "column_name": c.column_name,
                                    "column_ordinal": c.column_ordinal,
                                    "bytes": len(c.data),
                                    "sha256": c.sha256,
                                    "row_groups": c.row_groups,
                                }
                                for c in self.chunked.chunks
                            ],
                        }
                    ],
                }
            }
        }
        store.load_manifest_row(
            self.conn,
            self.schema,
            {
                "block_id": "reference-0",
                "dataset": "reference",
                "block_index": 0,
                "row_count": 300,
                "whole_sha256": self.whole.sha256,
                "whole_bytes": len(self.whole.data),
                "chunk_count": len(self.chunked.chunks),
                "chunk_bytes": sum(len(c.data) for c in self.chunked.chunks),
                "metadata": {"open_engage.format_version": "1"},
            },
        )
        store.load_whole_block(
            self.conn,
            self.schema,
            "reference",
            0,
            "reference-0",
            300,
            self.whole.data,
            self.whole.sha256,
        )
        store.load_chunked_block(
            self.conn,
            self.schema,
            "reference",
            0,
            "reference-0",
            300,
            [
                {
                    "column_name": c.column_name,
                    "column_ordinal": c.column_ordinal,
                    "row_count": c.row_count,
                    "sha256": c.sha256,
                    "data": c.data,
                }
                for c in self.chunked.chunks
            ],
        )

    def tearDown(self):
        try:
            store.drop_schema(self.conn, self.schema)
        finally:
            self.conn.close()

    def test_storage_external_and_stats(self):
        stats = store.storage_stats(self.conn, self.schema)
        self.assertEqual(stats["whole_block"]["attstorage"], "e")
        self.assertEqual(stats["column_chunks"]["attstorage"], "e")
        self.assertEqual(stats["whole_block"]["rows"], 1)
        self.assertEqual(stats["column_chunks"]["rows"], len(fixture.SCHEMA))
        self.assertGreater(stats["whole_block"]["total_bytes"], len(self.whole.data))
        self.assertGreater(stats["column_chunks"]["total_bytes"], 0)

    def test_whole_and_chunked_narrow_wide_aggregate_parity(self):
        whole_narrow = measure.run_query(
            self.conn, self.schema, "whole_block", "reference", "narrow_projection", self.manifest
        )
        chunk_narrow = measure.run_query(
            self.conn, self.schema, "column_chunks", "reference", "narrow_projection", self.manifest
        )
        self.assertEqual(whole_narrow.tables[0].column_names, queries.NARROW_COLUMNS)
        self.assertEqual(chunk_narrow.tables[0].column_names, queries.NARROW_COLUMNS)
        expected_narrow = fixture.logical_digest(self.table.select(queries.NARROW_COLUMNS))
        self.assertEqual(fixture.logical_digest(whole_narrow.tables[0]), expected_narrow)
        self.assertEqual(fixture.logical_digest(chunk_narrow.tables[0]), expected_narrow)
        self.assertEqual(whole_narrow.checksum_count, 1)
        self.assertEqual(chunk_narrow.checksum_count, 3)
        self.assertLess(chunk_narrow.bytes_fetched, whole_narrow.bytes_fetched)

        whole_wide = measure.run_query(
            self.conn, self.schema, "whole_block", "reference", "wide_projection", self.manifest
        )
        chunk_wide = measure.run_query(
            self.conn, self.schema, "column_chunks", "reference", "wide_projection", self.manifest
        )
        self.assertTrue(fixture.tables_equal(whole_wide.tables[0], self.table))
        self.assertTrue(fixture.tables_equal(chunk_wide.tables[0], self.table))
        self.assertEqual(whole_wide.checksum_count, 1)
        self.assertEqual(chunk_wide.checksum_count, 16)

        whole_agg = measure.run_query(
            self.conn,
            self.schema,
            "whole_block",
            "reference",
            "narrow_filtered_aggregate",
            self.manifest,
        )
        chunk_agg = measure.run_query(
            self.conn,
            self.schema,
            "column_chunks",
            "reference",
            "narrow_filtered_aggregate",
            self.manifest,
        )
        self.assertTrue(queries.aggregate_matches(whole_agg.aggregate, self.expected_aggregate))
        self.assertTrue(queries.aggregate_matches(chunk_agg.aggregate, self.expected_aggregate))

    def test_missing_chunk_fails_loudly_and_rolls_back(self):
        self.conn.execute("BEGIN")
        try:
            self.conn.execute(
                store.sql_delete_chunk(self.schema, "reference-0", "event_type")
            )
            with self.assertRaises(MissingChunk):
                measure.run_query(
                    self.conn,
                    self.schema,
                    "column_chunks",
                    "reference",
                    "narrow_projection",
                    self.manifest,
                )
        finally:
            self.conn.execute("ROLLBACK")
        # Data is intact after rollback.
        outcome = measure.run_query(
            self.conn, self.schema, "column_chunks", "reference", "narrow_projection", self.manifest
        )
        self.assertEqual(outcome.checksum_count, 3)

    def test_corrupt_data_fails_checksum_in_both_layouts(self):
        for layout, sql in (
            (
                "whole_block",
                store.sql_tamper_whole(self.schema, "reference-0"),
            ),
            (
                "column_chunks",
                store.sql_tamper_chunk(self.schema, "reference-0", "promoted_revenue_usd"),
            ),
        ):
            self.conn.execute("BEGIN")
            try:
                self.conn.execute(sql)
                with self.assertRaises(ChecksumMismatch):
                    measure.run_query(
                        self.conn,
                        self.schema,
                        layout,
                        "reference",
                        "narrow_projection",
                        self.manifest,
                    )
            finally:
                self.conn.execute("ROLLBACK")

    def test_query_plans_and_cleanup(self):
        plans = store.explain_queries(self.conn, self.schema, "reference", self.manifest)
        self.assertEqual(len(plans), 2)  # whole + chunked fetch SQL
        self.assertTrue(any("event_blocks" in p["plan"] for p in plans))
        self.assertTrue(any("block_chunks" in p["plan"] for p in plans))

    def test_correctness_checks_pass_and_detect_bad_manifest_digest(self):
        import copy

        checks = verify.run_correctness_checks(self.conn, self.schema, self.manifest)
        self.assertTrue(checks)
        self.assertTrue(all(c["required"] for c in checks))
        self.assertTrue(all(c["passed"] for c in checks), checks)
        names = {c["name"] for c in checks}
        self.assertIn("chunk_reassembly_equals_whole_block", names)
        self.assertIn("chunk_missing_fails_loudly", names)
        self.assertIn("corrupt_chunk_fails_checksum", names)
        bad = copy.deepcopy(self.manifest)
        bad["datasets"]["reference"]["blocks"][0]["digests"]["full"] = "0" * 64
        bad_checks = verify.run_correctness_checks(self.conn, self.schema, bad)
        self.assertTrue(any(not c["passed"] for c in bad_checks))


if __name__ == "__main__":
    unittest.main()
