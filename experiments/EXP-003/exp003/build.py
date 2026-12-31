"""Deterministic EXP-003 fixture build: encode whole blocks and single-column chunks."""

from __future__ import annotations

import gc
import json
from dataclasses import asdict
from pathlib import Path

import pyarrow as pa

from . import codec, fixture, queries

WHOLE_META_KEYS = [
    "open_engage.format_version",
    "open_engage.writer_version",
    "open_engage.schema_fingerprint",
    "open_engage.codec",
    "open_engage.zstd_level",
    "open_engage.promoted_schema_version",
    "open_engage.row_count",
    "open_engage.row_groups",
    "open_engage.uncompressed_bytes",
    "open_engage.checksum_algorithm",
    "open_engage.checksum_scope",
]
CHUNK_META_KEYS = WHOLE_META_KEYS + [
    "open_engage.column_name",
    "open_engage.column_ordinal",
    "open_engage.column_chunk_count",
]


def _selected(meta: dict[str, str], keys: list[str]) -> dict[str, str]:
    return {k: meta[k] for k in keys if k in meta}


def build_fixture(
    temp_dir: str | Path,
    *,
    payload_classes: tuple[str, ...] | list[str] = ("reference", "typical"),
    block_rows: int = 100_000,
    blocks_per_dataset: int = 2,
    config: codec.ParquetConfig | None = None,
) -> dict:
    temp_dir = Path(temp_dir)
    config = config or codec.ParquetConfig()
    whole_paths: dict[str, Path] = {}
    chunk_paths: dict[str, dict[str, Path]] = {}
    datasets: dict[str, dict] = {}
    total_events = 0

    for class_idx, dataset in enumerate(payload_classes):
        base_index = class_idx * 1_000_000
        total_rows = block_rows * blocks_per_dataset
        filter_spec = queries.filter_spec(base_index=base_index, total_rows=total_rows)
        blocks_manifest = []
        narrow_parts = []
        for block_idx in range(blocks_per_dataset):
            table = fixture.block_table(dataset, block_idx, block_rows, base_index=base_index)
            block_id = f"{dataset}-{block_idx}"
            digests = {
                "full": fixture.logical_digest(table),
                "narrow": fixture.logical_digest(table.select(queries.NARROW_COLUMNS)),
            }
            narrow_parts.append(table.select(queries.NARROW_COLUMNS))
            whole = codec.encode_whole_block(table, dataset, block_idx, config)
            chunked = codec.encode_chunked_block(table, dataset, block_idx, config)
            block_dir = temp_dir / dataset / block_id
            block_dir.mkdir(parents=True, exist_ok=True)
            whole_path = block_dir / "whole.parquet"
            whole_path.write_bytes(whole.data)
            whole_paths[block_id] = whole_path
            chunk_dir = block_dir / "chunks"
            chunk_dir.mkdir(parents=True, exist_ok=True)
            chunk_entries = []
            per_block_chunk_paths: dict[str, Path] = {}
            for chunk in chunked.chunks:
                cpath = chunk_dir / f"{chunk.column_ordinal:02d}_{chunk.column_name}.parquet"
                cpath.write_bytes(chunk.data)
                per_block_chunk_paths[chunk.column_name] = cpath
                chunk_entries.append(
                    {
                        "column_name": chunk.column_name,
                        "column_ordinal": chunk.column_ordinal,
                        "bytes": len(chunk.data),
                        "sha256": chunk.sha256,
                        "row_groups": chunk.row_groups,
                        "metadata": _selected(chunk.metadata, CHUNK_META_KEYS),
                    }
                )
            chunk_paths[block_id] = per_block_chunk_paths
            blocks_manifest.append(
                {
                    "block_id": block_id,
                    "block_index": block_idx,
                    "row_count": block_rows,
                    "row_groups": whole.row_groups,
                    "digests": digests,
                    "metadata": _selected(whole.metadata, WHOLE_META_KEYS),
                    "whole": {
                        "bytes": len(whole.data),
                        "sha256": whole.sha256,
                        "row_groups": whole.row_groups,
                    },
                    "chunked_total_bytes": sum(int(c["bytes"]) for c in chunk_entries),
                    "chunks": chunk_entries,
                }
            )
            del table, whole, chunked
            gc.collect()
        combined_narrow = (
            narrow_parts[0]
            if len(narrow_parts) == 1
            else pa.concat_tables(narrow_parts)
        )
        expected_aggregate = queries.compute_aggregate(combined_narrow, filter_spec)
        del narrow_parts, combined_narrow
        gc.collect()
        total_events += total_rows
        datasets[dataset] = {
            "payload_target_bytes": fixture.DISTRIBUTIONS[dataset],
            "base_index": base_index,
            "rows": total_rows,
            "filter_spec": filter_spec,
            "expected_aggregate": expected_aggregate,
            "blocks": blocks_manifest,
        }

    manifest = {
        "experiment": "EXP-003",
        "schema": {
            "fingerprint_sha256": fixture.schema_fingerprint(),
            "fingerprint_method": (
                "SHA-256 of PyArrow Schema.serialize() bytes; not byte-equal to the "
                "Rust Arrow schema fingerprint"
            ),
            "fields": [
                {
                    "name": f.name,
                    "type": str(f.type),
                    "nullable": bool(f.nullable),
                }
                for f in fixture.SCHEMA
            ],
            "metadata_keys": WHOLE_META_KEYS,
        },
        "fixture": {
            "seed": fixture.SEED,
            "clock_anchor_us": fixture.CLOCK_ANCHOR_US,
            "occurred_step_us": fixture.OCCURRED_STEP_US,
            "payload_classes": {
                name: fixture.DISTRIBUTIONS[name] for name in payload_classes
            },
            "block_rows": block_rows,
            "blocks_per_dataset": blocks_per_dataset,
            "row_group_size": config.row_group_size,
            "total_events": total_events,
            "parquet_config": asdict(config),
            "pyarrow_version": pa.__version__,
            "writer_note": (
                "PyArrow Parquet writer with Zstd level 3, dictionary encoding, statistics, "
                "page checksums, 1.0 data pages and embedded open_engage.* metadata (stored "
                "as Parquet key-value metadata); not the Rust parquet 60.3.0 writer."
            ),
        },
        "query_classes": {
            qclass: {"columns": queries.columns_for(qclass)}
            for qclass in queries.QUERY_CLASSES
        },
        "datasets": datasets,
    }
    # Validate JSON serializability before returning.
    json.dumps(manifest, sort_keys=True)
    return {
        "manifest": manifest,
        "whole_paths": whole_paths,
        "chunk_paths": chunk_paths,
    }
