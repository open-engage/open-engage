# Virtual shard routing and sharding threshold (SCALE-001)

Prototype: `open_engage_storage::sharding` (`VirtualShardRouter`,
`ownership_map`, `movement_fraction`, `should_shard`).

- Logical keys (`deployment`/`customer`/hot key) hash deterministically to one
  of `virtual_shards` (default 64, bounds 16..=4096).
- Shard owners use rendezvous hashing: deterministic across processes and
  stable under owner membership changes (only shards preferring a new/removed
  owner move; test bound <60% on 2→3 owners).
- Default remains a single PostgreSQL primary (ADR-015/ADR-019); sharding is a
  scaling path triggered only by measured evidence from PERF-001/PERF-002:
  sustained WAL >= 512 GiB/day, ingest p95 above SLO, or disk used ratio >= 0.85
  after retention/compaction tuning. No production schema/routing change yet;
  prototype and decision table only.
