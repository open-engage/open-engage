# Virtual shard routing and sharding threshold (SCALE-001)

Sharding is not an enabled production path. Capacity and scale triggers below
are proposed operator review signals, not validated limits or guarantees.

- Logical keys (`deployment`/`customer`/hot key) hash deterministically to one
  of `virtual_shards` (default 64, bounds 16..=4096).
- Shard owners use rendezvous hashing: deterministic across processes and
  stable under owner membership changes.
- Default remains a single PostgreSQL primary (ADR-015/ADR-019); sharding is a
  scaling path considered only after current deployment telemetry shows sustained
  resource pressure after retention and compaction tuning. The previously
  proposed WAL, latency and disk thresholds have no current benchmark evidence
  and must not be treated as approved limits. No production schema/routing change
  is enabled.
