# PERF-002 hot-path optimization log (code-first pass)

PERF-001 measured run is deferred; no bottleneck is claimed without data.
Changes made now are behavior-preserving and pending measurement in final
verification:

- `crates/search` `LoadedSegment::query`: matched-field attribution now joins
  term postings per field once per term (removing per-candidate linear
  `Vec::contains` scans). Same hit ordering, matched fields and cursor
  semantics; existing search unit tests cover parity.
- Candidate next hotspots (only act on PERF-001 evidence):
  1. Ingest batch commit path / dedupe store (batch sizes, WAL/event).
  2. Metrics scrape aggregate queries (pool/queue/projection lags) — consider
     statement timeout/caching if scrape latency appears in PERF-001.
  3. Compaction planner headroom/plan queries for large block sets.
  4. Search segment loading cache `(segment_id, checksum)` bounded LRU if
     repeated `/v1/search/events` queries dominate reporting latency.

Rule: any further optimization must cite a PERF-001 raw artifact and show a
correctness/parity check alongside latency/throughput improvement; no
speculative rewrites.
