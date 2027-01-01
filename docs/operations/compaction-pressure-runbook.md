# Compaction pressure / disk headroom runbook

Symptoms: `openengage_disk_used_ratio` rising, `openengage_disk_headroom_bytes`
below reserve, `openengage_compaction_deferred_total{reason="headroom"}`,
readiness degraded compaction role, `compaction.pause` set.
Detection: `/metrics` disk/compaction families, `openengage compaction status`
and `openengage compaction pause|resume` (LIFE-001).
Steps: verify filesystem headroom; pause compaction if ingest latency spikes;
let retention/retention lifecycle delete expired data (LIFE-002, dry-run first);
scale storage or add role budget; confirm deferred reasons drop and compaction
lag recovers. Never delete live blocks/partitions manually. Escalate if headroom
stays below reserve after retention; see `retention-runbook.md`.
