# WF-001 benchmark summary — 20261231T214210Z

**Evidence label:** Measured (this goal). **Source commit:** `c7a8ba616c5d5fc9a56aba28345b8433de1791a7` (clean tree at run). **Build:** debug (`debug_assertions=true`), binary 17,100,344 bytes, sha256 `f52f4d615859f67b2979961551b20146fb73aafc07baa32238db641ed1857359`.

Workload: single complete-step generic definition (checksum `852c3c0534260ad126bf566cbdc2d810b3c728f00d16eea8c59ff1d54776a35b`), deterministic run ids (seed 9001), fresh `TestDb::fresh` per run (21 databases), 7 runs x 5 samples per batch size (105 claim samples, 105 tick samples, 1,715 runs completed, 3,430 history events appended; all verified). Fixture setup excluded from timed samples.

| Batch | Claim batch latency ms (run-median median; min–max; spread) | Claim samples p50 / p95 / max ms | Tick latency ms (run-median median; min–max; spread) | Tick samples p50 / p95 / max ms | Tick throughput runs/s (run-median median; min–max) |
| ---: | --- | --- | --- | --- | --- |
| 1 | 0.361 (0.354–0.451; 26.9%) | 0.366 / 1.067 / 1.140 | 8.428 (8.258–9.193; 11.1%) | 8.938 / 13.070 / 27.912 | 118.65 (108.78–121.09) |
| 16 | 0.728 (0.708–0.806; 13.5%) | 0.728 / 1.736 / 2.080 | 33.703 (32.051–41.523; 28.1%) | 34.520 / 68.119 / 115.139 | 474.73 (385.33–499.21) |
| 32 | 1.074 (1.019–1.276; 24.0%) | 1.083 / 1.768 / 1.790 | 60.382 (55.094–77.622; 37.3%) | 61.665 / 80.972 / 83.692 | 529.96 (412.26–580.82) |

Fresh database migration setup: n=21, median 266.890 ms (min 253.919–max 370.647, p95 310.961 ms), excluded from timed samples.

Per-run medians:
- batch 1 claim ms: [0.354, 0.358, 0.354, 0.427, 0.366, 0.361, 0.451]
- batch 1 tick ms: [8.287, 9.08, 9.036, 8.258, 8.428, 8.403, 9.193]
- batch 1 tick runs/s: [120.67, 110.13, 110.67, 121.09, 118.65, 119.0, 108.78]
- batch 16 claim ms: [0.708, 0.806, 0.718, 0.733, 0.728, 0.75, 0.723]
- batch 16 tick ms: [33.166, 41.523, 32.925, 35.233, 33.703, 37.914, 32.051]
- batch 16 tick runs/s: [482.43, 385.33, 485.95, 454.12, 474.73, 422.01, 499.21]
- batch 32 claim ms: [1.019, 1.074, 1.146, 1.046, 1.111, 1.059, 1.276]
- batch 32 tick ms: [55.094, 57.455, 66.276, 60.382, 63.367, 56.084, 77.622]
- batch 32 tick runs/s: [580.82, 556.95, 482.83, 529.96, 505.0, 570.57, 412.26]

Method and caveats: nearest-rank percentiles, no outlier removal; debug build on a shared Apple M1 host with local Docker loopback PostgreSQL 18.7; synthetic complete-step workload only (no activities/timers/signals/retries/mixed load). Spread exceeds 20% for several series (see table and `summary.json`); tick batch 32 spread is 37.3% (~22.5 ms) and claim batch 1 spread is 26.9% on a ~0.36 ms median. Samples are n=35 per batch size; p95 is rank 34 of 35 and p99/p99.9 are not measured. Values are not capacity commitments or SLO guarantees. Raw results: `raw/results.jsonl`; harness source copy: `source/workflow_runtime_benchmark.rs`.
