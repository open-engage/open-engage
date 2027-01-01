# WF-001 benchmark summary — 20270101T060857Z

**Evidence label:** Measured (this goal). **Source commit:** `9758ac3e08ec96fc9c682e37188264cfb680670a` (clean tree at run). **Build:** debug (`debug_assertions=true`), binary 17,617,704 bytes, sha256 `0d563f47b4bbe756943ee5a6ae5e727c93cfdec343fdf3b9734fb8039dc82e32`.

Workload: single complete-step generic definition (checksum `852c3c0534260ad126bf566cbdc2d810b3c728f00d16eea8c59ff1d54776a35b`), deterministic run ids (seed 9001), fresh `TestDb::fresh` per run (60 databases), 20 runs x 20 samples per batch size (1,200 claim samples, 1,200 tick samples, 19,600 runs completed, 39,200 history events appended; all verified). Fixture setup excluded from timed samples.

| Batch | Claim latency ms (run-median median; min–max; spread) | Claim samples p50 / p95 / p99 / p99.9 / max ms (n=400) | Tick latency ms (run-median median; min–max; spread) | Tick samples p50 / p95 / p99 / p99.9 / max ms (n=400) | Tick throughput runs/s (run-median median; min–max) |
| ---: | --- | --- | --- | --- | --- |
| 1 | 0.302 (0.238–0.647; 135.3%) | 0.314 / 1.171 / 1.620 / not measured / 2.619 | 8.318 (6.344–19.766; 161.4%) | 9.039 / 19.741 / 40.058 / not measured / 158.457 | 121.21 (50.59–157.63) |
| 16 | 0.927 (0.793–1.209; 45.0%) | 0.931 / 1.687 / 2.248 / not measured / 3.604 | 51.051 (47.061–115.540; 134.1%) | 53.367 / 269.484 / 502.652 / not measured / 681.225 | 313.60 (138.48–339.98) |
| 32 | 1.305 (1.175–1.423; 18.9%) | 1.296 / 1.893 / 3.493 / not measured / 7.017 | 95.498 (84.814–109.803; 26.2%) | 96.098 / 362.776 / 631.800 / not measured / 1103.941 | 335.39 (291.44–377.32) |

Fresh database migration setup: n=60, median 299.595 ms (min 267.541–max 621.338, p95 440.474 ms), excluded from timed samples.

Percentiles are nearest-rank over all 400 samples per series (no interpolation, no outlier removal). p99 is measured (rank 396 of 400); **p99.9 is not measured (n=400 < 1000)** and the tick sample max is listed for tail context. Spread uses the corrected formula `(max - min) / median` across the 20 per-run medians and exceeds the 20% methodology guideline for: claim_batch_latency_ms batch_size=1 (135.3%), tick_latency_ms batch_size=1 (161.4%), tick_throughput_runs_per_sec batch_size=1 (88.3%), claim_batch_latency_ms batch_size=16 (45.0%), tick_latency_ms batch_size=16 (134.1%), tick_throughput_runs_per_sec batch_size=16 (64.3%), tick_latency_ms batch_size=32 (26.2%), tick_throughput_runs_per_sec batch_size=32 (25.6%); the harness maximum (20 runs x 20 samples) was already reached, so the variance is disclosed and waived rather than hidden or outlier-filtered.

Per-run medians (20 runs per batch):
- batch 1 claim ms run medians: [0.253, 0.258, 0.301, 0.299, 0.238, 0.31, 0.33, 0.308, 0.263, 0.253, 0.303, 0.257, 0.245, 0.28, 0.449, 0.647, 0.327, 0.357, 0.32, 0.374]
- batch 1 tick ms run medians: [6.44, 6.954, 7.632, 7.549, 6.344, 10.354, 10.826, 10.784, 7.602, 7.042, 9.45, 6.612, 6.69, 6.768, 11.91, 19.766, 10.576, 9.005, 9.657, 11.08]
- batch 1 tick runs/s run medians: [155.3, 143.87, 131.02, 132.57, 157.63, 96.59, 92.37, 92.73, 131.57, 142.28, 105.82, 151.26, 149.48, 147.75, 83.96, 50.59, 94.58, 111.4, 103.62, 90.36]
- batch 16 claim ms run medians: [0.92, 0.834, 0.998, 0.957, 1.101, 1.001, 0.993, 1.209, 1.06, 0.977, 1.05, 0.934, 0.852, 0.815, 0.905, 0.793, 0.908, 0.869, 0.843, 0.848]
- batch 16 tick ms run medians: [47.935, 47.748, 52.473, 57.748, 67.578, 65.788, 79.136, 115.54, 79.672, 78.116, 72.467, 49.126, 48.344, 47.081, 47.563, 50.351, 47.447, 51.751, 49.216, 47.061]
- batch 16 tick runs/s run medians: [333.8, 335.1, 304.92, 277.09, 237.85, 243.22, 202.25, 138.48, 200.82, 204.88, 220.85, 325.69, 330.96, 339.93, 336.4, 317.99, 337.22, 309.2, 325.11, 339.98]
- batch 32 claim ms run medians: [1.218, 1.183, 1.216, 1.296, 1.175, 1.277, 1.353, 1.423, 1.374, 1.217, 1.382, 1.19, 1.376, 1.274, 1.404, 1.196, 1.338, 1.354, 1.392, 1.315]
- batch 32 tick ms run medians: [92.19, 89.521, 93.929, 84.814, 88.18, 85.226, 105.364, 99.832, 95.624, 90.211, 90.267, 94.81, 109.803, 95.841, 102.824, 101.855, 102.698, 95.371, 100.338, 102.094]
- batch 32 tick runs/s run medians: [347.13, 357.48, 340.68, 377.32, 362.91, 375.48, 303.72, 320.55, 335.24, 354.77, 354.51, 337.56, 291.44, 333.9, 311.24, 314.23, 311.69, 335.55, 319.0, 313.44]

Method and caveats: debug build on a shared Apple M1 host with co-tenant agent/build activity and local Docker loopback PostgreSQL 18.7; synthetic complete-step workload only (no activities/timers/signals/retries/mixed load). Values are not capacity commitments or SLO guarantees. This run supersedes `20261231T214210Z` (old artifact retained unchanged; its spread formula text said `(max-median)/median` while its values used `(max-min)/median`). Raw results: `raw/results.jsonl`; harness source copy: `source/workflow_runtime_benchmark.rs`.
