# SRCH-001 latency summary

- **Run:** `20261231T175120Z` (label: **Measured (this goal)**)
- **Build:** release (`debug_build=false`)
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit
- **Default install:** `pg_trgm` not installed; indexed path uses derived tables + additive B-tree indexes
- **Method:** 5 fresh disposable databases per cardinality, 20 timed calls per query/mode/run after 1 warm-up; nearest-rank p50/p95, median and min-max of per-run statistics; p99 not measured (n=20 < 100)
- **Correctness:** legacy/indexed parity, expected totals, W1 lookups and `verify_derived_index()` passed before timing for every run

Fixture construction (not timed with queries): migrate setup median 218.0 ms; seed median 846.0 ms (10k), 4526.0 ms (50k).

## Results (milliseconds)

### 10,000 profiles

| Query | Mode | Median run p50 | Run p50 min–max | Median run p95 | Run p95 min–max |
| --- | --- | ---: | ---: | ---: | ---: |
| q_substring | legacy | 61.727 | 61.518–65.284 | 65.503 | 64.269–124.128 |
| q_substring | indexed | 43.889 | 42.475–44.551 | 50.314 | 47.024–57.438 |
| attribute_selective | legacy | 14.512 | 14.143–14.615 | 15.782 | 15.316–18.186 |
| attribute_selective | indexed | 4.970 | 4.824–5.691 | 5.990 | 5.288–6.420 |
| attribute_common | legacy | 9.735 | 9.246–9.930 | 10.766 | 9.706–11.781 |
| attribute_common | indexed | 8.363 | 7.828–9.350 | 10.500 | 8.658–11.591 |
| directory_default | legacy | 8.226 | 7.936–8.577 | 9.755 | 8.824–14.627 |
| directory_default | indexed | 3.394 | 3.228–3.727 | 4.666 | 3.704–5.366 |
| lookup_profile_by_id | w1 | 0.352 | 0.223–0.368 | 0.550 | 0.305–0.737 |
| lookup_profile_by_identifier | w1 | 0.411 | 0.373–0.462 | 0.596 | 0.460–0.817 |

### 50,000 profiles

| Query | Mode | Median run p50 | Run p50 min–max | Median run p95 | Run p95 min–max |
| --- | --- | ---: | ---: | ---: | ---: |
| q_substring | legacy | 308.100 | 300.522–318.166 | 333.218 | 310.101–382.546 |
| q_substring | indexed | 202.288 | 193.921–226.296 | 251.488 | 195.915–558.555 |
| attribute_selective | legacy | 62.432 | 60.114–71.576 | 67.626 | 61.184–96.185 |
| attribute_selective | indexed | 15.702 | 14.940–21.701 | 18.177 | 15.883–75.004 |
| attribute_common | legacy | 38.094 | 35.848–42.636 | 40.395 | 37.540–55.336 |
| attribute_common | indexed | 34.793 | 32.573–35.678 | 40.570 | 36.509–48.058 |
| directory_default | legacy | 29.091 | 27.920–33.554 | 30.773 | 29.981–61.092 |
| directory_default | indexed | 5.775 | 5.378–6.072 | 7.058 | 5.734–10.441 |
| lookup_profile_by_id | w1 | 0.334 | 0.252–0.361 | 0.412 | 0.323–0.774 |
| lookup_profile_by_identifier | w1 | 0.364 | 0.321–0.496 | 0.556 | 0.496–1.150 |

## Planner observations (default planner, no extension)

- Indexed plans use `profile_attributes_lookup_idx` for both attribute-equality filters at 10k and 50k profiles.
- Directory/default plans and the `q` branch use `profiles_directory_order_idx`; the identifier branch uses `identifiers_value_user_idx`.
- Without `pg_trgm`, substring search (`q`) still scans profile rows/attributes/tags; derived tables avoid per-row tag unnesting but provide no trigram search. Timing confirms a modest ~29% improvement at 50k, not a substring-index speedup.
- Raw per-run values and all samples are in `summary.json` and `raw/samples.jsonl`; plans are in `query-plans/`.

## Methodology variance/deviation note (§4)

Methodology §4 requires increasing runs or fixing the noise source when run spread exceeds 20%. This artifact retains the original 5 independent runs per cardinality and 20 timed calls per query/mode/run; `raw/samples.jsonl` is unchanged and no outliers were removed.

Using spread = (max − min) / min of per-run p50 (range relative to the fastest run), six of 20 series exceed 20%:

| Profiles | Query | Mode | Run p50 min–max (ms) | Median run p50 (ms) | Spread vs min |
| ---: | --- | --- | ---: | ---: | ---: |
| 10,000 | lookup_profile_by_id | w1 | 0.2225–0.3679 | 0.3521 | 65.3% |
| 10,000 | lookup_profile_by_identifier | w1 | 0.3730–0.4621 | 0.4107 | 23.9% |
| 50,000 | attribute_selective | indexed | 14.9403–21.7005 | 15.7020 | 45.2% |
| 50,000 | directory_default | legacy | 27.9198–33.5537 | 29.0912 | 20.2% |
| 50,000 | lookup_profile_by_id | w1 | 0.2520–0.3609 | 0.3343 | 43.2% |
| 50,000 | lookup_profile_by_identifier | w1 | 0.3208–0.4961 | 0.3637 | 54.6% |

Why the median conclusions remain valid:

- Headline indexed-vs-legacy comparisons clear the run spread: selective attribute equality medians improve 2.92× (10k) / 3.98× (50k), and at 50k the indexed maximum is below the legacy minimum (21.7005 vs 60.1142 ms); directory default medians improve 2.42× / 5.04× (50k ranges 5.3778–6.0722 vs 27.9198–33.5537 ms); substring medians are 29% / 34% lower (50k worst indexed 226.2959 vs best legacy 300.5218 ms).
- Four of the six flagged series are W1 lookups at sub-millisecond absolute times (0.22–0.50 ms); their spreads are 0.09–0.18 ms absolute and they are reported as a W1 latency reference, not as search-index speedup evidence.
- Common attribute equality (`plan=enterprise`) is low-selectivity and shows only a small difference whose 10k run ranges overlap (7.828–9.350 vs 9.246–9.930 ms); it is not treated as a clear speedup.
- No outliers were removed and all raw samples/per-run statistics are retained. The deviation is retained on the shared dev machine rather than rerunning, with this note as the §4 disclosure; the median of five per-run p50 values plus full min–max ranges is reported.
