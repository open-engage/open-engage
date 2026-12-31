"""Nearest-rank statistics and the EXP-003 chunking decision rule."""

from __future__ import annotations

import math
import statistics

THRESHOLDS = {
    "narrow_latency_slowdown_factor": 2.0,
    "narrow_transfer_ratio": 4.0,
    "material_latency_reduction_factor": 1.25,  # chunked p50 >= 20% lower
}
NARROW_QUERY_CLASSES = ("narrow_projection", "narrow_filtered_aggregate")


def nearest_rank_percentile(values: list[float], pct: float) -> float:
    if not values:
        raise ValueError("cannot compute percentile of empty sample")
    if pct < 0 or pct > 100:
        raise ValueError(f"percentile out of range: {pct}")
    ordered = sorted(values)
    if pct == 0:
        return ordered[0]
    rank = math.ceil(pct / 100.0 * len(ordered))
    index = max(0, min(len(ordered) - 1, rank - 1))
    return ordered[index]


def summarize_metric(samples: dict[int, list[float]]) -> dict:
    if not samples:
        raise ValueError("no run samples")
    run_ids = sorted(samples)
    per_run_medians = [statistics.median(samples[rid]) for rid in run_ids]
    all_values = [float(v) for rid in run_ids for v in samples[rid]]
    lengths = {len(samples[rid]) for rid in run_ids}
    samples_per_run = max(lengths)
    median_of_medians = statistics.median(per_run_medians)
    min_median = min(per_run_medians)
    max_median = max(per_run_medians)
    variance = (
        (max_median - min_median) / median_of_medians * 100.0
        if median_of_medians
        else 0.0
    )
    return {
        "runs": len(run_ids),
        "samples_per_run": samples_per_run,
        "samples_total": len(all_values),
        "per_run_median": [float(v) for v in per_run_medians],
        "median_of_run_medians": float(median_of_medians),
        "min_run_median": float(min_median),
        "max_run_median": float(max_median),
        "variance_range_pct": float(variance),
        "variance_gt_20_pct": bool(variance > 20.0),
        "min": float(min(all_values)),
        "max": float(max(all_values)),
        "p50": float(nearest_rank_percentile(all_values, 50)),
        "p95": float(nearest_rank_percentile(all_values, 95)),
        "p99": float(nearest_rank_percentile(all_values, 99)),
    }


def _central(variant: dict) -> float:
    total = variant["total_ms"]
    return float(total.get("p50", total["median_of_run_medians"]))


def compute_decision(variants: list[dict]) -> dict:
    """Operationalize the EXP-003 decision rule from measured variants."""
    index: dict[tuple[str, str, str], dict] = {}
    for v in variants:
        index[(v["layout"], v["dataset"], v["query_class"])] = v
    datasets = sorted({v["dataset"] for v in variants})
    ratios: dict[str, dict[str, dict]] = {}
    for dataset in datasets:
        per_query: dict[str, dict] = {}
        for qclass in ("narrow_projection", "wide_projection", "narrow_filtered_aggregate"):
            whole = index.get(("whole_block", dataset, qclass))
            chunked = index.get(("column_chunks", dataset, qclass))
            if not whole or not chunked:
                continue
            wbytes = float(whole.get("bytes_fetched", 0))
            cbytes = float(chunked.get("bytes_fetched", 0))
            whole_central = _central(whole)
            chunk_central = _central(chunked)
            per_query[qclass] = {
                "bytes_whole_over_chunked": (wbytes / cbytes) if cbytes else None,
                "latency_whole_over_chunked_p50": (
                    whole_central / chunk_central if chunk_central else None
                ),
                "latency_whole_over_chunked_p95": (
                    float(whole["total_ms"]["p95"]) / float(chunked["total_ms"]["p95"])
                    if float(chunked["total_ms"].get("p95", 0.0))
                    else None
                ),
            }
        if per_query:
            ratios[dataset] = per_query

    narrow_ratios: list[dict] = []
    complete = bool(datasets)
    for dataset in datasets:
        per_query = ratios.get(dataset, {})
        for qclass in NARROW_QUERY_CLASSES:
            ratio = per_query.get(qclass)
            if ratio is None:
                complete = False
                continue
            narrow_ratios.append(ratio)
    lat = [
        r["latency_whole_over_chunked_p50"]
        for r in narrow_ratios
        if r["latency_whole_over_chunked_p50"] is not None
    ]
    xfer = [
        r["bytes_whole_over_chunked"]
        for r in narrow_ratios
        if r["bytes_whole_over_chunked"] is not None
    ]
    complete = complete and len(lat) == len(narrow_ratios) and len(xfer) == len(narrow_ratios)
    narrow_latency_gt_2x = complete and all(
        v > THRESHOLDS["narrow_latency_slowdown_factor"] for v in lat
    )
    narrow_transfer_gt_4x = complete and all(
        v > THRESHOLDS["narrow_transfer_ratio"] for v in xfer
    )
    chunked_materially_lower = complete and all(
        v >= THRESHOLDS["material_latency_reduction_factor"] for v in lat
    )
    condition_met = chunked_materially_lower and (
        narrow_latency_gt_2x or narrow_transfer_gt_4x
    )
    if condition_met:
        recommendation = (
            "adopt per-column chunks (chunking condition met): narrow queries exceed the "
            "measured slowdown/transfer threshold and chunked latency is materially lower"
        )
    else:
        recommendation = (
            "keep whole-block BYTEA per measured rule (chunked columns do not meet the "
            "narrow latency/transfer condition)"
        )
    return {
        "thresholds": dict(THRESHOLDS),
        "narrow_query_classes": list(NARROW_QUERY_CLASSES),
        "datasets_evaluated": datasets,
        "ratios": ratios,
        "narrow_latency_gt_2x": bool(narrow_latency_gt_2x),
        "narrow_transfer_gt_4x": bool(narrow_transfer_gt_4x),
        "chunked_latency_materially_lower": bool(chunked_materially_lower),
        "chunking_condition_met": bool(condition_met),
        "recommendation": recommendation,
    }
