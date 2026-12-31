"""Summary validation and Markdown report rendering for EXP-004."""

from __future__ import annotations

import math
import re
from pathlib import Path

EXPERIMENT = "EXP-004"
MEASURED_LABEL = "Measured (this goal)"
CALCULATED_LABEL = "Calculated"
MODELLED_LABEL = "Modelled"

REQUIRED_SUMMARY_KEYS = (
    "experiment",
    "run_id",
    "artifact_path",
    "created_at",
    "labels",
    "fixture",
    "variants",
    "compaction",
    "promoted_columns",
    "historical_comparison",
    "modelled",
    "checks",
    "cleanup",
    "limitations",
)

STAT_REQUIRED = ("n", "median", "min", "max", "p50", "p95")
PRIMARY_KEYS = (
    "row_log_1m_reference",
    "block_direct_external_1m_reference",
    "hybrid_seal_1m_reference",
    "level_merge",
    "late_reseal",
)


def _is_number(value) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _validate_stats(stats, where: str) -> None:
    if not isinstance(stats, dict) or not stats:
        raise ValueError(f"{where}: stats must be a non-empty object")
    for name, item in stats.items():
        if not isinstance(item, dict):
            raise ValueError(f"{where}.{name}: stats entry must be an object")
        for key in STAT_REQUIRED:
            if key not in item:
                raise ValueError(f"{where}.{name}: missing {key}")
        n = item["n"]
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            raise ValueError(f"{where}.{name}: invalid n {n!r}")
        for key in ("median", "min", "max", "p50", "p95"):
            if not _is_number(item[key]):
                raise ValueError(f"{where}.{name}.{key}: must be a finite number")
        lo, med, hi = float(item["min"]), float(item["median"]), float(item["max"])
        if not (lo <= med <= hi):
            raise ValueError(f"{where}.{name}: median {med} outside [{lo}, {hi}]")
        for key in ("p50", "p95"):
            value = float(item[key])
            if not (lo <= value <= hi):
                raise ValueError(f"{where}.{name}.{key}: {value} outside [{lo}, {hi}]")
        if "values" in item:
            values = item["values"]
            if not isinstance(values, list) or len(values) != n:
                raise ValueError(f"{where}.{name}: values length does not match n")
            if any(not _is_number(v) for v in values):
                raise ValueError(f"{where}.{name}: non-finite value in values")


def _validate_checks(checks) -> None:
    if not isinstance(checks, dict):
        raise ValueError("checks must be an object")
    for key in ("total", "passed_count", "failed_count", "required_failed", "items_file"):
        if key not in checks:
            raise ValueError(f"checks missing {key}")
    for key in ("total", "passed_count", "failed_count", "required_failed"):
        value = checks[key]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"checks.{key} must be a non-negative integer")
    total = checks["total"]
    passed = checks["passed_count"]
    failed = checks["failed_count"]
    required_failed = checks["required_failed"]
    if passed + failed != total:
        raise ValueError(
            f"checks arithmetic mismatch: passed {passed} + failed {failed} != total {total}"
        )
    if failed > total or required_failed > failed:
        raise ValueError("checks counts are inconsistent")
    if failed == 0 and required_failed != 0:
        raise ValueError("required_failed must be 0 when failed_count is 0")
    if not isinstance(checks["items_file"], str) or not checks["items_file"]:
        raise ValueError("checks.items_file must be a non-empty string")


def validate_summary(summary) -> None:
    if not isinstance(summary, dict):
        raise ValueError("summary must be an object")
    for key in REQUIRED_SUMMARY_KEYS:
        if key not in summary:
            raise ValueError(f"summary missing required key: {key}")
    if summary["experiment"] != EXPERIMENT:
        raise ValueError(f"unexpected experiment: {summary['experiment']!r}")

    variants = summary["variants"]
    if not isinstance(variants, dict) or not variants:
        raise ValueError("variants must be a non-empty object")
    for key, entry in variants.items():
        if not isinstance(entry, dict):
            raise ValueError(f"variants.{key} must be an object")
        if "stats" not in entry:
            raise ValueError(f"variants.{key} missing stats")
        _validate_stats(entry["stats"], f"variants.{key}")

    compaction = summary["compaction"]
    if not isinstance(compaction, dict):
        raise ValueError("compaction must be an object")
    for key, entry in compaction.items():
        if not isinstance(entry, dict) or "stats" not in entry:
            raise ValueError(f"compaction.{key} missing stats object")
        _validate_stats(entry["stats"], f"compaction.{key}")

    promoted = summary["promoted_columns"]
    if not isinstance(promoted, dict):
        raise ValueError("promoted_columns must be an object")
    for key in (
        "with_promoted_bytes_per_event",
        "without_promoted_bytes_per_event",
        "overhead_bytes_per_event",
        "overhead_pct",
    ):
        if key not in promoted or not _is_number(promoted[key]):
            raise ValueError(f"promoted_columns.{key} must be a finite number")

    historical = summary["historical_comparison"]
    if not isinstance(historical, list) or not historical:
        raise ValueError("historical_comparison must be a non-empty list")
    for idx, item in enumerate(historical):
        if not isinstance(item, dict):
            raise ValueError(f"historical_comparison[{idx}] must be an object")
        for key in ("metric", "historical", "measured", "delta_pct", "source"):
            if key not in item:
                raise ValueError(f"historical_comparison[{idx}] missing {key}")
        for key in ("historical", "measured", "delta_pct"):
            if not _is_number(item[key]):
                raise ValueError(f"historical_comparison[{idx}].{key} must be finite")

    modelled = summary["modelled"]
    if not isinstance(modelled, dict):
        raise ValueError("modelled must be an object")
    for key, item in modelled.items():
        if not isinstance(item, dict):
            raise ValueError(f"modelled.{key} must be an object")
        for subkey in ("estimated_write_amplification", "estimated_wal_bytes_per_event"):
            if subkey in item and not _is_number(item[subkey]):
                raise ValueError(f"modelled.{key}.{subkey} must be finite")

    _validate_checks(summary["checks"])

    if not isinstance(summary["cleanup"], dict):
        raise ValueError("cleanup must be an object")
    limitations = summary["limitations"]
    if not isinstance(limitations, list) or not limitations:
        raise ValueError("limitations must be a non-empty list")
    if not isinstance(summary["labels"], dict):
        raise ValueError("labels must be an object")
    if not isinstance(summary["fixture"], dict):
        raise ValueError("fixture must be an object")


def _sanitize(text: str) -> str:
    text = re.sub(r"/Users/[^/\s]+", "~", text)
    return text


def disposable_pg_command(config: dict, action: str) -> str:
    cli = config["cli_args"]
    return (
        f"OPENENGAGE_PG18_CONTAINER={cli['pg_container']} "
        f"OPENENGAGE_PG18_PORT={cli['pg_port']} "
        f"bash bench/postgres18/disposable.sh {action}"
    )


def reproduce_commands(config: dict, artifact_path: str) -> list[str]:
    cli = config["cli_args"]
    return [
        'cd "$(git rev-parse --show-toplevel)"',
        "python3 experiments/EXP-004/run.py --stage all --out-dir "
        + artifact_path
        + f" --runs {cli['runs']} --n {cli['n']}"
        + f" --cross-n {cli['cross_n']}"
        + f" --late-window {cli['late_window']}"
        + f" --late-count {cli['late_count']}"
        + f" --pg-container {cli['pg_container']}"
        + f" --pg-port {cli['pg_port']}",
        "# disposable PG18 setup/teardown:",
        disposable_pg_command(config, "up"),
        disposable_pg_command(config, "down"),
    ]


# ---------------------------------------------------------------------------
# Markdown rendering helpers


def _stat(stats: dict, key: str):
    item = stats.get(key) if isinstance(stats, dict) else None
    if isinstance(item, dict) and _is_number(item.get("median")):
        return float(item["median"])
    return None


def _stat_range(stats: dict, key: str, digits: int = 1) -> str:
    item = stats.get(key) if isinstance(stats, dict) else None
    if not isinstance(item, dict):
        return "—"
    median = item.get("median")
    if not _is_number(median):
        return "—"
    lo, hi = item.get("min"), item.get("max")
    if _is_number(lo) and _is_number(hi):
        return f"{float(median):.{digits}f} ({float(lo):.{digits}f}–{float(hi):.{digits}f})"
    return f"{float(median):.{digits}f}"


def _fmt(value, digits: int = 1) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return f"{float(value):.{digits}f}"
    return str(value)


def _fmt_int(value) -> str:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return f"{int(round(value)):,}"
    return "—"


def _find_variant(variants: dict, variant_name: str, preferred: str):
    if preferred in variants and variants[preferred].get("variant") == variant_name:
        return preferred, variants[preferred]
    for key, entry in variants.items():
        if entry.get("variant") == variant_name:
            if variant_name == "block_direct" and entry.get("storage") not in (None, "EXTERNAL"):
                continue
            return key, entry
    return None, None


def _headline_rows(summary: dict) -> list[str]:
    variants = summary["variants"]
    checks = summary["checks"]
    loss_text = "0 (checks pass)" if checks["failed_count"] == 0 else f"{checks['failed_count']} failed checks"
    rows = []
    selections = (
        ("Row log", "row_log", "row_log_1m_reference"),
        ("Block direct", "block_direct", "block_direct_external_1m_reference"),
        ("Hybrid seal", "hybrid_seal", "hybrid_seal_1m_reference"),
    )
    for label, variant_name, preferred in selections:
        key, entry = _find_variant(variants, variant_name, preferred)
        if entry is None:
            continue
        stats = entry.get("stats", {})
        write_amp = _stat(stats, "write_amplification")
        peak_pre = _stat(stats, "peak_vs_pre")
        peak_steady = _stat(stats, "peak_vs_steady")
        rows.append(
            "| {label} (`{key}`) | {events} | {wal} | {wal_commit} | {db} | {pe} | {ps} | {wa} | {loss} |".format(
                label=label,
                key=key,
                events=_fmt_int(entry.get("row_count")),
                wal=_stat_range(stats, "wal_bytes_per_event", 1),
                wal_commit=_stat_range(stats, "wal_bytes_per_commit", 0),
                db=_stat_range(stats, "db_size_delta_per_event", 1),
                pe=f"{peak_pre:.2f}×" if peak_pre is not None else "—",
                ps=f"{peak_steady:.2f}×" if peak_steady is not None else "—",
                wa=f"{write_amp:.2f}" if write_amp is not None else "—",
                loss=loss_text,
            )
        )
    return rows


def _headline_table_lines(summary: dict) -> list[str]:
    lines = [
        "| Path | Events | WAL B/event (median, min–max) | WAL B/commit | DB B/event | Peak vs pre | Peak vs steady | Write amp. | Loss/dup |",
        "| --- | ---: | --- | ---: | --- | ---: | ---: | ---: | --- |",
    ]
    lines.extend(_headline_rows(summary))
    return lines


def _variant_detail_lines(summary: dict) -> list[str]:
    variants = summary["variants"]
    lines = [
        "| Variant key | Kind | Distribution | Rows | Runs | WAL B/ev | DB B/ev | Compressed B/ev | Peak vs steady |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for key, entry in variants.items():
        stats = entry.get("stats", {})
        peak_steady = _stat(stats, "peak_vs_steady")
        lines.append(
            "| `{key}` | {kind} | {dist} | {rows} | {runs} | {wal} | {db} | {comp} | {peak} |".format(
                key=key,
                kind=entry.get("variant", ""),
                dist=entry.get("distribution", ""),
                rows=_fmt_int(entry.get("row_count")),
                runs=entry.get("runs", "—"),
                wal=_fmt(_stat(stats, "wal_bytes_per_event"), 1),
                db=_fmt(_stat(stats, "db_size_delta_per_event"), 1),
                comp=_fmt(_stat(stats, "compressed_bytes_per_event"), 1),
                peak=f"{peak_steady:.2f}×" if peak_steady is not None else "—",
            )
        )
    return lines


def _compaction_lines(summary: dict) -> list[str]:
    compaction = summary["compaction"]
    lines = [
        "| Job | Read amp. | Write amp. | Peak vs pre | Peak vs steady | WAL B/ev | Seal visibility s | Seal total s |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for key, entry in compaction.items():
        stats = entry.get("stats", {})
        lines.append(
            "| `{key}` | {ra} | {wa} | {pp} | {ps} | {wal} | {vis} | {tot} |".format(
                key=key,
                ra=_fmt(_stat(stats, "read_amplification"), 3),
                wa=_fmt(_stat(stats, "write_amplification"), 3),
                pp=_fmt(_stat(stats, "peak_vs_pre"), 2) + ("×" if _stat(stats, "peak_vs_pre") is not None else ""),
                ps=_fmt(_stat(stats, "peak_vs_steady"), 2) + ("×" if _stat(stats, "peak_vs_steady") is not None else ""),
                wal=_fmt(_stat(stats, "wal_bytes_per_event"), 1),
                vis=_fmt(_stat(stats, "seal_visibility_latency_s"), 2),
                tot=_fmt(_stat(stats, "seal_total_wall_s"), 2),
            )
        )
    return lines


def _modelled_lines(summary: dict) -> list[str]:
    modelled = summary["modelled"]
    if not modelled:
        return ["_No modelled extrapolations recorded._"]
    lines = []
    for key, item in modelled.items():
        label = item.get("label", MODELLED_LABEL)
        formula = item.get("formula", "")
        parts = [f"- **`{key}`** (**{label}**): {formula}"]
        for field in (
            "hourly_window_rows",
            "hourly_late_rows",
            "daily_rows",
            "daily_late_rows",
            "scale_factor",
            "estimated_write_amplification",
            "estimated_read_amplification",
            "estimated_wal_bytes_per_event",
            "estimated_daily_reseal_wal_bytes",
            "estimated_daily_reseal_wall_s",
            "estimated_wal_bytes_per_late_event",
        ):
            value = item.get(field)
            if value is None:
                continue
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                parts.append(f"{field}=`{value:.4g}`" if isinstance(value, float) else f"{field}=`{value}`")
            else:
                parts.append(f"{field}=`{value}`")
        lines.append("; ".join(parts))
    return lines


def _historical_lines(summary: dict) -> list[str]:
    lines = [
        "| Metric | Historical [H] | Measured (this goal) | Delta % | Source |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for item in summary["historical_comparison"]:
        historical = item["historical"]
        measured = item["measured"]
        delta = item["delta_pct"]
        hist_text = f"{float(historical):,.1f}" if isinstance(historical, (int, float)) else str(historical)
        lines.append(
            f"| `{item['metric']}` | {hist_text} | {_fmt(measured, 1)} | "
            f"{float(delta):+.2f}% | {item['source']} |"
        )
    return lines


def _headroom_lines(summary: dict) -> list[str]:
    headroom = summary.get("headroom_assessment")
    if not isinstance(headroom, dict):
        return []
    lines = ["## Headroom assessment", ""]
    definition = headroom.get("definition")
    if definition:
        lines.append(f"- **Definition:** {definition}")
    for key in ("level_merge", "late_reseal", "hybrid_seal"):
        item = headroom.get(key)
        if isinstance(item, dict):
            lines.append(
                f"- **{key}:** peak_vs_pre median `{_fmt(item.get('peak_vs_pre_median'), 2)}×`, "
                f"peak_vs_steady median `{_fmt(item.get('peak_vs_steady_median'), 2)}×`."
            )
    for key in ("compaction_1_3_2x_headroom_sufficient", "measured_required_headroom_x"):
        if key in headroom:
            lines.append(f"- **{key}:** `{headroom[key]}`")
    notes = headroom.get("notes")
    if notes:
        lines.append(f"- **Notes:** {notes}")
    lines.append("")
    return lines


def render_markdown_report(out: Path, summary: dict, config: dict) -> tuple[str, str]:
    artifact_path = summary.get("artifact_path", "benchmarks/results/EXP-004/unknown")
    labels = summary.get("labels", {})
    checks = summary["checks"]
    fixture_info = summary.get("fixture", {})
    lines = [
        "# EXP-004 — Row log vs block WAL, physical storage and amplification",
        "",
        f"- **Run ID / artifact:** `{artifact_path}/`",
        f"- **Evidence labels:** **{labels.get('measured', MEASURED_LABEL)}** figures are traceable to "
        "`raw/measures.jsonl`, `raw/checks.jsonl`, `raw/fault.jsonl` and `summary.json`; "
        f"**{labels.get('calculated', CALCULATED_LABEL)}** values are derived arithmetic; "
        f"**{labels.get('modelled', MODELLED_LABEL)}** values are extrapolations and are not measured.",
        "- **Task:** EXP-004; **Gate:** ADR-003, ADR-018; downstream FMT-002/STO-003, capacity and storage-cost models.",
        f"- **Fixture:** deterministic EXP-002 fixture, seed `{fixture_info.get('seed')}`, "
        f"clock anchor `{fixture_info.get('clock_anchor_utc')}`, distributions "
        f"`{fixture_info.get('distributions')}`; canonical JSON payloads; synthetic, no PII/secrets.",
        "",
        "## Question, hypothesis, variants, acceptance",
        "",
        "- **Question:** how much WAL and physical database storage do row-log inserts cost versus "
        "immutable Parquet blocks + manifest visibility in PostgreSQL 18, and what do compaction "
        "and late-event re-seal add?",
        "- **Hypothesis (pre-registered):** row-per-event inserts + indexes produce high WAL and "
        "database bytes/event; sealing closed windows into Parquet blocks preserves logical events "
        "with lower steady-state bytes/event, while compaction adds temporary read/write "
        "amplification and WAL that must be budgeted.",
        "- **Variants:** (a) row log baseline on fresh DB, batches ≤250, `synchronous_commit=on`, "
        "`fsync=on`; (b) direct block write + SQL checksum verification + manifest commit "
        "(EXTERNAL, plus EXTENDED sensitivity); hybrid row-log ingest → seal → delete source log "
        "only after manifest commit; (c) level merge and late-event re-seal, measuring temporary "
        "peak; cross-distribution 100k sparse/reference/typical/verbose; promoted-column overhead; "
        "fault-injection crash boundaries.",
        "- **Controls:** disposable PostgreSQL 18 container, fresh database per run, `CHECKPOINT` "
        "before each run, identical settings, `pg_current_wal_lsn()`/`pg_wal_lsn_diff` equivalent "
        "LSN delta and `pg_stat_wal` before/after, checkpoint/WAL FPI counters and autovacuum "
        "counters recorded; fixture construction excluded from DB path timing.",
        "- **Acceptance rule:** publish measured WAL/event and primary bytes/event for row and block "
        "paths with run ranges; separate measured from modelled; evaluate whether 1.3–2× headroom "
        "covers compaction peak or state the measured requirement.",
        "",
        "## Headline results",
        "",
        f"All headline figures below are **{labels.get('measured', MEASURED_LABEL)}** (median and min–max of "
        "independent fresh-database runs; nearest-rank p50/p95 reported in `summary.json`; with "
        "n=5 p95 equals max — sample-size caveat).",
        "",
        *_headline_table_lines(summary),
        "",
        "## Variant matrix",
        "",
        *_variant_detail_lines(summary),
        "",
        "## Compaction and amplification",
        "",
        f"**{labels.get('measured', MEASURED_LABEL)}**: read amplification = bytes read / logical uncompressed "
        "input bytes; write amplification = (bytes written + job WAL) / logical uncompressed input "
        "bytes; maintenance `VACUUM FULL`/`TRUNCATE` WAL is recorded separately from job WAL.",
        "",
        *_compaction_lines(summary),
        "",
        "## Promoted columns and cross-distribution",
        "",
        f"**{labels.get('measured', MEASURED_LABEL)}** deterministic size-only measurement:",
        "",
        f"- With promoted columns: `{_fmt(summary['promoted_columns'].get('with_promoted_bytes_per_event'), 2)}` B/event",
        f"- Without promoted columns: `{_fmt(summary['promoted_columns'].get('without_promoted_bytes_per_event'), 2)}` B/event",
        f"- Overhead: `{_fmt(summary['promoted_columns'].get('overhead_bytes_per_event'), 2)}` B/event "
        f"(`{_fmt(summary['promoted_columns'].get('overhead_pct'), 2)}%`)",
        "",
        *_headroom_lines(summary),
        "## Modelled and calculated extrapolations",
        "",
        *_modelled_lines(summary),
        "",
        "## Historical comparison",
        "",
        "Historical [H] numbers are context from earlier evidence and are **not** results of this goal; "
        f"deltas are **{labels.get('calculated', CALCULATED_LABEL)}** from the measured medians above.",
        "",
        *_historical_lines(summary),
        "",
        "## Correctness checks",
        "",
        f"- Checks recorded in `{checks.get('items_file', 'raw/checks.jsonl')}`: "
        f"**{checks.get('passed_count')}/{checks.get('total')} passed**, "
        f"failed `{checks.get('failed_count')}`, required failed `{checks.get('required_failed')}`.",
        "- Covered invariants: INV-D2/D3 manifest-only visibility, building blocks invisible, "
        "crash boundaries (before manifest, mid-manifest rollback, mid-cleanup), source delete "
        "guard before manifest commit, row counts and canonical content checksums before/after "
        "compaction, no loss/dup, checksum corruption detected (SQL `sha256(data)` and Python).",
        "",
        "## Limitations",
        "",
        *[f"- {item}" for item in summary["limitations"]],
        "",
        "## Reproduce",
        "",
        "```sh",
        *reproduce_commands(config, artifact_path),
        "```",
        "",
        "## Artifact contents",
        "",
        "- `config.json`, `environment.txt`, `fixture-manifest.json`",
        "- `raw/measures.jsonl` (per-run raw measurements, phase snapshots, sizes, checks) — immutable run record",
        "- `raw/checks.jsonl`, `raw/fault.jsonl`, `raw/progress.log`, `raw/commands.log`, `raw/unit-tests.log`, `raw/fixture.jsonl`",
        "- `summary.json`, `summary.md`, `README.md`, `SHA256SUMS`",
        "",
    ]
    readme = _sanitize("\n".join(lines))

    summary_lines = [
        "# EXP-004 — Summary",
        "",
        f"- **Run ID / artifact:** `{artifact_path}/`",
        f"- **Evidence labels:** **{labels.get('measured', MEASURED_LABEL)}** unless marked otherwise.",
        f"- **Checks:** {checks.get('passed_count')}/{checks.get('total')} passed; "
        f"required failed `{checks.get('required_failed')}`; full detail in `README.md` and `raw/checks.jsonl`.",
        "",
        "## Headline",
        "",
        f"**{labels.get('measured', MEASURED_LABEL)}** (median, min–max):",
        "",
        *_headline_table_lines(summary),
        "",
        "## Modelled",
        "",
        *_modelled_lines(summary),
        "",
        "## Historical comparison",
        "",
        *_historical_lines(summary),
        "",
        "## Limitations",
        "",
        *[f"- {item}" for item in summary["limitations"]],
        "",
        "See `README.md` for full protocol, compaction/amplification tables, headroom assessment and reproduce commands.",
        "",
    ]
    summary_md = _sanitize("\n".join(summary_lines))
    return readme, summary_md
