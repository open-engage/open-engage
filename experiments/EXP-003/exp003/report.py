"""Deterministic report rendering and artifact checksums for EXP-003."""

from __future__ import annotations

import hashlib
from pathlib import Path

DEFAULT_REPRODUCE = (
    'cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-003/run.py '
    "--out-dir benchmarks/results/EXP-003/<run-id>"
)


def _fmt(value, digits=2) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def render_summary_md(summary: dict) -> str:
    label = summary.get("evidence_label", "Measured (this goal)")
    lines = [
        f"# {summary.get('experiment', 'EXP-003')} summary — whole-block vs column chunks",
        "",
        f"- **Run ID:** `{summary.get('run_id', 'unknown')}`",
        f"- **Label:** {label}",
        f"- **Status:** {summary.get('status', 'complete')}",
        "",
        "## Hypothesis and decision rule",
        "",
        "Whole-block `BYTEA` stays unless narrow queries are >2× slower or transfer >4× the",
        "needed column bytes and separate chunks reduce latency materially (p50 ≥20% lower).",
        "",
        "## Fixture and storage",
        "",
    ]
    fixture_summary = summary.get("fixture_summary", {})
    if fixture_summary:
        lines.append(
            "- Fixture: "
            + ", ".join(f"{k}={v}" for k, v in sorted(fixture_summary.items()))
        )
    storage = summary.get("storage", {})
    if storage:
        lines += ["", "| Layout | Total bytes | Table bytes | TOAST bytes | Index bytes | Rows |", "| --- | ---: | ---: | ---: | ---: | ---: |"]
        for layout in ("whole_block", "column_chunks"):
            s = storage.get(layout, {})
            lines.append(
                f"| {layout} | {_fmt(s.get('total_bytes'))} | {_fmt(s.get('table_bytes'))} | "
                f"{_fmt(s.get('toast_bytes'))} | {_fmt(s.get('index_bytes'))} | {_fmt(s.get('rows'))} |"
            )
    lines += [
        "",
        "## Measured variants",
        "",
        "| Layout | Dataset | Query class | Bytes fetched | Wire bytes | p50 (ms) | p95 (ms) | Median (ms) | Min–max (ms) | Variance % | Transport (ms) | Checksum (ms) | Decode (ms) | Total (ms) |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for v in summary.get("variants", []):
        total = v.get("total_ms", {})
        transport = v.get("transport_ms", {})
        checksum = v.get("checksum_ms", {})
        decode = v.get("decode_ms", {})
        lines.append(
            f"| {v.get('layout')} | {v.get('dataset')} | {v.get('query_class')} | "
            f"{_fmt(v.get('bytes_fetched'))} | {_fmt(v.get('wire_bytes'))} | "
            f"{_fmt(total.get('p50'))} | {_fmt(total.get('p95'))} | "
            f"{_fmt(total.get('median_of_run_medians'))} | "
            f"{_fmt(total.get('min_run_median'))}–{_fmt(total.get('max_run_median'))} | "
            f"{_fmt(v.get('variance_range_pct'))} | "
            f"{_fmt(transport.get('median_of_run_medians'))} | "
            f"{_fmt(checksum.get('median_of_run_medians'))} | "
            f"{_fmt(decode.get('median_of_run_medians'))} | "
            f"{_fmt(total.get('median_of_run_medians'))} |"
        )
    decision = summary.get("decision", {})
    lines += ["", "## Decision facts", ""]
    lines.append(f"- Recommendation: **{decision.get('recommendation', 'pending')}**")
    lines.append(f"- narrow latency >2×: {_fmt(decision.get('narrow_latency_gt_2x'))}")
    lines.append(f"- narrow transfer >4×: {_fmt(decision.get('narrow_transfer_gt_4x'))}")
    lines.append(
        f"- chunked latency materially lower: {_fmt(decision.get('chunked_latency_materially_lower'))}"
    )
    lines.append(f"- chunking condition met: {_fmt(decision.get('chunking_condition_met'))}")
    ratios = decision.get("ratios", {})
    if ratios:
        lines += ["", "| Dataset | Query class | Bytes ratio (whole/chunked) | p50 latency ratio | p95 latency ratio |", "| --- | --- | ---: | ---: | ---: |"]
        for dataset, per_query in sorted(ratios.items()):
            for qclass, r in sorted(per_query.items()):
                lines.append(
                    f"| {dataset} | {qclass} | {_fmt(r.get('bytes_whole_over_chunked'))} | "
                    f"{_fmt(r.get('latency_whole_over_chunked_p50'))} | "
                    f"{_fmt(r.get('latency_whole_over_chunked_p95'))} |"
                )
    checks = summary.get("checks", {})
    lines += [
        "",
        "## Correctness checks",
        "",
        f"- Total: {checks.get('total', 0)}, passed: {checks.get('passed', 0)}, "
        f"required failures: {checks.get('required_failures', 0)}",
    ]
    lines += ["", "## Limitations", ""]
    for item in summary.get("limitations", []):
        lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)


def render_readme(summary: dict) -> str:
    run_id = summary.get("run_id", "unknown")
    label = summary.get("evidence_label", "Measured (this goal)")
    reproduce = summary.get("reproduce_command", DEFAULT_REPRODUCE)
    lines = [
        f"# EXP-003 artifacts — whole-block BYTEA vs column chunks (`{run_id}`)",
        "",
        f"All quantitative results in this directory are **{label}** on a disposable",
        "PostgreSQL 18 container, synthetic deterministic fixture, single host, warm cache.",
        "",
        "## Contents",
        "",
        "- `config.json` — run configuration, environment, harness source hashes",
        "- `fixture-manifest.json` — schema, block/chunk SHA-256, sizes, expected digests and aggregate",
        "- `raw/measures.jsonl` — per-sample phase timings and byte counts",
        "- `raw/loads.jsonl` — per-run fresh-schema load/storage statistics",
        "- `raw/checks.jsonl` — correctness and failure-injection checks",
        "- `raw/memory.jsonl` — fresh-subprocess peak RSS probes",
        "- `raw/query-plans.txt` — `EXPLAIN (ANALYZE, BUFFERS)` output",
        "- `raw/unit-tests.log` — unit/integration test output",
        "- `summary.json` / `summary.md` — derived summary and decision facts",
        "- `SHA256SUMS` — artifact checksums",
        "",
        "## Reproduce",
        "",
        "```sh",
        'OPENENGAGE_PG18_CONTAINER=oe-pg18-exp003 OPENENGAGE_PG18_PORT=55455 \\',
        "  bash bench/postgres18/disposable.sh up",
        f"{reproduce}",
        "OPENENGAGE_PG18_CONTAINER=oe-pg18-exp003 OPENENGAGE_PG18_PORT=55455 \\",
        "  bash bench/postgres18/disposable.sh down",
        "```",
        "",
        "## Decision",
        "",
        f"**{summary.get('decision', {}).get('recommendation', 'pending')}**",
        "",
        "## Limitations",
        "",
    ]
    for item in summary.get("limitations", []):
        lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)


def write_sha256sums(root: Path) -> None:
    root = Path(root)
    entries: list[str] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file() or path.name == "SHA256SUMS":
            continue
        rel = path.relative_to(root).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        entries.append(f"{digest}  {rel}")
    (root / "SHA256SUMS").write_text("\n".join(entries) + "\n", encoding="utf-8")


def verify_sha256sums(root: Path) -> list[str]:
    root = Path(root)
    sums_path = root / "SHA256SUMS"
    if not sums_path.exists():
        return ["SHA256SUMS missing"]
    errors: list[str] = []
    for line in sums_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        expected, _, rel = line.partition("  ")
        path = root / rel
        if not path.is_file():
            errors.append(f"missing file: {rel}")
            continue
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual != expected:
            errors.append(f"checksum mismatch: {rel}")
    return errors
