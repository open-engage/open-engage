#!/usr/bin/env python3
"""PERF-001 end-to-end HTTP capacity benchmark driver.

Drives a release-build `openengage` server over HTTP with synthetic payloads
(single/batch/duplicate/invalid ingest + dashboard/analytics reporting reads),
collects `/metrics` snapshots, and writes raw per-interval results + summary +
environment/config manifest under `benchmarks/results/PERF-001/<run-id>/`.

Requires a running target (`--base-url`, `--api-key` via env
`OPENENGAGE_BENCH_API_KEY`, never stored in artifacts). Missing target or
unhealthy readiness fails loudly with a non-zero exit. No numbers are
fabricated; a run that cannot complete writes a failure manifest.

Smoke subset: `--duration 5 --concurrency 4 --smoke`.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
import platform
import random
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[1]


def http_request(method, url, body=None, headers=None, timeout=10.0):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode()
        hdrs.setdefault("content-type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = resp.read()
            return resp.status, payload, (time.perf_counter() - started) * 1000.0
    except urllib.error.HTTPError as error:
        payload = error.read()
        return error.code, payload, (time.perf_counter() - started) * 1000.0


def make_event(rng, profile_sizes, seq, duplicate=False):
    names = list(profile_sizes)
    weights = [profile_sizes[n]["weight"] for n in names]
    profile = rng.choices(names, weights=weights, k=1)[0]
    target = profile_sizes[profile]["properties_bytes"]
    note = "x" * max(1, target - 120)
    event_id = "evt_bench_dup" if duplicate else f"evt_bench_{seq:010d}"
    event = {
        "event_id": event_id,
        "type": rng.choice(["page_view", "order_completed", "signup", "cart_added"]),
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "user_id": f"usr_bench_{seq % 10000:05d}",
        "source": rng.choice(["http", "batch", "sdk"]),
        "properties": {"note": note, "amount": seq % 100, "profile": profile},
    }
    return event


def scrape_metrics(base_url):
    try:
        status, payload, _ = http_request("GET", f"{base_url}/metrics")
        if status != 200:
            return None
        text = payload.decode(errors="replace")
        values = {}
        for line in text.splitlines():
            if not line or line.startswith("#"):
                continue
            parts = line.rsplit(" ", 1)
            if len(parts) == 2:
                try:
                    values[parts[0]] = float(parts[1])
                except ValueError:
                    pass
        return values
    except Exception:
        return None


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, int((pct / 100.0) * len(ordered) + 0.999999))
    return ordered[min(rank - 1, len(ordered) - 1)]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--reporting-concurrency", type=int, default=2)
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--out-root", default=str(REPO_ROOT / "benchmarks/results/PERF-001"))
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        args.duration = min(args.duration, 5)
        args.concurrency = min(args.concurrency, 4)
    base_url = args.base_url.rstrip("/")
    api_key = os.environ.get("OPENENGAGE_BENCH_API_KEY", "")
    out_dir = Path(args.out_root) / args.run_id
    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "tool": "bench/perf001/run.py",
        "corpus_manifest": json.loads((ROOT / "corpus_manifest.json").read_text()),
        "platform": platform.platform(),
        "python": sys.version.split()[0],
        "duration_s": args.duration,
        "concurrency": args.concurrency,
        "reporting_concurrency": args.reporting_concurrency,
        "smoke": args.smoke,
        "base_url_kind": "local-http",
        "auth": "bearer-redacted",
        "durability": "synchronous_commit=on (server default per OQ-11; verify target config)",
        "commit": os.environ.get("OPENENGAGE_BENCH_COMMIT", "unknown"),
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    (out_dir / "config.json").write_text(json.dumps(manifest, indent=2) + "\n")
    (out_dir / "environment.txt").write_text(
        f"host={platform.node()}\nplatform={platform.platform()}\n"
        f"python={sys.version.split()[0]}\n"
    )

    # Health precheck: loud failure if target is not ready.
    try:
        status, _, _ = http_request("GET", f"{base_url}/up")
    except Exception as error:
        (out_dir / "failure.json").write_text(
            json.dumps({"error": f"target_unreachable: {error}"}, indent=2) + "\n"
        )
        print(f"PERF-001 target unhealthy: {error}", file=sys.stderr)
        return 2
    if status != 200:
        (out_dir / "failure.json").write_text(
            json.dumps({"error": f"readiness_status_{status}"}, indent=2) + "\n"
        )
        print(f"PERF-001 target unhealthy: /up status {status}", file=sys.stderr)
        return 2

    headers = {"authorization": f"Bearer {api_key}"} if api_key else {}
    raw_path = raw_dir / "results.jsonl"
    raw = raw_path.open("w")
    lock = threading.Lock()
    stop_at = time.time() + args.duration
    latencies = []
    lock = threading.Lock()
    counts = {"accepted": 0, "error": 0, "duplicate": 0, "invalid": 0}
    metrics_samples = []
    seq_lock = threading.Lock()
    seq = [0]

    def next_seq():
        with seq_lock:
            seq[0] += 1
            return seq[0]

    def ingest_worker(worker_id):
        rng = random.Random(20261201 + worker_id)
        mix = manifest["corpus_manifest"]["mix"]
        while time.time() < stop_at:
            roll = rng.random()
            if roll < mix["single_event"]:
                machine = make_event(rng, manifest["corpus_manifest"]["profiles"], next_seq())
                status, _, ms = http_request(
                    "POST", f"{base_url}/v1/ingest/events", machine, headers
                )
                kind = "accepted" if status in (200, 202) else "error"
            elif roll < mix["single_event"] + mix["batch_events"]:
                batch = [
                    make_event(rng, manifest["corpus_manifest"]["profiles"], next_seq())
                    for _ in range(rng.choice(manifest["corpus_manifest"]["batch_sizes"]))
                ]
                status, _, ms = http_request(
                    "POST", f"{base_url}/v1/ingest/batch", {"events": batch}, headers
                )
                kind = "accepted" if status in (200, 202) else "error"
            elif roll < mix["single_event"] + mix["batch_events"] + mix["duplicate_event"]:
                dup = make_event(
                    rng, manifest["corpus_manifest"]["profiles"], 1, duplicate=True
                )
                status, _, ms = http_request(
                    "POST", f"{base_url}/v1/ingest/events", dup, headers
                )
                kind = "duplicate" if status in (200, 202, 409) else "error"
            else:
                status, _, ms = http_request(
                    "POST", f"{base_url}/v1/ingest/events", {"bad": True}, headers
                )
                kind = "invalid" if status in (400, 422) else "error"
            with lock:
                counts[kind] += 1
                latencies.append(ms)
                raw.write(
                    json.dumps(
                        {"t": time.time(), "worker": worker_id, "kind": kind, "status": status, "ms": ms}
                    )
                    + "\n"
                )

    def reporting_worker(worker_id):
        rng = random.Random(9000 + worker_id)
        paths = ["/v1/analytics/event-volume?hours=24", "/v1/profiles?limit=50"]
        while time.time() < stop_at:
            path = rng.choice(paths)
            try:
                status, _, ms = http_request("GET", f"{base_url}{path}", None, headers, timeout=30.0)
            except Exception:
                status, ms = 0, 0.0
            with lock:
                raw.write(
                    json.dumps(
                        {"t": time.time(), "kind": "reporting", "path": path, "status": status, "ms": ms}
                    )
                    + "\n"
                )

    threads = [
        threading.Thread(target=ingest_worker, args=(i,), daemon=True)
        for i in range(args.concurrency)
    ] + [
        threading.Thread(target=reporting_worker, args=(i,), daemon=True)
        for i in range(args.reporting_concurrency)
    ]
    started = time.time()
    for thread in threads:
        thread.start()
    while time.time() < stop_at:
        metrics_samples.append({"t": time.time(), "metrics": scrape_metrics(base_url)})
        time.sleep(args.interval)
    for thread in threads:
        thread.join()
    metrics_samples.append({"t": time.time(), "metrics": scrape_metrics(base_url)})
    raw.close()
    with lock:
        accepted = counts["accepted"]
        summary = {
            "label": "Measured (this goal)",
            "run_id": args.run_id,
            "duration_s": round(time.time() - started, 3),
            "requests": dict(counts),
            "accepted_per_s": accepted / max(0.001, time.time() - started),
            "latency_ms": {
                "p50": percentile(latencies, 50),
                "p95": percentile(latencies, 95),
                "p99": percentile(latencies, 99),
                "count": len(latencies),
            },
            "correctness": {
                "invalid_rejected": counts["invalid"] > 0 or args.duration == 0,
                "duplicate_handled": counts["duplicate"] > 0 or args.duration == 0,
                "no_server_errors": counts["error"] == 0,
            },
            "metrics_samples": len(metrics_samples),
            "limitations": [
                "single local target; client and server share host",
                "synthetic payloads only (no PII)",
                "WAL/DB bytes per event require accompanying PG stats capture (manual/psql) in this revision",
                "reporting latency sampled inside raw results, not asserted as SLO",
            ],
        }
    (raw_dir / "metrics_samples.json").write_text(json.dumps(metrics_samples, indent=2) + "\n")
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    readme = out_dir / "README.md"
    readme.write_text(
        "# PERF-001 run " + args.run_id + "\n\n"
        "Label: Measured (this goal). Synthetic local HTTP run; see summary.json/config.json\n"
        "and raw/results.jsonl + raw/metrics_samples.json. Limitations are listed in summary.json.\n"
    )
    print(json.dumps(summary, indent=2))
    if not summary["correctness"]["no_server_errors"]:
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
