#!/usr/bin/env python3
"""Flatten the raw per-cell JSON reports into one tidy CSV.

Every field the analysis needs is carried through, including the fields that
record whether a cell actually completed under bounded shutdown and whether the
backlog reconciled. Nothing is dropped silently: a cell whose status is not
accepted is still written, so a failure stays visible in the table instead of
disappearing from it.

Usage:
    python3 aggregate_results.py --raw-dir results/raw --out results/runs_measured.csv
"""

import argparse
import csv
import glob
import json
import os
import re
import sys

FNAME = re.compile(r"^rep(\d+)_([a-z0-9\-]+)_(steady|contention|backlog)\.json$")

FIELDS = [
    "rep", "config", "engine", "sync_mode", "workload",
    "producers", "workers", "seed_count", "seed_elapsed_sec",
    "warmup_sec", "duration_sec", "actual_elapsed_sec",
    "stop_reason", "shutdown_bounded", "shutdown_wait_ms", "op_timeouts",
    "enqueue_ok", "enqueue_err", "enqueue_rps",
    "enqueue_p50_ms", "enqueue_p95_ms", "enqueue_p99_ms", "enqueue_max_ms",
    "dequeue_ok", "dequeue_err", "dequeue_empty", "dequeue_rps",
    "dequeue_p50_ms", "dequeue_p95_ms", "dequeue_p99_ms", "dequeue_max_ms",
    "total_ops_ok", "total_ops_err", "total_rps",
    "parity_ok", "status", "error",
    "harness_version", "git_sha", "runner", "timestamp",
    "backlog_seeded", "backlog_engine_processed", "backlog_ready_left",
    "backlog_claimed_left", "backlog_retained", "backlog_drained",
    "backlog_reconciled",
    "warmup_enqueue_ok", "warmup_dequeue_ok",
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default="results/raw")
    ap.add_argument("--out", default="results/runs_measured.csv")
    args = ap.parse_args()

    rows = []
    for path in sorted(glob.glob(os.path.join(args.raw_dir, "*.json"))):
        base = os.path.basename(path)
        m = FNAME.match(base)
        if not m:
            print("skipping unrecognised file: %s" % base, file=sys.stderr)
            continue
        with open(path) as fh:
            d = json.load(fh)
        rep, config, workload = int(m.group(1)), m.group(2), m.group(3)
        rec = d.get("backlog_reconcile") or {}
        warm = d.get("warmup") or {}
        row = {
            "rep": rep,
            "config": config,
            "workload": workload,
            "backlog_seeded": rec.get("seeded_ready_after_seed"),
            "backlog_engine_processed": rec.get("engine_processed"),
            "backlog_ready_left": rec.get("engine_ready_left"),
            "backlog_claimed_left": rec.get("engine_claimed_left"),
            "backlog_retained": rec.get("engine_retained"),
            "backlog_drained": rec.get("drained"),
            "backlog_reconciled": rec.get("reconciled"),
            "warmup_enqueue_ok": warm.get("enqueue_ok"),
            "warmup_dequeue_ok": warm.get("dequeue_ok"),
        }
        for field in FIELDS:
            if field in row:
                continue
            row[field] = d.get(field)
        rows.append(row)

    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        w.writeheader()
        for row in rows:
            w.writerow({k: row.get(k) for k in FIELDS})

    print("wrote %d rows to %s" % (len(rows), args.out))
    by_cfg = {}
    for row in rows:
        by_cfg.setdefault(row["config"], 0)
        by_cfg[row["config"]] += 1
    for cfg in sorted(by_cfg):
        print("  %-16s %d cell(s)" % (cfg, by_cfg[cfg]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
