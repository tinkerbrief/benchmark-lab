#!/usr/bin/env python3
"""Validate the raw benchmark matrix before it is accepted as evidence.

The pre-fix workflow aggregated whatever JSON files happened to exist and
called the result a benchmark. This validator refuses to accept a partial,
duplicated or self-inconsistent matrix: it checks that exactly the expected
number of unique (repetition, configuration, workload) cells are present, that
each cell's own accounting balances, and that the harness reported bounded
shutdown and passing parity.

Exit status is 0 only when every check passes.

Usage:
    python3 validate_matrix.py --raw-dir results/raw --expect 36 --out results/matrix_validation.json
"""

import argparse
import glob
import json
import math
import os
import re
import sys

FNAME = re.compile(r"^rep(\d+)_([a-z0-9\-]+)_(steady|contention|backlog)\.json$")

# producers, workers as the approved protocol defines them
WORKLOAD_PROFILE = {
    "steady": (16, 16),
    "contention": (4, 32),
    "backlog": (0, 16),
}

# Fields that must be present and numerically sane in every cell.
NUMERIC_FIELDS = [
    "producers", "workers", "seed_count", "warmup_sec", "duration_sec",
    "actual_elapsed_sec", "enqueue_ok", "enqueue_err", "enqueue_rps",
    "enqueue_p50_ms", "enqueue_p95_ms", "enqueue_p99_ms", "enqueue_max_ms",
    "dequeue_ok", "dequeue_err", "dequeue_empty", "dequeue_rps",
    "dequeue_p50_ms", "dequeue_p95_ms", "dequeue_p99_ms", "dequeue_max_ms",
    "total_ops_ok", "total_ops_err", "total_rps",
]

ACCEPTED_STATUS = {"ok", "ok_with_errors"}

# A cell's file name encodes its configuration, and the configuration fixes the
# engine and the durability setting. Checking the content against the name
# catches a mislabelled or hand-copied cell before it reaches the analysis.
CONFIG_EXPECTED = {
    "redis-everysec": ("redis", "everysec"),
    "redis-always": ("redis", "always"),
    "pg-sync-on": ("postgres", "on"),
    "pg-sync-off": ("postgres", "off"),
}


def fail(checks, name, detail):
    checks.append({"name": name, "passed": False, "detail": detail})


def ok(checks, name, detail):
    checks.append({"name": name, "passed": True, "detail": detail})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default="results/raw")
    ap.add_argument("--expect", type=int, required=True,
                    help="exact number of unique measurement cells required")
    ap.add_argument("--configs", default="redis-everysec,redis-always,pg-sync-on,pg-sync-off")
    ap.add_argument("--workloads", default="steady,contention,backlog")
    ap.add_argument("--reps", type=int, default=1, help="number of distinct repetitions expected")
    ap.add_argument("--out", default="results/matrix_validation.json")
    args = ap.parse_args()

    want_configs = [c for c in args.configs.split(",") if c]
    want_workloads = [w for w in args.workloads.split(",") if w]
    checks = []
    cells = []
    problems = []

    paths = sorted(glob.glob(os.path.join(args.raw_dir, "*.json")))
    if not paths:
        fail(checks, "raw_files_present", "no JSON files found under %s" % args.raw_dir)
        return report(checks, cells, problems, args)

    dupes = {}
    for path in paths:
        base = os.path.basename(path)
        m = FNAME.match(base)
        if not m:
            problems.append("%s: filename does not match rep< N>_<config>_<workload>.json" % base)
            continue
        rep, config, workload = int(m.group(1)), m.group(2), m.group(3)
        try:
            with open(path) as fh:
                doc = json.load(fh)
        except Exception as exc:  # noqa: BLE001 - report, do not crash
            problems.append("%s: unparseable JSON (%s)" % (base, exc))
            continue
        key = (rep, config, workload)
        dupes.setdefault(key, []).append(base)
        profile = WORKLOAD_PROFILE[workload]
        cells.append({"file": base, "rep": rep, "config": config, "workload": workload,
                      "doc": doc, "_producers": profile[0], "_workers": profile[1]})

    # 1. exact expected number of cells
    if len(cells) == args.expect:
        ok(checks, "expected_cell_count", "%d cells, expected %d" % (len(cells), args.expect))
    else:
        fail(checks, "expected_cell_count", "%d cells, expected %d" % (len(cells), args.expect))

    # 2. no duplicate or missing (rep, config, workload)
    duplicated = {k: v for k, v in dupes.items() if len(v) > 1}
    if duplicated:
        fail(checks, "unique_cells", "duplicated cells: %s" % sorted(duplicated))
    else:
        ok(checks, "unique_cells", "%d distinct (rep, config, workload) cells, no duplicates" % len(dupes))

    want_grid = {(r, c, w)
                 for r in range(1, args.reps + 1)
                 for c in want_configs
                 for w in want_workloads}
    missing = sorted(want_grid - set(dupes))
    extra = sorted(set(dupes) - want_grid)
    if missing or extra:
        fail(checks, "complete_design_grid",
             "missing=%s unexpected=%s" % (missing, extra))
    else:
        ok(checks, "complete_design_grid",
           "%d repetitions x %d configurations x %d workloads, all present"
           % (args.reps, len(want_configs), len(want_workloads)))

    # 3. every cell is internally consistent and self-describing
    bad = []
    for cell in cells:
        d = cell["doc"]
        b = cell["file"]
        for field in NUMERIC_FIELDS:
            if field not in d:
                bad.append("%s: missing %s" % (b, field))
                continue
            v = d[field]
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                bad.append("%s: %s is not numeric (%r)" % (b, field, v))
            elif math.isnan(v) or math.isinf(v):
                bad.append("%s: %s is not finite" % (b, field))
        if d.get("status") not in ACCEPTED_STATUS:
            bad.append("%s: status=%r error=%r" % (b, d.get("status"), d.get("error")))
        if d.get("parity_ok") is not True:
            bad.append("%s: parity_ok=%r" % (b, d.get("parity_ok")))
        if d.get("shutdown_bounded") is not True:
            bad.append("%s: shutdown_bounded=%r" % (b, d.get("shutdown_bounded")))
        if d.get("stop_reason") in (None, "", "parent_cancelled"):
            bad.append("%s: stop_reason=%r" % (b, d.get("stop_reason")))
    if bad:
        fail(checks, "cell_integrity", "; ".join(bad[:12]) + (" ..." if len(bad) > 12 else ""))
    else:
        ok(checks, "cell_integrity",
           "%d cells: numeric fields finite, parity ok, shutdown bounded, status accepted" % len(cells))

    # 4. counters must add up inside each cell
    bad = []
    for cell in cells:
        d, b = cell["doc"], cell["file"]
        if d.get("total_ops_ok") != d.get("enqueue_ok", 0) + d.get("dequeue_ok", 0):
            bad.append("%s: total_ops_ok != enqueue_ok + dequeue_ok" % b)
        if d.get("total_ops_err") != d.get("enqueue_err", 0) + d.get("dequeue_err", 0):
            bad.append("%s: total_ops_err != enqueue_err + dequeue_err" % b)
    if bad:
        fail(checks, "counter_accounting", "; ".join(bad[:12]))
    else:
        ok(checks, "counter_accounting", "total_ops_ok/err equal the sum of their parts in every cell")

    # 5. backlog cells must reconcile seeded jobs against processed + outstanding
    bad = []
    backlog_cells = 0
    for cell in cells:
        if cell["workload"] != "backlog":
            continue
        backlog_cells += 1
        d, b = cell["doc"], cell["file"]
        rec = d.get("backlog_reconcile")
        if not rec:
            bad.append("%s: no backlog_reconcile block" % b)
            continue
        lhs = rec.get("seeded_ready_after_seed", 0)
        rhs = (rec.get("engine_processed", 0)
               + rec.get("engine_ready_left", 0)
               + rec.get("engine_claimed_left", 0))
        if lhs != rhs:
            bad.append("%s: seeded=%d != processed+ready+claimed=%d" % (b, lhs, rhs))
        if rec.get("reconciled") is not True:
            bad.append("%s: reconciled=%r" % (b, rec.get("reconciled")))
        if rec.get("processed_observed") != rec.get("engine_processed"):
            bad.append("%s: observed=%r engine=%r" % (b, rec.get("processed_observed"),
                                                      rec.get("engine_processed")))
        # The harness's own count must equal the engine's processed count. A
        # shortfall against the seed is NOT a failure: a slow configuration is
        # allowed to still be draining when its window closes, and that is
        # reported through `drained` rather than hidden.
        if d.get("dequeue_ok") != rec.get("processed_observed"):
            bad.append("%s: dequeue_ok=%r but processed_observed=%r"
                       % (b, d.get("dequeue_ok"), rec.get("processed_observed")))
        if rec.get("drained") and (rec.get("engine_ready_left") or rec.get("engine_claimed_left")):
            bad.append("%s: drained=true but ready_left=%r claimed_left=%r"
                       % (b, rec.get("engine_ready_left"), rec.get("engine_claimed_left")))
    if bad:
        fail(checks, "backlog_reconciliation", "; ".join(bad[:12]))
    elif backlog_cells:
        drained = sum(1 for c in cells
                      if c["workload"] == "backlog"
                      and (c["doc"].get("backlog_reconcile") or {}).get("drained"))
        ok(checks, "backlog_reconciliation",
           "%d backlog cells: seeded jobs fully accounted for as processed or outstanding "
           "(%d drained inside the window)" % (backlog_cells, drained))
    else:
        fail(checks, "backlog_reconciliation", "no backlog cells found")

    # 6. the file name, the content and the configuration must agree
    bad = []
    for cell in cells:
        d, b = cell["doc"], cell["file"]
        if d.get("workload") != cell["workload"]:
            bad.append("%s: name says workload=%s, content says %r"
                       % (b, cell["workload"], d.get("workload")))
        want = CONFIG_EXPECTED.get(cell["config"])
        if want and (d.get("engine"), d.get("sync_mode")) != want:
            bad.append("%s: config %s expects engine/sync=%s but content says %r/%r"
                       % (b, cell["config"], want, d.get("engine"), d.get("sync_mode")))
        if d.get("producers") != cell["_producers"] or d.get("workers") != cell["_workers"]:
            bad.append("%s: parameters do not match the workload profile" % b)
    if bad:
        fail(checks, "name_content_agreement", "; ".join(bad[:12]))
    else:
        ok(checks, "name_content_agreement",
           "every file name agrees with its content's workload, engine, sync mode and shape")

    # 7. forward progress: a cell that processes nothing is not a measurement
    dead = [c["file"] for c in cells
            if c["workload"] != "backlog" and c["doc"].get("dequeue_ok", 0) <= 0]
    if dead:
        fail(checks, "forward_progress", "cells with no dequeues: %s" % dead[:8])
    else:
        ok(checks, "forward_progress", "every steady/contention cell dequeued at least one job")

    return report(checks, cells, problems, args)


def report(checks, cells, problems, args):
    passed = all(c["passed"] for c in checks) and not problems
    out = {
        "validator": "validate_matrix.py",
        "expected_cells": args.expect,
        "cells_found": len(cells),
        "passed": passed,
        "checks": checks,
        "problems": problems,
    }
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as fh:
        json.dump(out, fh, indent=2)

    print("matrix validation: %s (%d/%d checks, %d problem file(s))" % (
        "PASS" if passed else "FAIL",
        sum(1 for c in checks if c["passed"]), len(checks), len(problems)))
    for c in checks:
        print("  [%s] %-26s %s" % ("PASS" if c["passed"] else "FAIL", c["name"], c["detail"]))
    for p in problems:
        print("  [PROBLEM] %s" % p)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
