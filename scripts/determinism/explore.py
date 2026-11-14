#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Explore simulated Scylla clusters: run scylla_cluster.py over and over
with random seeds, chaos levels, cluster sizes, nemesis rates and error
injections, and keep the runs that fail.

Every run is deterministic, so a failure is a reproducer: it is replayed
right away (conductor.py --replay) to confirm, and its run directory is
kept.  Passing runs are deleted.  One line of JSON per run goes to
<work dir>/results.jsonl.

A run fails when a node exits with an error (an abort, an assertion), the
client finds acknowledged data missing (DATA LOSS) or a read returning an
older value than the last acknowledged write (STALE READ), or the cluster
does not finish in time.

Example:

    scripts/determinism/explore.py --scylla build/dev/scylla \\
        --work-dir /tmp/explore --runs 50 --injections
"""

import argparse
import json
import os
import pathlib
import random
import shutil
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent


def random_config(rng, args):
    nodes = rng.choice([3, 3, 4, 5])
    cfg = {
        "seed": rng.randrange(1 << 31),
        "chaos": rng.choice([0, 0.25, 0.5, 0.5, 1]),
        "nodes": nodes,
    }
    if rng.random() < args.nemesis_share:
        while True:
            partition, reset, crash = (rng.choice([0, 0.1, 0.2, 0.4]), rng.choice([0, 0.1, 0.3]),
                                       rng.choice([0, 0.05, 0.15, 0.3]))
            if partition or reset or crash:
                break
        cfg["nemesis"] = ",".join([
            f"interval_ms={rng.choice([500, 1000, 2000, 5000])}",
            f"partition={partition}",
            "partition_min_ms=100",
            f"partition_max_ms={rng.choice([1000, 5000, 20000])}",
            f"reset={reset}",
            f"crash={crash}",
            "down_min_ms=200",
            f"down_max_ms={rng.choice([2000, 10000, 30000])}",
        ])
    cfg["workload"] = rng.choice(["write", "register"])
    # Long enough for several nemesis ticks: the nemesis starts with the client.
    cfg["client_seconds"] = rng.choice([30, 60, 120]) if "nemesis" in cfg else rng.choice([0, 30])
    if args.injections and rng.random() < 0.7:
        cfg["injections"] = "default"
        cfg["injection_probability"] = rng.choice([0.005, 0.02, 0.05, 0.1])
    return cfg


def count_nemesis_events(run_dir):
    """Faults the nemesis struck in a run, by kind (from the nodes' logs)."""
    kinds = {"cut off": "partitions", "will crash": "crashes", "resetting": "resets"}
    counts = dict.fromkeys(kinds.values(), 0)
    for out in run_dir.glob("node-*/output.txt"):
        for line in out.read_text(errors="replace").splitlines():
            if "nemesis:" in line:
                for key, kind in kinds.items():
                    if key in line:
                        counts[kind] += 1
    return counts


def classify(run_dir):
    manifest = json.loads((run_dir / "cluster.json").read_text())
    codes = manifest.get("exit", [])
    client = (run_dir / f"node-{len(codes) - 1}" / "output.txt").read_text(errors="replace") if codes else ""
    if "DATA LOSS" in client:
        return "data-loss", manifest
    if "STALE READ" in client:
        return "stale-read", manifest
    if any(c == "timeout" for c in codes):
        return "hang", manifest
    if manifest.get("failed") is not None:
        return "failed", manifest
    return "ok", manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scylla", required=True)
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--rng-seed", type=int, default=None, help="seed of the choice of configurations")
    parser.add_argument("--nemesis-share", type=float, default=0.8, help="share of runs with a nemesis")
    parser.add_argument("--injections", action="store_true", help="enable error injections in some runs"
                        " (needs a dev or debug build)")
    parser.add_argument("--timeout", type=float, default=3600)
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir).resolve()
    work.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.rng_seed)
    results = work / "results.jsonl"
    for n in range(args.runs):
        cfg = random_config(rng, args)
        # Same-length names: paths change allocation sizes, so a replay
        # must run where the run did (see conductor.py).
        run_dir = work / f"run-{cfg['seed']:010d}"
        shutil.rmtree(run_dir, ignore_errors=True)
        cmd = [sys.executable, str(HERE / "scylla_cluster.py"), "--scylla", args.scylla, "--nodes", str(cfg["nodes"]),
               "--seed", str(cfg["seed"]), "--chaos", str(cfg["chaos"]), "--run-dir", str(run_dir),
               "--timeout", str(args.timeout)]
        if "nemesis" in cfg:
            cmd += ["--nemesis", cfg["nemesis"]]
        cmd += ["--client-workload", cfg["workload"]]
        if cfg["client_seconds"]:
            cmd += ["--client-seconds", str(cfg["client_seconds"])]
        if "injections" in cfg:
            cmd += ["--injections", cfg["injections"], "--injection-probability", str(cfg["injection_probability"])]
        t0 = time.monotonic()
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        elapsed = time.monotonic() - t0
        verdict, manifest = classify(run_dir)
        faults = count_nemesis_events(run_dir)
        entry = dict(cfg, verdict=verdict, exit=manifest.get("exit"), restarts=manifest.get("restarts"),
                     faults=faults, seconds=round(elapsed, 1), run_dir=str(run_dir))
        if verdict != "ok":
            rp = subprocess.run([sys.executable, str(HERE / "conductor.py"), "--replay", str(run_dir),
                                 "--timeout", str(args.timeout)], capture_output=True, text=True)
            entry["replay"] = rp.stdout.strip().splitlines()[-1] if rp.stdout.strip() else rp.stderr.strip()[-200:]
        else:
            shutil.rmtree(run_dir, ignore_errors=True)
        with open(results, "a") as f:
            f.write(json.dumps(entry) + "\n")
        print(f"[{n + 1}/{args.runs}] {verdict} seed={cfg['seed']} nodes={cfg['nodes']} chaos={cfg['chaos']}"
              f" nemesis={'yes' if 'nemesis' in cfg else 'no'} injections={cfg.get('injection_probability', 0)}"
              f" faults={sum(faults.values())} restarts={manifest.get('restarts')} {elapsed:.0f}s {entry.get('replay', '')}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
