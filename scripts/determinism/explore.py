#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Explore simulated Scylla clusters: run scylla_cluster.py over and over
with random seeds, chaos levels, cluster sizes, workloads and fault plans
(network faults, crashes, fault points), and keep the runs that fail.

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
        --work-dir /tmp/explore --runs 50
"""

import argparse
import json
import os
import pathlib
import random
import re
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
        # Network faults, crashes and fault points: at least one kind.
        while True:
            partition, reset, crash = (rng.choice([0, 0.1, 0.2, 0.4]), rng.choice([0, 0.1, 0.3]),
                                       rng.choice([0, 0.05, 0.15, 0.3]))
            points = args.fault_points and rng.random() < 0.5
            if partition or reset or crash or points:
                break
        plan = [
            f"interval_ms={rng.choice([500, 1000, 2000, 5000])}",
            f"partition={partition}",
            "partition_min_ms=100",
            f"partition_max_ms={rng.choice([1000, 5000, 20000])}",
            f"reset={reset}",
            f"crash={crash}",
            "down_min_ms=200",
            f"down_max_ms={rng.choice([2000, 10000, 30000])}",
        ]
        if points:
            plan += ["faults=default", f"fault_probability={rng.choice([0.005, 0.02, 0.05, 0.1])}"]
        if rng.random() < 0.25:
            plan += [f"disk_error={rng.choice([0.0001, 0.001])}"]
        if rng.random() < 0.15:
            plan += [f"disk_full={rng.choice([0.0001, 0.001])}"]
        if rng.random() < 0.3:
            plan += [f"clock_skew_ms={rng.choice([10, 100, 1000])}"]
        cfg["nemesis"] = ",".join(plan)
    cfg["workload"] = rng.choice(["write", "register"])
    # Long enough for several nemesis ticks: the nemesis starts with the client.
    cfg["client_seconds"] = rng.choice([30, 60, 120]) if "nemesis" in cfg else rng.choice([0, 30])
    if cfg["workload"] == "register":
        cfg["consistency"] = rng.choice(["quorum", "quorum", "lwt", "strong"])
    if cfg["client_seconds"]:
        # Topology changes during the workload.
        if nodes >= 4 and rng.random() < 0.3:
            cfg["decommission_at"] = rng.choice([5, 15, cfg["client_seconds"] // 2])
        if rng.random() < 0.3:
            cfg["joiners"] = 1
            cfg["join_at"] = rng.choice([5, 15, 30])
    return cfg


def count_nemesis_events(run_dir):
    """Faults the nemesis struck in a run, by kind (from the nodes' logs)."""
    kinds = {"cut off": "partitions", "will crash": "crashes", "resetting": "resets", "fault point": "points", "disk": "disk"}
    counts = dict.fromkeys(kinds.values(), 0)
    for out in run_dir.glob("node-*/output.txt"):
        for line in out.read_text(errors="replace").splitlines():
            if "nemesis:" in line:
                for key, kind in kinds.items():
                    if key in line:
                        counts[kind] += 1
    return counts


# A log line's template: the message with numbers, ids and addresses
# taken out, so that one code path gives one template.
LOG_PREFIX = re.compile(r"^(TRACE|DEBUG|INFO|WARN|ERROR)\s+\S+ \S+ \[shard \d+:?\s*\w*\] (\S+) - ")
LOG_VARIABLE = re.compile(r"[0-9a-f]{8}-[0-9a-f-]{27}|0x[0-9a-f]+|\b(?=[0-9a-f]*\d)[0-9a-f]{6,}\b|-[0-9a-f]{32}\b"
                          r"|\d+(\.\d+)*|\{[^{}]*\}|\[[^\[\]]*\]")


def log_templates(run_dir):
    """The set of log templates of a run's server nodes: the feedback that
    guides the exploration, as coverage would (but without instrumenting
    the build)."""
    templates = set()
    for out in run_dir.glob("node-*/output.txt"):
        for line in out.read_text(errors="replace").splitlines():
            m = LOG_PREFIX.match(line)
            if m:
                templates.add(f"{m.group(1)} {m.group(2)} {LOG_VARIABLE.sub('#', line[m.end():])[:200]}")
    return templates


def mutate(parent, rng, args):
    """A configuration near a corpus entry: a new seed and one setting
    drawn afresh."""
    fresh = random_config(rng, args)
    child = dict(parent)
    child["seed"] = fresh["seed"]
    key = rng.choice([k for k in fresh if k != "seed"] + ["nemesis", "decommission_at", "joiners"])
    if key in fresh:
        child[key] = fresh[key]
        if key == "joiners":
            child["join_at"] = fresh["join_at"]
    else:
        child.pop(key, None)
        if key == "joiners":
            child.pop("join_at", None)
    # Keep it coherent.
    if child["workload"] != "register":
        child.pop("consistency", None)
    elif "consistency" not in child:
        child["consistency"] = "quorum"
    if child["nodes"] < 4 or not child["client_seconds"]:
        child.pop("decommission_at", None)
    if not child["client_seconds"]:
        child.pop("joiners", None)
        child.pop("join_at", None)
    for k in ("parent",):
        child.pop(k, None)
    child["parent"] = parent["seed"]
    return child


def classify(run_dir):
    manifest = json.loads((run_dir / "cluster.json").read_text())
    codes = manifest.get("exit", [])
    client = (run_dir / f"node-{len(codes) - 1}" / "output.txt").read_text(errors="replace") if codes else ""
    if "DATA LOSS" in client:
        return "data-loss", manifest
    if "STALE READ" in client:
        return "stale-read", manifest
    m = re.search(r"Register: (\d+) writes acknowledged", client)
    if m and int(m.group(1)) < 100 and manifest.get("failed") is None:
        # Faults left the workload (almost) nothing acknowledged to check.
        return "inconclusive", manifest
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
    parser.add_argument("--no-fault-points", dest="fault_points", action="store_false",
                        help="no fault points in the fault plans (for a build without them: configure.py"
                             " --deterministic, or dev and debug builds have them)")
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--no-guided", dest="guided", action="store_false",
                        help="only random configurations; by default half of the runs mutate a configuration"
                             " whose run logged messages no run had logged before")
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir).resolve()
    work.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.rng_seed)
    results = work / "results.jsonl"
    # The feedback, kept across invocations on the same work dir.
    templates_file = work / "templates.txt"
    corpus_file = work / "corpus.jsonl"
    seen = set(templates_file.read_text().splitlines()) if templates_file.exists() else set()
    corpus = [json.loads(line) for line in corpus_file.read_text().splitlines()] if corpus_file.exists() else []
    for n in range(args.runs):
        if args.guided and corpus and rng.random() < 0.5:
            cfg = mutate(rng.choice(corpus), rng, args)
        else:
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
        if cfg.get("consistency") in ("lwt", "strong"):
            cmd += [f"--{cfg['consistency']}"]
        if "decommission_at" in cfg:
            cmd += ["--decommission-at", str(cfg["decommission_at"])]
        if "joiners" in cfg:
            cmd += ["--joiners", str(cfg["joiners"]), "--join-at", str(cfg["join_at"])]
        t0 = time.monotonic()
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        elapsed = time.monotonic() - t0
        verdict, manifest = classify(run_dir)
        faults = count_nemesis_events(run_dir)
        new = log_templates(run_dir) - seen
        if new:
            seen |= new
            with open(templates_file, "a") as f:
                f.write("".join(t + "\n" for t in sorted(new)))
            if seen != new:  # not the very first run
                corpus.append(cfg)
                with open(corpus_file, "a") as f:
                    f.write(json.dumps(cfg) + "\n")
        entry = dict(cfg, verdict=verdict, exit=manifest.get("exit"), restarts=manifest.get("restarts"),
                     faults=faults, new_templates=len(new), seconds=round(elapsed, 1), run_dir=str(run_dir))
        if verdict not in ("ok", "inconclusive"):
            rp = subprocess.run([sys.executable, str(HERE / "conductor.py"), "--replay", str(run_dir),
                                 "--timeout", str(args.timeout)], capture_output=True, text=True)
            entry["replay"] = rp.stdout.strip().splitlines()[-1] if rp.stdout.strip() else rp.stderr.strip()[-200:]
        else:
            shutil.rmtree(run_dir, ignore_errors=True)
        with open(results, "a") as f:
            f.write(json.dumps(entry) + "\n")
        print(f"[{n + 1}/{args.runs}] {verdict} seed={cfg['seed']} nodes={cfg['nodes']} chaos={cfg['chaos']}"
              f" nemesis={'yes' if 'nemesis' in cfg else 'no'} {cfg['workload']}/{cfg.get('consistency', 'quorum')}"
              f"{' decommission' if 'decommission_at' in cfg else ''}{' join' if 'joiners' in cfg else ''}"
              f" faults={sum(faults.values())} new={len(new)} restarts={manifest.get('restarts')} {elapsed:.0f}s {entry.get('replay', '')}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
