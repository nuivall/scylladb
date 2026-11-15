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
import array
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
            plan += [f"disk_error={rng.choice([0.02, 0.05, 0.1])}"]
        if rng.random() < 0.15:
            plan += [f"disk_full={rng.choice([0.02, 0.05, 0.1])}"]
        if rng.random() < 0.3:
            plan += [f"clock_skew_ms={rng.choice([10, 100, 1000])}"]
        cfg["nemesis"] = ",".join(plan)
    # Mostly realistic traffic (see mixed_workload in perf_cql_raw.cc).
    cfg["workload"] = rng.choice(["mixed", "mixed", "mixed", "register", "write"])
    # Long enough for several nemesis ticks: the nemesis starts with the client.
    cfg["client_seconds"] = rng.choice([30, 60, 120]) if "nemesis" in cfg else rng.choice([0, 30])
    if cfg["workload"] in ("register", "mixed"):
        cfg["consistency"] = rng.choice(["quorum", "quorum", "lwt", "strong"])
    if cfg["client_seconds"]:
        # Topology changes during the workload.
        if nodes >= 4 and rng.random() < 0.3:
            cfg["decommission_at"] = rng.choice([5, 15, cfg["client_seconds"] // 2])
        if rng.random() < 0.3:
            cfg["joiners"] = 1
            cfg["join_at"] = rng.choice([5, 15, 30])
    cfg["tablets"] = rng.random() < 0.5
    # One rack (all replicas share it), or one rack per node of the first three.
    cfg["racks"] = rng.choice([1, 1, 3])
    if cfg.get("consistency") == "lwt" and ("decommission_at" in cfg or "joiners" in cfg):
        # LWT on vnodes is not linearizable across topology changes, and
        # will not be: Paxos state is not streamed (scylladb/scylladb#5251,
        # closed as not planned; tablets migrate it).
        cfg["tablets"] = True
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


def run_coverage(run_dir):
    """The edge coverage of a run: {edge index: AFL hit-count bucket bits},
    merged over its nodes and their incarnations (see write_coverage() in
    seastar/src/core/sim.cc; needs a build configured with --sim-coverage)."""
    edges = {}
    for path in run_dir.glob("node-*.cov"):
        data = path.read_bytes()
        for off in range(0, len(data) - 4, 5):
            index = int.from_bytes(data[off:off + 4], "little")
            edges[index] = edges.get(index, 0) | data[off + 4]
    return edges


class Virgin:
    """The edges and hit-count buckets all runs so far reached, as AFL's
    virgin map, and how many runs reached each edge."""

    # A new hit-count bucket counts only on an edge this few runs reached:
    # on the others, nearly every run differs somewhere.
    RARE = 2

    def __init__(self, path, scylla):
        self.path = path
        self.hits_path = path.with_suffix(".hits")
        self.build = path.with_suffix(".build")
        # Edge indexes are those of one binary.
        build = str(pathlib.Path(scylla).resolve().stat().st_mtime_ns)
        same = self.build.exists() and self.build.read_text() == build
        self.bits = bytearray(path.read_bytes()) if same and path.exists() else bytearray()
        self.hits = array.array("I")
        if same and self.hits_path.exists():
            self.hits.frombytes(self.hits_path.read_bytes())
        self.build.write_text(build)

    def merge(self, edges):
        """Adds a run's coverage.  Returns the edges no run reached before,
        and how many new buckets it reached on rare edges."""
        if edges:
            top = max(edges) + 1
            if len(self.bits) < top:
                self.bits.extend(bytes(top - len(self.bits)))
            if len(self.hits) < top:
                self.hits.extend([0] * (top - len(self.hits)))
        new_edges = []
        rare_buckets = 0
        for index, bits in edges.items():
            old = self.bits[index]
            if not old:
                new_edges.append(index)
            elif bits & ~old and self.hits[index] <= self.RARE:
                rare_buckets += bin(bits & ~old).count("1")
            self.bits[index] = old | bits
            self.hits[index] += 1
        self.path.write_bytes(self.bits)
        self.hits_path.write_bytes(self.hits.tobytes())
        return new_edges, rare_buckets

    def rarity(self, covers):
        """How rare the rarest of these edges still is: the fewest runs that
        reached one of them."""
        return min((self.hits[e] for e in covers if e < len(self.hits)), default=1)


def pick_parent(corpus, virgin, rng):
    """A corpus entry to mutate, favouring those that first reached edges
    few runs have reached since (AFL favours the entries covering rare
    edges): the frontier of the exploration."""
    weights = [1.0 / virgin.rarity(c.get("covers", [])) for c in corpus]
    return rng.choices(corpus, weights=weights)[0]


def decision_counts(run_dir):
    """{node: {stream: decisions}} of the first incarnations' shard 0, from
    their repro files: where a mutation can override a decision."""
    counts = {}
    for path in run_dir.glob("node-*.0.repro"):
        node = int(path.name.split(".")[0].split("-")[1])
        for line in path.read_text().splitlines():
            f = line.split()
            if f[:2] == ["drawn", "0"]:
                counts.setdefault(node, {})[f[2]] = int(f[3])
    return counts


def mutate_decisions(parent, rng):
    """The run of a corpus entry with a few more of its decisions
    overridden, as AFL flips bits of an input: the same seed, so the run
    follows the parent's up to the first changed decision."""
    child = dict(parent)
    overrides = list(parent.get("overrides", []))
    nodes = parent["decisions"]
    for _ in range(rng.choice([1, 1, 2, 4])):
        node = rng.choice(sorted(nodes))
        stream = rng.choice(sorted(nodes[node]))
        index = rng.randrange(nodes[node][stream])
        overrides.append(f"{node}:0:{stream}:{index}:{rng.getrandbits(64):x}")
    child["overrides"] = overrides
    child["parent"] = parent["seed"]
    child.pop("decisions", None)
    child.pop("covers", None)
    return child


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
    if child["workload"] not in ("register", "mixed"):
        child.pop("consistency", None)
    elif "consistency" not in child:
        child["consistency"] = "quorum"
    if child["nodes"] < 4 or not child["client_seconds"]:
        child.pop("decommission_at", None)
    if child.get("consistency") == "lwt" and ("decommission_at" in child or "joiners" in child):
        child["tablets"] = True  # see random_config
    if not child["client_seconds"]:
        child.pop("joiners", None)
        child.pop("join_at", None)
    for k in ("parent", "decisions", "overrides", "covers"):
        child.pop(k, None)
    child["parent"] = parent["seed"]
    return child


# What the injected faults throw: storage I/O errors, and the fault
# points' exceptions (see DEFAULT_FAULT_POINTS in scylla_cluster.py).
INJECTED_ERROR = re.compile(r"storage_io_error|Input/output error|No space left|[Ii]nject|bad_alloc")


# Bugs already known (signature in a server log, verdict): a run that hits
# one is labelled known:<issue>, not reported as new.
KNOWN_BUGS = [
    (re.compile(r"sc_state_machine - couldn't find schema for table"), "known:sc-schema-version (SCYLLADB-6021, PR 32912)"),
]
# Stale reads of counters on tablets with more replicas than racks (rack
# counter ids, replica/table.cc): see findings, not reported upstream yet.
KNOWN_COUNTER = "known:counter-ids-by-rack"


def known_bug(run_dir, codes):
    for i in range(len(codes) - 1):
        text = (run_dir / f"node-{i}" / "output.txt").read_text(errors="replace")
        for pattern, label in KNOWN_BUGS:
            if pattern.search(text):
                return label
    return None


def classify(run_dir, cfg=None):
    manifest = json.loads((run_dir / "cluster.json").read_text())
    codes = manifest.get("exit", [])
    client = (run_dir / f"node-{len(codes) - 1}" / "output.txt").read_text(errors="replace") if codes else ""
    if (label := known_bug(run_dir, codes)):
        return label, manifest
    if "DATA LOSS" in client:
        return "data-loss", manifest
    if "STALE READ" in client:
        if re.search(r"STALE READ: table", client) is None:
            # Only counters: the known counter bug, when its conditions hold.
            if cfg and cfg.get("tablets") and cfg.get("racks", 1) < 3:
                return KNOWN_COUNTER, manifest
        return "stale-read", manifest
    m = re.search(r"Register: (\d+) writes acknowledged", client)
    if m and int(m.group(1)) < 100 and manifest.get("failed") is None:
        # Faults left the workload (almost) nothing acknowledged to check.
        return "inconclusive", manifest
    if any(c == "timeout" for c in codes):
        return "hang", manifest
    # A server killed by a signal crashed (an abort on an internal error or
    # an assertion, a segfault): a bug, whatever the faults.  One that
    # exited with an error code reacted to the faults (e.g. it cannot start
    # on a failing disk); the client's oracles judge the data.
    for i in range(len(codes) - 1):
        if isinstance(codes[i], int) and codes[i] < 0 and codes[i] != -9:
            lines = (run_dir / f"node-{i}" / "output.txt").read_text(errors="replace").splitlines()
            abort = next((k for k in range(len(lines) - 1, -1, -1) if lines[k].startswith("Aborting")), len(lines))
            context = "\n".join(lines[max(0, abort - 15):abort + 1])
            injected = any("nemesis: disk" in line or "nemesis: fault point" in line for line in lines)
            if not (injected and INJECTED_ERROR.search(context)):
                return "crash", manifest
    failed = manifest.get("failed")
    if failed is not None and failed < len(codes) - 1 and isinstance(codes[failed], int) and codes[failed] < 0:
        lines = (run_dir / f"node-{failed}" / "output.txt").read_text(errors="replace").splitlines()
        abort = next((k for k in range(len(lines) - 1, -1, -1) if lines[k].startswith("Aborting")), len(lines))
        context = "\n".join(lines[max(0, abort - 15):abort + 1])
        injected = any("nemesis: disk" in line or "nemesis: fault point" in line for line in lines)
        if injected and INJECTED_ERROR.search(context):
            # A deliberate abort on an injected error, e.g. the commit log
            # failing its sync at shutdown: Scylla stops rather than risk
            # its data.
            return "fault-abort", manifest
        return "crash", manifest
    if manifest.get("failed") is not None:
        isolated = any("Shutting down communications due to I/O errors" in
                       (run_dir / f"node-{i}" / "output.txt").read_text(errors="replace")
                       for i in range(len(codes) - 1))
        if isolated or any(isinstance(c, int) and c > 0 for c in codes[:-1]):
            # The client gave up with servers down: exited, or cut off
            # after an injected disk fault "until operator intervention".
            return "inconclusive", manifest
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
                             " whose run reached edges (or hit counts) no run had reached before (needs a build"
                             " configured with --sim-coverage)")
    parser.add_argument("--branch-share", type=float, default=0.3,
                        help="share of guided runs that re-run a corpus entry and branch it (CRIU) at a point of"
                             " its workload into several continuations")
    parser.add_argument("--branches-per-run", type=int, default=4)
    parser.add_argument("--replay-all", action="store_true",
                        help="replay every run and branch (not only failures), to measure reproducibility")
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir).resolve()
    work.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.rng_seed)
    results = work / "results.jsonl"
    # The feedback, kept across invocations on the same work dir.
    virgin = Virgin(work / "virgin.bin", args.scylla)
    corpus_file = work / "corpus.jsonl"
    corpus = [json.loads(line) for line in corpus_file.read_text().splitlines()] if corpus_file.exists() else []
    for n in range(args.runs):
        branching = None
        if args.guided and corpus and rng.random() < 0.6:
            parent = pick_parent(corpus, virgin, rng)
            r = rng.random()
            if r < args.branch_share and parent.get("client_seconds"):
                # The parent's run again, branched (CRIU) at a point of its
                # workload into several continuations: they share its prefix.
                cfg = {k: v for k, v in parent.items() if k not in ("decisions", "covers", "branch_at_ms", "branch_salt")}
                cfg["parent"] = parent["seed"]
                branching = 60_000 + rng.randrange(cfg["client_seconds"] * 1000)
            elif parent.get("decisions") and r < 0.75:
                # AFL-style decision flips.
                cfg = mutate_decisions(parent, rng)
            else:
                cfg = mutate(parent, rng, args)
            for k in ("branch_at_ms", "branch_salt"):
                cfg.pop(k, None)
        else:
            cfg = random_config(rng, args)
        # Same-length names: paths change allocation sizes, so a replay
        # must run where the run did (see conductor.py).  Mutants of one
        # seed get the run number.
        run_dir = work / f"run-{cfg['seed']:010d}-{n:05d}"
        for d in (run_dir, run_dir.with_name(run_dir.name + ".snap"), run_dir.with_name(run_dir.name + ".branches")):
            shutil.rmtree(d, ignore_errors=True)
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
        if cfg.get("tablets"):
            cmd += ["--tablets"]
        if cfg.get("racks", 1) > 1:
            cmd += ["--racks", str(cfg["racks"])]
        if cfg["workload"] == "mixed" and cfg.get("consistency") == "strong":
            # Known: schema changes under traffic abort SC replicas
            # (SCYLLADB-6021); look for other SC bugs meanwhile.
            cmd += ["--client-mix", "schema=0"]
        elif cfg["workload"] == "mixed" and cfg.get("tablets") and cfg.get("racks", 1) < 3:
            # Known: counters on tablets lose increments when a rack has
            # more than one replica (rack-based counter ids, see
            # replica/table.cc); do not let it drown everything else.
            cmd += ["--client-mix", "counter_write=0,counter_read=0"]
        if "decommission_at" in cfg:
            cmd += ["--decommission-at", str(cfg["decommission_at"])]
        if "joiners" in cfg:
            cmd += ["--joiners", str(cfg["joiners"]), "--join-at", str(cfg["join_at"])]
        for o in cfg.get("overrides", []):
            cmd += ["--override", o]
        if branching is not None:
            cmd += ["--branch-at-ms", str(branching), "--branches", str(args.branches_per_run)]
        t0 = time.monotonic()
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        elapsed = time.monotonic() - t0
        # The outcomes to judge: the run, or each of its branches.
        branches_dir = run_dir.with_name(run_dir.name + ".branches")
        outcomes = [(None, run_dir)]
        if branching is not None and branches_dir.exists():
            outcomes = [(int(d.name), d) for d in sorted(branches_dir.iterdir(), key=lambda d: int(d.name))]
        keep = False
        for salt, out_dir in outcomes:
            ocfg = dict(cfg, branch_at_ms=branching, branch_salt=salt) if salt is not None else cfg
            verdict, manifest = classify(out_dir, ocfg)
            faults = count_nemesis_events(out_dir)
            edges = run_coverage(out_dir)
            if not edges and args.guided and n == 0:
                print("no edge coverage: the build was not configured with --sim-coverage; runs are random")
            new_edges, rare_buckets = virgin.merge(edges)
            if new_edges or rare_buckets:
                # A sample of the edges it reached first, to tell later how
                # rare they still are.
                covers = new_edges[:: max(1, len(new_edges) // 64)][:64]
                entry_cfg = dict(ocfg, decisions=decision_counts(out_dir), covers=covers)
                corpus.append(entry_cfg)
                with open(corpus_file, "a") as f:
                    f.write(json.dumps(entry_cfg) + "\n")
            entry = dict(ocfg, verdict=verdict, exit=manifest.get("exit"),
                         server_exits=sum(1 for c in (manifest.get("exit") or [])[:-1] if isinstance(c, int) and c > 0),
                         restarts=manifest.get("restarts"), faults=faults, edges=len(edges),
                         new_edges=len(new_edges), rare_buckets=rare_buckets,
                         seconds=round(elapsed / len(outcomes), 1), run_dir=str(run_dir))
            finding = verdict not in ("ok", "inconclusive", "fault-abort") and not verdict.startswith("known:")
            if finding or args.replay_all:
                keep = keep or finding
                replay_cmd = [sys.executable, str(HERE / "conductor.py"), "--replay", str(run_dir),
                              "--timeout", str(args.timeout)]
                if salt is not None:
                    replay_cmd += ["--branch", str(salt)]
                rp = subprocess.run(replay_cmd, capture_output=True, text=True)
                entry["replay"] = rp.stdout.strip().splitlines()[-1] if rp.stdout.strip() else rp.stderr.strip()[-200:]
            with open(results, "a") as f:
                f.write(json.dumps(entry) + "\n")
            label = f" branch {salt}@{branching}ms" if salt is not None else ""
            print(f"[{n + 1}/{args.runs}]{label} {verdict} seed={cfg['seed']} nodes={cfg['nodes']} chaos={cfg['chaos']}"
                  f" nemesis={'yes' if 'nemesis' in cfg else 'no'} {cfg['workload']}/{cfg.get('consistency', 'quorum')}"
                  f"{' decommission' if 'decommission_at' in cfg else ''}{' join' if 'joiners' in cfg else ''}"
                  f" faults={sum(faults.values())} edges={len(edges)} new={len(new_edges)}+{rare_buckets}"
                  f" restarts={manifest.get('restarts')} {elapsed / len(outcomes):.0f}s {entry.get('replay', '')}", flush=True)
        if not keep:
            for d in (run_dir, run_dir.with_name(run_dir.name + ".snap"), branches_dir):
                shutil.rmtree(d, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
