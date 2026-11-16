#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Explore simulated Scylla clusters: run scylla_cluster.py over and over
with random seeds, chaos levels (timing only: task order, preemption,
delivery, timer jitter, network latency -- no faults), cluster sizes,
workloads and topology changes, and keep the runs that fail.

Every run is deterministic, so a failure is a reproducer: it is replayed
right away (conductor.py --replay) to confirm, and its run directory is
kept.  Passing runs are deleted.  One line of JSON per run goes to
<work dir>/results.jsonl.

A run fails when a node dies or exits with an error (with no faults
injected, any is a finding), the client finds acknowledged data missing (DATA LOSS) or a read returning an
older value than the last acknowledged write (STALE READ), or the cluster
does not finish in time.

Example:

    scripts/determinism/explore.py --scylla build/dev/scylla \\
        --work-dir /tmp/explore --runs 50
"""

import argparse
import concurrent.futures
import array
import json
import math
import pathlib
import random
import re
import shlex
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
        # Several shards per node: cross-shard traffic and its delivery order.
        "smp": rng.choice([1, 1, 2]),
    }
    # Mostly realistic traffic (see mixed_workload in perf_cql_raw.cc).
    cfg["workload"] = rng.choice(["mixed", "mixed", "mixed", "register", "write"])
    cfg["client_seconds"] = rng.choice([0, 30, 60, 120, 240])
    if cfg["workload"] in ("register", "mixed"):
        cfg["consistency"] = rng.choice(["quorum", "quorum", "lwt", "strong"])
    if cfg["client_seconds"]:
        # Topology changes during the workload.
        if nodes >= 4 and rng.random() < 0.3:
            cfg["decommission_at"] = rng.choice([5, 15, cfg["client_seconds"] // 2])
        if rng.random() < 0.3:
            cfg["joiners"] = rng.choice([1, 1, 2])
            cfg["join_at"] = rng.choice([5, 15, 30])
    if cfg["workload"] == "mixed":
        # Flushes, compactions and repairs under traffic; every register
        # read again and again throughout.
        cfg["maintenance"] = rng.random() < 0.7
        cfg["sweep"] = rng.random() < 0.7
    cfg["tablets"] = rng.random() < 0.5
    # One rack (all replicas share it), or one rack per node of the first three.
    cfg["racks"] = rng.choice([1, 1, 3])
    if cfg.get("consistency") == "lwt" and ("decommission_at" in cfg or "joiners" in cfg):
        # LWT on vnodes is not linearizable across topology changes, and
        # will not be: Paxos state is not streamed (scylladb/scylladb#5251,
        # closed as not planned; tablets migrate it).
        cfg["tablets"] = True
    return cfg


def run_coverage(run_dir):
    """The edge coverage of a run: {edge index: AFL hit-count bucket bits},
    merged over its nodes (see write_coverage() in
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
        # At least 1: a corpus kept from another coverage map (a new build)
        # names edges this map has not counted yet.
        return max(1, min((self.hits[e] for e in covers if e < len(self.hits)), default=1))


def pick_parent(corpus, virgin, rng):
    """A corpus entry to mutate, favouring those that first reached edges
    few runs have reached since (AFL favours the entries covering rare
    edges): the frontier of the exploration."""
    weights = [1.0 / virgin.rarity(c.get("covers", [])) for c in corpus]
    return rng.choices(corpus, weights=weights)[0]


def decision_counts(run_dir):
    """{node: {stream: decisions}} of the nodes' shard 0, from their repro
    files: where a mutation can override a decision."""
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
    # A corpus entry of an older explorer may have a fault plan: no faults now.
    child.pop("nemesis", None)
    return child


def mutate(parent, rng, args):
    """A configuration near a corpus entry: a new seed and one setting
    drawn afresh."""
    fresh = random_config(rng, args)
    child = dict(parent)
    child["seed"] = fresh["seed"]
    key = rng.choice([k for k in fresh if k != "seed"] + ["decommission_at", "joiners"])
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
    for k in ("parent", "decisions", "overrides", "covers", "nemesis"):
        child.pop(k, None)
    child["parent"] = parent["seed"]
    return child


# What a branch can change at its branch point besides its salt (see
# conductor.py branch_text()): timing only, no faults.
BRANCH_OPS = ["salt", "stall", "slow", "chaos"]
# Branches of branches, at most this deep.
MAX_CHAIN = 3


class OpStats:
    """How productive each kind of branch change has been: new coverage
    (edges, and rare hit-count buckets) per real second of the branches
    that used it.  Kinds are drawn in proportion, with a floor so none
    starves -- the profile that guides what the snapshots explore.  Every
    branch also has a new salt, so one try says little: each kind's rate
    starts from the average of all, as if it had PRIOR average tries."""

    FLOOR = 0.25
    PRIOR = 3

    def __init__(self, path):
        self.path = path
        self.stats = json.loads(path.read_text()) if path.exists() else {}
        for op in BRANCH_OPS:
            self.stats.setdefault(op, {"tries": 0, "gain": 0, "seconds": 0.0})

    def rate(self, op):
        tries = sum(st["tries"] for st in self.stats.values())
        if not tries:
            return 1.0
        gain = sum(st["gain"] for st in self.stats.values()) / tries
        seconds = sum(st["seconds"] for st in self.stats.values()) / tries
        st = self.stats[op]
        return (st["gain"] + self.PRIOR * gain + 1) / (st["seconds"] + self.PRIOR * seconds + 1)

    def pick(self, rng):
        rates = {op: self.rate(op) for op in BRANCH_OPS}
        total = sum(rates.values())
        weights = [self.FLOOR / len(BRANCH_OPS) + (1 - self.FLOOR) * rates[op] / total for op in BRANCH_OPS]
        return rng.choices(BRANCH_OPS, weights=weights)[0]

    def record(self, ops, gain, seconds):
        for op in ops:
            st = self.stats[op]
            st["tries"] += 1
            st["gain"] += gain
            st["seconds"] += seconds
        self.path.write_text(json.dumps(self.stats, indent=1))


def branch_recipe(cfg, ops, rng):
    """A recipe for one branch (see conductor.py branch_text()) of a run of
    cfg: one to three changes, of the kinds the stats favour."""
    recipe = {}
    used = []
    for _ in range(rng.choice([1, 2, 3])):
        op = ops.pick(rng)
        used.append(op)
        node = rng.randrange(cfg["nodes"])
        if op == "stall":
            # A long pause of a whole node (a GC-like or VM hiccup): 0.2 .. 10s.
            ms = round(math.exp(rng.uniform(math.log(200), math.log(10_000))))
            recipe.setdefault("stall", []).append([node, ms])
        elif op == "slow":
            # Its network slow for 0.5 .. 10s, each message 20 .. 2000ms late.
            ms = round(math.exp(rng.uniform(math.log(500), math.log(10_000))))
            delay = round(math.exp(rng.uniform(math.log(20), math.log(2_000))))
            recipe.setdefault("slow", []).append([node, ms, delay])
        elif op == "chaos":
            recipe["chaos"] = rng.choice([c for c in (0, 0.25, 0.5, 1) if c != cfg["chaos"]])
    # "salt" only: a new salt and nothing else.
    return recipe, sorted(set(used))


# Bugs already known (signature in a server log, verdict): a run that hits
# one is labelled known:<issue>, not reported as new.
KNOWN_BUGS = [
    (re.compile(r"sc_state_machine - couldn't find schema for table"), "known:sc-schema-version (SCYLLADB-6021, PR 32912)"),
    (re.compile(r"unexpected transition stage (repair|end_repair) of a strongly"), "known:sc-tablet-repair (SCYLLADB-4854)"),
]
# Stale reads of counters on tablets with more replicas than racks (rack
# counter ids, replica/table.cc): see findings, not reported upstream yet.
KNOWN_COUNTER = "known:counter-ids-by-rack"


PER_SECOND = re.compile(r"^([\d.]+) tps \(.*?(\d+) errors\)", re.M)
MIXED = re.compile(r"^Mixed: .*?writes (\d+), reads (\d+), deletes (\d+), batches (\d+), scans (\d+), counter writes (\d+),"
                   r" counter reads (\d+), schema changes (\d+); (\d+) errors", re.M)
REGISTER = re.compile(r"^Register: (\d+) writes acknowledged, (\d+) reads checked", re.M)
ERROR_KINDS = re.compile(r"^Errors: (\d+) x (.*)$", re.M)
MAINTENANCE = re.compile(r"^Maintenance done: (\w+) (\d+), (\d+) failed$", re.M)
SWEEPS = re.compile(r"^Sweeps: (\d+) ", re.M)


def client_stats(text):
    """What the client did: operations that succeeded, requests that failed
    (errors), and for registers the writes acknowledged and reads checked
    -- so that a passing run that did next to nothing shows."""
    st = {}
    if (m := MIXED.search(text)):
        nums = [int(x) for x in m.groups()]
        st["ops"], st["errors"] = sum(nums[:-1]), nums[-1]
    else:
        lines = PER_SECOND.findall(text)
        st["ops"] = round(sum(float(t) for t, _ in lines))
        st["errors"] = sum(int(e) for _, e in lines)
    if (m := REGISTER.search(text)):
        st["acks"], st["checks"] = int(m.group(1)), int(m.group(2))
    if (maint := MAINTENANCE.findall(text)):
        st["maintenance"] = {name: [int(d), int(f)] for name, d, f in maint}
    if (m := SWEEPS.search(text)):
        st["sweeps"] = int(m.group(1))
    if (kinds := ERROR_KINDS.findall(text)):
        st["error_kinds"] = {k: int(n) for n, k in kinds}
    return st


def disrupted(cfg):
    """Whether anything in the run may make requests fail without a bug:
    chaos (stalls, slow windows), a branch recipe that stalls, slows or
    raises chaos, or a topology change (connections to a leaving node)."""
    if cfg.get("chaos") or "decommission_at" in cfg or "joiners" in cfg:
        return True
    return any(r.get("recipe", {}).get(k) for r in cfg.get("chain", []) for k in ("stall", "slow", "chaos"))


# An LWT accept that some replicas accept and others reject (they promised
# a higher ballot: a concurrent SERIAL read of the register, which runs a
# Paxos round of its own) ends in this timeout, with no replica errors
# (accept_proposal in service/storage_proxy.cc).  Contention, not a fault.
SANITIZER = re.compile(r"ERROR: (AddressSanitizer|LeakSanitizer)|runtime error: ")
SERVER_ERROR = re.compile(r"^ERROR ", re.M)
LWT_CONTENTION = re.compile(r"write timeout due to uncertainty\. Replica errors: $")


def contention_only(st):
    kinds = st.get("error_kinds", {})
    return sum(kinds.values()) == st["errors"] and all(LWT_CONTENTION.search(k) for k in kinds)


def known_bug(run_dir, codes):
    for i in range(len(codes) - 1):
        text = (run_dir / f"node-{i}" / "output.txt").read_text(errors="replace")
        for pattern, label in KNOWN_BUGS:
            if pattern.search(text):
                return label
    return None


def classify(run_dir, cfg=None):
    try:
        manifest = json.loads((run_dir / "cluster.json").read_text())
    except (OSError, ValueError):
        manifest = {}
    if not manifest.get("exit"):
        # The conductor did not finish the run (see conductor.log): never
        # counted as passing.
        return "harness-error", manifest
    codes = manifest["exit"]
    client = (run_dir / f"node-{len(codes) - 1}" / "output.txt").read_text(errors="replace") if codes else ""
    outputs = [(run_dir / f"node-{i}" / "output.txt") for i in range(len(codes))]
    texts = [p.read_text(errors="replace") if p.exists() else "" for p in outputs]
    if any(SANITIZER.search(t) for t in texts):
        # Before the known bugs: a sanitizer report may come first and the
        # abort it causes look like anything else.
        return "sanitizer", manifest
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
    if any(c == "timeout" for c in codes):
        return "hang", manifest
    # No faults are injected: a server that dies (an abort on an internal
    # error or an assertion, a segfault; -9 is the conductor stopping the
    # others after a failure) or exits with an error is a finding.
    for i in range(len(codes) - 1):
        if isinstance(codes[i], int) and codes[i] < 0 and codes[i] != -9:
            return "crash", manifest
    if manifest.get("failed") is not None and isinstance(codes[manifest["failed"]], int) \
            and codes[manifest["failed"]] < 0 and manifest["failed"] < len(codes) - 1:
        return "crash", manifest
    if any(isinstance(c, int) and c > 0 for c in codes[:-1]):
        return "server-exit", manifest
    if manifest.get("failed") is not None:
        return "failed", manifest
    if any(SERVER_ERROR.search(t) for t in texts[:-1]):
        # No faults are injected, and a server logs ERROR on nothing else in
        # the runs so far.
        return "server-error", manifest
    st = client_stats(client)
    if st["ops"] < 10 or st["errors"] > st["ops"]:
        # Passing says little: the client hardly got anything through.
        return "starved", manifest
    if st["errors"] and cfg is not None and not disrupted(cfg) and not contention_only(st):
        # Requests failed with nothing that could explain it.
        return "unexplained-errors", manifest
    return "ok", manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scylla", required=True)
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--rng-seed", type=int, default=None, help="seed of the choice of configurations")
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--no-guided", dest="guided", action="store_false",
                        help="only random configurations; by default half of the runs mutate a configuration"
                             " whose run reached edges (or hit counts) no run had reached before (needs a build"
                             " configured with --sim-coverage)")
    parser.add_argument("--branch-share", type=float, default=0.3,
                        help="share of guided runs that re-run a corpus entry and branch it (CRIU) at a point of"
                             " its workload into several continuations")
    parser.add_argument("--branches-per-run", type=int, default=4)
    parser.add_argument("--keep-errors", type=int, default=3,
                        help="keep this many passing runs whose client saw request errors, to check what caused them")
    parser.add_argument("--jobs", type=int, default=1, help="clusters to run at once")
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
    ops = OpStats(work / "ops.json")
    kept_errors = 0

    def make_job(n):
        """The next configuration to run (draws from rng, reads the corpus:
        main thread only)."""
        branching = None
        plan = None
        if args.guided and corpus and rng.random() < 0.6:
            parent = pick_parent(corpus, virgin, rng)
            r = rng.random()
            if r < args.branch_share and parent.get("client_seconds"):
                # The parent's run again, branched (CRIU) at a point of its
                # workload into several continuations: they share its prefix.
                cfg = {k: v for k, v in parent.items()
                       if k not in ("decisions", "covers", "branch_at_ms", "branch_salt", "recipe", "ops", "chain")}
                cfg["parent"] = parent["seed"]
                end = 60_000 + cfg["client_seconds"] * 1000
                chain = parent.get("chain", [])
                if chain and len(chain) < MAX_CHAIN and chain[-1]["at_ms"] + 2000 < end:
                    # A branch of the branch, further on: its path up to its
                    # own point, then new continuations.
                    prefix = chain
                    branching = chain[-1]["at_ms"] + 1000 + rng.randrange(end - chain[-1]["at_ms"] - 1000)
                else:
                    prefix = []
                    branching = 60_000 + rng.randrange(cfg["client_seconds"] * 1000)
                cfg["prefix"] = prefix
                # Branch 0 only takes its salt (mixed in like any other, so
                # it does not go on as the parent did); each other one may
                # change more at the branch point.
                plan = [({}, [])] + [branch_recipe(cfg, ops, rng) for _ in range(args.branches_per_run)]
            elif parent.get("decisions") and r < 0.75:
                # AFL-style decision flips.
                cfg = mutate_decisions(parent, rng)
            else:
                cfg = mutate(parent, rng, args)
            for k in ("branch_at_ms", "branch_salt", "recipe", "ops", "chain"):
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
        cmd += ["--client-workload", cfg["workload"]]
        if cfg.get("smp", 1) > 1:
            cmd += ["--smp", str(cfg["smp"])]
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
        if cfg["workload"] == "mixed" and cfg.get("maintenance"):
            cmd += ["--maintenance"]
        if cfg["workload"] == "mixed" and cfg.get("sweep"):
            cmd += ["--sweep"]
        if "decommission_at" in cfg:
            cmd += ["--decommission-at", str(cfg["decommission_at"])]
        if "joiners" in cfg:
            cmd += ["--joiners", str(cfg["joiners"]), "--join-at", str(cfg["join_at"])]
        for o in cfg.get("overrides", []):
            cmd += ["--override", o]
        if branching is not None:
            plan_file = run_dir.with_name(run_dir.name + ".plan.json")
            plan_file.write_text(json.dumps([r for r, _ in plan]))
            cmd += ["--branch-at-ms", str(branching), "--branches", str(args.branches_per_run),
                    "--branch-plan", str(plan_file)]
            if cfg["prefix"]:
                prefix_file = run_dir.with_name(run_dir.name + ".prefix.json")
                prefix_file.write_text(json.dumps(cfg["prefix"]))
                cmd += ["--branch-prefix", str(prefix_file)]
        return dict(n=n, cfg=cfg, branching=branching, plan=plan, run_dir=run_dir, cmd=cmd)

    def run_job(job):
        """Runs the cluster and judges each outcome -- everything that only
        reads its own run directory (a worker thread)."""
        cfg, branching, plan, run_dir, cmd = job["cfg"], job["branching"], job["plan"], job["run_dir"], job["cmd"]
        t0 = time.monotonic()
        # The conductor's own output, to tell why when it fails.
        with open(run_dir.with_name(run_dir.name + ".conductor.log"), "w") as log:
            subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT)
        job["elapsed"] = time.monotonic() - t0
        # The outcomes to judge: the run, or each of its branches.
        branches_dir = run_dir.with_name(run_dir.name + ".branches")
        outcomes = [(None, run_dir)]
        if branching is not None and branches_dir.exists():
            outcomes = [(int(d.name), d) for d in sorted(branches_dir.iterdir(), key=lambda d: int(d.name))]
        judged = []
        for salt, out_dir in outcomes:
            ocfg = dict(cfg, branch_at_ms=branching, branch_salt=salt, recipe=plan[salt][0], ops=plan[salt][1],
                        chain=cfg["prefix"] + [{"at_ms": branching, "salt": salt, "recipe": plan[salt][0]}]) \
                if salt is not None else cfg
            ocfg.pop("prefix", None)
            verdict, manifest = classify(out_dir, ocfg)
            edges = run_coverage(out_dir)
            client_out = out_dir / f"node-{len(manifest.get('exit') or [])- 1}" / "output.txt"
            stats = client_stats(client_out.read_text(errors="replace")) if client_out.exists() else {}
            o = dict(salt=salt, out_dir=out_dir, ocfg=ocfg, verdict=verdict, manifest=manifest, edges=edges, stats=stats,
                     decisions=decision_counts(out_dir))
            finding = verdict != "ok" and not verdict.startswith("known:")
            if finding or args.replay_all:
                replay_cmd = [sys.executable, str(HERE / "conductor.py"), "--replay", str(run_dir),
                              "--timeout", str(args.timeout)]
                if salt is not None:
                    replay_cmd += ["--branch", str(salt)]
                rp = subprocess.run(replay_cmd, capture_output=True, text=True)
                o["replay"] = rp.stdout.strip().splitlines()[-1] if rp.stdout.strip() else rp.stderr.strip()[-200:]
                replay_dir = run_dir.with_name(run_dir.name + (f".replay-branch{salt}" if salt is not None else ".replay"))
                if o["replay"] == "REPRODUCED":
                    # Gigabytes per run: keep only replays that diverged.
                    shutil.rmtree(replay_dir, ignore_errors=True)
            judged.append(o)
        job["outcomes"] = judged
        return job

    def feedback(job):
        """Merges a finished job's outcomes into the coverage map, the
        corpus, the op stats and the results (main thread only)."""
        nonlocal kept_errors
        n, cfg, branching, plan, run_dir, cmd = (job[k] for k in ("n", "cfg", "branching", "plan", "run_dir", "cmd"))
        elapsed, outcomes = job["elapsed"], job["outcomes"]
        branches_dir = run_dir.with_name(run_dir.name + ".branches")
        keep = False
        for o in outcomes:
            salt, ocfg, verdict, manifest, edges, stats = (o[k] for k in ("salt", "ocfg", "verdict", "manifest", "edges", "stats"))
            if not edges and args.guided and n == 0:
                print("no edge coverage: the build was not configured with --sim-coverage; runs are random")
            new_edges, rare_buckets = virgin.merge(edges)
            if salt is not None:
                ops.record(plan[salt][1] or ["salt"], len(new_edges) + rare_buckets, elapsed / len(outcomes))
            if new_edges or rare_buckets:
                # A sample of the edges it reached first, to tell later how
                # rare they still are.
                covers = new_edges[:: max(1, len(new_edges) // 64)][:64]
                entry_cfg = dict(ocfg, decisions=o["decisions"], covers=covers)
                corpus.append(entry_cfg)
                with open(corpus_file, "a") as f:
                    f.write(json.dumps(entry_cfg) + "\n")
            if verdict == "ok" and stats.get("errors") and kept_errors < args.keep_errors:
                kept_errors += 1
                keep = True
            entry = dict(ocfg, cmd=shlex.join(cmd), verdict=verdict, exit=manifest.get("exit"), client=stats,
                         server_exits=sum(1 for c in (manifest.get("exit") or [])[:-1] if isinstance(c, int) and c > 0),
                         edges=len(edges),
                         new_edges=len(new_edges), rare_buckets=rare_buckets,
                         seconds=round(elapsed / len(outcomes), 1), run_dir=str(run_dir))
            if verdict != "ok" and not verdict.startswith("known:"):
                keep = True
            if "replay" in o:
                entry["replay"] = o["replay"]
                if o["replay"] != "REPRODUCED":
                    keep = True
            with open(results, "a") as f:
                f.write(json.dumps(entry) + "\n")
            label = f" branch {salt}@{branching}ms depth {len(cfg['prefix']) + 1} {json.dumps(plan[salt][0])}" \
                if salt is not None else ""
            print(f"[{n + 1}/{args.runs}]{label} {verdict} ops={stats.get('ops')} errors={stats.get('errors')} seed={cfg['seed']} nodes={cfg['nodes']} chaos={cfg['chaos']}"
                  f" {cfg['workload']}/{cfg.get('consistency', 'quorum')}"
                  f"{' smp2' if cfg.get('smp', 1) > 1 else ''}"
                  f"{' decommission' if 'decommission_at' in cfg else ''}{' join' if 'joiners' in cfg else ''}"
                  f" edges={len(edges)} new={len(new_edges)}+{rare_buckets}"
                  f" {elapsed / len(outcomes):.0f}s {entry.get('replay', '')}", flush=True)
        if not keep:
            for d in (run_dir, run_dir.with_name(run_dir.name + ".snap"), branches_dir):
                shutil.rmtree(d, ignore_errors=True)
            run_dir.with_name(run_dir.name + ".conductor.log").unlink(missing_ok=True)
            run_dir.with_name(run_dir.name + ".plan.json").unlink(missing_ok=True)
            run_dir.with_name(run_dir.name + ".prefix.json").unlink(missing_ok=True)

    # Several clusters at once (each runs on about one core); the feedback
    # is merged as each finishes, so later jobs are drawn from a fresher
    # corpus.  With --jobs > 1 the sequence of configurations depends on
    # completion order (each run still replays from its own directory).
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        pending = set()
        n = 0
        while n < args.runs or pending:
            while n < args.runs and len(pending) < args.jobs:
                pending.add(pool.submit(run_job, make_job(n)))
                n += 1
            done, pending = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
            for f in done:
                feedback(f.result())
    return 0


if __name__ == "__main__":
    sys.exit(main())
