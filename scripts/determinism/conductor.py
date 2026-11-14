#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Run a simulated cluster: several seastar processes in one deterministic
simulation (see docs/dev/deterministic-runtime.md).

The nodes share one virtual clock, one pacer (only one shard of the whole
cluster runs at a time, the next chosen by decision) and the "sim" network
stack, through a file this script creates.  So the whole cluster run is
reproducible from one seed: every node writes a repro file into the run
directory, and `--replay <run dir>` runs the same cluster again from them,
failing if any node does not end with the recorded decision hashes.

Each --node gives one node's command line (the program and its
arguments); node i is started with
  --sim-mode deterministic --sim-seed S --sim-cluster F --sim-node i
  --sim-nodes N --network-stack sim --sim-repro-out <run dir>/node-i.repro

Example (an echo server and its client):

    scripts/determinism/conductor.py --seed 5 --run-dir /tmp/run \\
        --node "build/dev/seastar/tests/unit/sim_net_test -c 2 --role server" \\
        --node "build/dev/seastar/tests/unit/sim_net_test -c 2 --role client"
    scripts/determinism/conductor.py --replay /tmp/run
"""

import argparse
import json
import os
import pathlib
import shlex
import signal
import subprocess
import sys
import time

# Enough for the pacer state and the simulated network (see
# seastar/src/core/sim.cc and seastar/src/net/sim-stack.cc); the file is
# sparse.
CLUSTER_FILE_SIZE = 192 << 20


# Exit status of a node the nemesis crashed (seastar/src/core/sim.cc); the
# conductor restarts it.
CRASH_EXIT = 77


class Cluster:
    """The node processes of a run; restarts crashed nodes."""

    def __init__(self, run_dir, nodes, sim_args_for, nemesis, ends_cluster=None):
        self.run_dir = run_dir
        self.nodes = nodes
        self.sim_args_for = sim_args_for  # (node, incarnation) -> args
        self.shared = run_dir / "cluster.state"
        self.shared.unlink(missing_ok=True)
        with open(self.shared, "wb") as f:
            f.truncate(CLUSTER_FILE_SIZE)
        # Virtual time from the first clock read (see seastar/src/core/sim.cc).
        self.env = dict(os.environ, SEASTAR_SIM_CLOCK="1")
        if nemesis:
            nemesis_file = run_dir / "nemesis.conf"
            nemesis_file.write_text("".join(f"{k}={v}\n" for k, v in sorted(nemesis.items())))
            self.env["SEASTAR_SIM_NEMESIS"] = str(nemesis_file)
        self.ends_cluster = ends_cluster
        self.procs = [None] * len(nodes)
        self.incarnation = [0] * len(nodes)
        self.logs = []
        for i in range(len(nodes)):
            self.launch(i)

    def launch(self, i):
        node_dir = self.run_dir / f"node-{i}"
        node_dir.mkdir(parents=True, exist_ok=True)
        argv = shlex.split(self.nodes[i]) + self.sim_args_for(i, self.incarnation[i]) + [
            "--sim-cluster", str(self.shared), "--sim-node", str(i), "--sim-nodes", str(len(self.nodes)),
            "--network-stack", "sim"]
        log = open(node_dir / "output.txt", "ab")
        self.logs.append(log)
        env = self.env
        if i == self.ends_cluster:
            env = dict(env, SEASTAR_SIM_ENDS_CLUSTER="1")
        self.procs[i] = subprocess.Popen(argv, cwd=node_dir, stdout=log, stderr=subprocess.STDOUT, env=env,
                                         start_new_session=True)

    def wait(self, timeout):
        deadline = time.monotonic() + timeout
        codes = [None] * len(self.procs)
        restarts = 0
        while any(c is None for c in codes):
            for i, p in enumerate(self.procs):
                if codes[i] is not None:
                    continue
                rc = p.poll()
                if rc == CRASH_EXIT:
                    self.incarnation[i] += 1
                    restarts += 1
                    self.launch(i)
                elif rc is not None:
                    codes[i] = rc
                    if rc != 0:
                        # One node failed: the others would wait for it forever.
                        self.kill()
            if time.monotonic() > deadline:
                for i, p in enumerate(self.procs):
                    if p.poll() is None:
                        codes[i] = "timeout"
                self.kill()
                break
            time.sleep(0.02)
        for p in self.procs:
            p.wait()
        for log in self.logs:
            log.close()
        return codes, restarts

    def kill(self):
        for q in self.procs:
            if q.poll() is None:
                os.killpg(q.pid, signal.SIGKILL)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--node", action="append", default=[], help="command line of a node (repeat per node)")
    parser.add_argument("--seed", type=int, default=None, help="cluster seed (default: random)")
    parser.add_argument("--chaos", type=float, default=0.5, help="chaos level (default: 0.5)")
    parser.add_argument("--run-dir", help="directory for node outputs and repro files")
    parser.add_argument("--replay", help="run directory of an earlier run to reproduce")
    parser.add_argument("--timeout", type=float, default=600, help="seconds before the cluster is killed")
    parser.add_argument("--nemesis", default="",
                        help="faults to inject, as key=value,... (interval_ms, partition, partition_min_ms,"
                             " partition_max_ms, reset, crash, down_min_ms, down_max_ms); see"
                             " seastar/src/core/sim.cc")
    parser.add_argument("--ends-cluster", type=int, default=None, metavar="I",
                        help="when node I exits, the other nodes exit too (at a deterministic point); for"
                             " servers that run until stopped, with a client node that ends the run")
    args = parser.parse_args()

    if args.replay:
        old = pathlib.Path(args.replay).resolve()
        manifest = json.loads((old / "cluster.json").read_text())
        nodes = manifest["nodes"]
        nemesis = manifest.get("nemesis", {})
        ends_cluster = manifest.get("ends_cluster")
        run_dir = pathlib.Path(args.run_dir or f"{old}.replay").resolve()
        run_dir.mkdir(parents=True, exist_ok=True)
        def sim_args_for(i, k):
            return ["--sim-repro", str(old / f"node-{i}.{k}.repro"), "--sim-repro-out", str(run_dir / f"node-{i}.{k}.repro")]
    else:
        if not args.node or not args.run_dir:
            parser.error("give --node for every node and --run-dir, or --replay")
        nodes = args.node
        nemesis = dict(kv.split("=", 1) for kv in args.nemesis.split(",") if kv)
        ends_cluster = args.ends_cluster
        seed = args.seed if args.seed is not None else int.from_bytes(os.urandom(4), "little")
        run_dir = pathlib.Path(args.run_dir).resolve()
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "cluster.json").write_text(json.dumps({"nodes": nodes, "seed": seed, "chaos": args.chaos,
                                                          "nemesis": nemesis, "ends_cluster": ends_cluster}, indent=2))

        def sim_args_for(i, k):
            return ["--sim-mode", "deterministic", "--sim-seed", str(seed), "--sim-chaos", str(args.chaos),
                    "--sim-repro-out", str(run_dir / f"node-{i}.{k}.repro")]
        print(f"cluster seed {seed}, chaos {args.chaos}, {len(nodes)} nodes, run dir {run_dir}")

    cluster = Cluster(run_dir, nodes, sim_args_for, nemesis, ends_cluster)
    codes, restarts = cluster.wait(args.timeout)
    ok = all(c == 0 for c in codes)
    if restarts:
        print(f"{restarts} node restarts after crashes")
    for i, c in enumerate(codes):
        print(f"node {i}: exit {c}, output {run_dir / f'node-{i}' / 'output.txt'}")
    if not args.replay:
        (run_dir / "cluster.json").write_text(json.dumps(
            {"nodes": nodes, "seed": seed, "chaos": args.chaos, "nemesis": nemesis, "ends_cluster": ends_cluster, "exit": codes,
             "restarts": restarts}, indent=2))
    print("OK" if ok else "FAILED", f"(replay with: {sys.argv[0]} --replay {run_dir})" if not args.replay else "")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
