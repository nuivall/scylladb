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


def start_nodes(run_dir, nodes, sim_args_for, nemesis=None):
    shared = run_dir / "cluster.state"
    shared.unlink(missing_ok=True)
    with open(shared, "wb") as f:
        f.truncate(CLUSTER_FILE_SIZE)
    procs = []
    for i, cmd in enumerate(nodes):
        node_dir = run_dir / f"node-{i}"
        node_dir.mkdir(parents=True, exist_ok=True)
        argv = shlex.split(cmd) + sim_args_for(i) + [
            "--sim-cluster", str(shared), "--sim-node", str(i), "--sim-nodes", str(len(nodes)),
            "--network-stack", "sim"]
        log = open(node_dir / "output.txt", "wb")
        # Virtual time from the first clock read (see seastar/src/core/sim.cc).
        env = dict(os.environ, SEASTAR_SIM_CLOCK="1")
        if nemesis:
            nemesis_file = run_dir / "nemesis.conf"
            nemesis_file.write_text("".join(f"{k}={v}\n" for k, v in sorted(nemesis.items())))
            env["SEASTAR_SIM_NEMESIS"] = str(nemesis_file)
        procs.append((subprocess.Popen(argv, cwd=node_dir, stdout=log, stderr=subprocess.STDOUT, env=env,
                                       start_new_session=True), log, argv))
    return procs


def wait_nodes(procs, timeout):
    deadline = time.monotonic() + timeout
    codes = [None] * len(procs)
    while any(c is None for c in codes):
        for i, (p, _, _) in enumerate(procs):
            if codes[i] is None:
                codes[i] = p.poll()
                if codes[i] not in (None, 0):
                    # One node failed: the others would wait for it forever.
                    for q, _, _ in procs:
                        if q.poll() is None:
                            os.killpg(q.pid, signal.SIGKILL)
        if time.monotonic() > deadline:
            for i, (p, _, _) in enumerate(procs):
                if p.poll() is None:
                    os.killpg(p.pid, signal.SIGKILL)
                    codes[i] = "timeout"
            break
        time.sleep(0.05)
    for p, log, _ in procs:
        p.wait()
        log.close()
    return codes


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
                             " partition_max_ms, reset); see seastar/src/core/sim.cc")
    args = parser.parse_args()

    if args.replay:
        old = pathlib.Path(args.replay).resolve()
        manifest = json.loads((old / "cluster.json").read_text())
        nodes = manifest["nodes"]
        nemesis = manifest.get("nemesis", {})
        run_dir = pathlib.Path(args.run_dir or f"{old}.replay").resolve()
        run_dir.mkdir(parents=True, exist_ok=True)
        repro = [old / f"node-{i}.repro" for i in range(len(nodes))]

        def sim_args_for(i):
            return ["--sim-repro", str(repro[i]), "--sim-repro-out", str(run_dir / f"node-{i}.repro")]
    else:
        if not args.node or not args.run_dir:
            parser.error("give --node for every node and --run-dir, or --replay")
        nodes = args.node
        nemesis = dict(kv.split("=", 1) for kv in args.nemesis.split(",") if kv)
        seed = args.seed if args.seed is not None else int.from_bytes(os.urandom(4), "little")
        run_dir = pathlib.Path(args.run_dir).resolve()
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "cluster.json").write_text(json.dumps({"nodes": nodes, "seed": seed, "chaos": args.chaos,
                                                          "nemesis": nemesis}, indent=2))

        def sim_args_for(i):
            return ["--sim-mode", "deterministic", "--sim-seed", str(seed), "--sim-chaos", str(args.chaos),
                    "--sim-repro-out", str(run_dir / f"node-{i}.repro")]
        print(f"cluster seed {seed}, chaos {args.chaos}, {len(nodes)} nodes, run dir {run_dir}")

    procs = start_nodes(run_dir, nodes, sim_args_for, nemesis)
    codes = wait_nodes(procs, args.timeout)
    ok = all(c == 0 for c in codes)
    for i, c in enumerate(codes):
        print(f"node {i}: exit {c}, output {run_dir / f'node-{i}' / 'output.txt'}")
    if not args.replay:
        (run_dir / "cluster.json").write_text(json.dumps(
            {"nodes": nodes, "seed": seed, "chaos": args.chaos, "nemesis": nemesis, "exit": codes}, indent=2))
    print("OK" if ok else "FAILED", f"(replay with: {sys.argv[0]} --replay {run_dir})" if not args.replay else "")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
