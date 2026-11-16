#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Run a Scylla cluster and a CQL workload in one deterministic simulation.

Generates a data directory and scylla.yaml for each node and runs the
nodes, plus a `scylla perf-cql-raw` client node, under conductor.py: every
node runs in --sim-mode deterministic on the shared virtual clock and the
"sim" network stack, so the whole run is reproducible from one seed
(replay it with `conductor.py --replay <run dir>`).

Example:

    scripts/determinism/scylla_cluster.py --scylla build/release/scylla \\
        --nodes 3 --seed 1 --run-dir /tmp/sc
"""

import argparse
import os
import pathlib
import subprocess
import sys

import yaml

HERE = pathlib.Path(__file__).resolve().parent

def node_config(i, seeds, experimental=(), racks=1):
    addr = f"127.0.0.{i + 1}"
    return {
        "cluster_name": "sim",
        "listen_address": addr,
        "rpc_address": addr,
        "api_address": addr,
        "prometheus_address": addr,
        "seed_provider": [{
            "class_name": "org.apache.cassandra.locator.SimpleSeedProvider",
            "parameters": [{"seeds": ",".join(seeds)}],
        }],
        "developer_mode": True,
        "skip_wait_for_gossip_to_settle": 0,
        "ring_delay_ms": 0,
        "num_tokens": 16,
        "flush_schema_tables_after_modification": False,
        "auto_snapshot": False,
        "authenticator": "AllowAllAuthenticator",
        "authorizer": "AllowAllAuthorizer",
        # Relative to the node's working directory (conductor.py runs each
        # node in <run dir>/node-<i>), so a replay -- which reads this file
        # but runs in a directory of its own -- starts from an empty data
        # directory, as the original run did.
        "workdir": "data",
        # A unix socket path in a deep run directory exceeds the length limit.
        "maintenance_socket": "ignore",
        # Acknowledged writes are in the commit log on disk.
        "commitlog_sync": "batch",
        "commitlog_sync_batch_window_in_ms": 1,
        **({"experimental_features": list(experimental)} if experimental else {}),
        # Racks from conf/cassandra-rackdc.properties (see main()).
        **({"endpoint_snitch": "GossipingPropertyFileSnitch"} if racks > 1 else {}),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scylla", required=True, help="scylla binary")
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--smp", type=int, default=1)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--override", action="append", default=[], help="see conductor.py --override")
    parser.add_argument("--chaos", type=float, default=0.5)
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--client-delay", type=int, default=60,
                        help="virtual seconds the client waits for the cluster to boot")
    parser.add_argument("--client-workload", default="mixed", choices=["write", "register", "mixed"],
                        help="write: overwrite random partitions, check that none is lost; register: also check"
                             " that reads return the last acknowledged values; mixed: 3 to 6 concurrent workers"
                             " doing writes, reads, deletes, batches, range scans, counters and schema changes,"
                             " each checked (see mixed_workload in test/perf/perf_cql_raw.cc)"
                             " (default: %(default)s)")
    parser.add_argument("--client-args", default="--partitions 1000"
                        " --connections-per-shard 2 --concurrency-per-shard 4 --use-prepared 1"
                        " --replication-factor 3 --consistency quorum --verify 1",
                        help="arguments of scylla perf-cql-raw (default: %(default)s)")
    parser.add_argument("--client-ops", type=int, default=2000,
                        help="operations per client shard (default: %(default)s)")
    parser.add_argument("--client-seconds", type=int, default=0,
                        help="run the workload for this many virtual seconds instead of --client-ops operations")
    parser.add_argument("--lwt", action="store_true",
                        help="register workload through LWT: conditional writes, SERIAL reads")
    parser.add_argument("--branch-at-ms", type=float, default=None, help="see conductor.py --branch-at-ms")
    parser.add_argument("--branches", type=int, default=0, help="see conductor.py --branches")
    parser.add_argument("--branch-plan", help="see conductor.py --branch-plan")
    parser.add_argument("--branch-prefix", help="see conductor.py --branch-prefix")
    parser.add_argument("--decision-log", action="store_true", help="see conductor.py --decision-log")
    parser.add_argument("--client-mix", default="",
                        help="mixed workload: operation weights (see perf-cql-raw --mix)")
    parser.add_argument("--racks", type=int, default=1,
                        help="put node i in rack i %% RACKS (default: all in one rack)")
    parser.add_argument("--tablets", action="store_true",
                        help="the client's keyspace on tablets (by default the server's default, vnodes)")
    parser.add_argument("--strong", action="store_true",
                        help="strongly consistent tables (keyspace consistency = 'global', on tablets)")
    parser.add_argument("--joiners", type=int, default=0,
                        help="servers that join the cluster during the workload, --join-at seconds into it")
    parser.add_argument("--join-at", type=int, default=10)
    parser.add_argument("--decommission-at", type=int, default=None,
                        help="decommission the last of the --nodes servers this many seconds into the workload")
    parser.add_argument("--maintenance", action="store_true",
                        help="mixed workload: flush, major compaction or repair on a random server every 2 to 10 s")
    parser.add_argument("--sweep", action="store_true",
                        help="mixed workload: also read every register again and again during the workload")
    parser.add_argument("--no-client", action="store_true", help="only boot the cluster")
    parser.add_argument("--node-args", default="", help="extra arguments for every scylla node")
    args = parser.parse_args()

    scylla = os.path.realpath(args.scylla)
    run_dir = pathlib.Path(args.run_dir).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    seeds = ["127.0.0.1"]
    # As test.py runs nodes (test/pylib/scylla_server.py SCYLLA_CMDLINE_OPTIONS).
    common = f"--smp {args.smp} -m 1G --overprovisioned --unsafe-bypass-fsync 1 --kernel-page-cache 1" \
             f" --max-networking-io-control-blocks 1000 --developer-mode 1 --commitlog-use-o-dsync 0" \
             f" --abort-on-lsa-bad-alloc 1 --abort-on-seastar-bad-alloc --abort-on-internal-error 1" \
             f" --abort-on-ebadf 1 --collectd 0 --max-task-backlog 1000"
    nodes = []
    # Sanitizer builds (configure.py --mode=sanitize): as test.py runs them
    # (test/__init__.py), but no core dumps (disk) and no leak check (the
    # conductor stops servers with SIGKILL).  Ignored by other builds.  In
    # the command line, so that a replay runs with the same.
    top = HERE.parent.parent
    san = (f"env ASAN_OPTIONS=disable_coredump=1:abort_on_error=1:detect_stack_use_after_return=1:detect_leaks=0"
           f" UBSAN_OPTIONS=halt_on_error=1:abort_on_error=1:suppressions={top / 'ubsan-suppressions.supp'} ")
    experimental = ["strongly-consistent-tables"] if args.strong else []
    servers = args.nodes + args.joiners
    for i in range(servers):
        (run_dir / f"node-{i}").mkdir(parents=True, exist_ok=True)
        conf = run_dir / f"node-{i}" / "scylla.yaml"
        conf.write_text(yaml.safe_dump(node_config(i, seeds, experimental, args.racks)))
        if args.racks > 1:
            # Read from the node's working directory (no SCYLLA_CONF).
            (run_dir / f"node-{i}" / "conf").mkdir(exist_ok=True)
            (run_dir / f"node-{i}" / "conf" / "cassandra-rackdc.properties").write_text(
                f"dc=datacenter1\nrack=rack{i % args.racks}\n")
        # A joiner sleeps (in virtual time) until it is due to join.
        delay = f"SEASTAR_SIM_START_DELAY_MS={(args.client_delay + args.join_at) * 1000} " if i >= args.nodes else ""
        nodes.append(f"{san}{delay}{scylla} --options-file {conf} {common} {args.node_args}")
    if not args.no_client:
        client_args = f"--workload {args.client_workload} {args.client_args}"
        if args.client_seconds:
            client_args += f" --operations-per-shard 0 --duration {args.client_seconds}"
        else:
            client_args += f" --operations-per-shard {args.client_ops}"
        if args.client_mix:
            client_args += f" --mix {args.client_mix}"
        if args.lwt:
            client_args += " --lwt 1"
        if args.maintenance:
            client_args += " --maintenance 1"
        if args.sweep:
            client_args += " --sweep 1"
        if args.strong:
            client_args += " --keyspace-options \"AND tablets = {'initial': 4} AND consistency = 'global'\""
        elif args.tablets:
            client_args += " --keyspace-options \"AND tablets = {'enabled': true}\""
        if args.decommission_at is not None:
            client_args += f" --topology {args.decommission_at}:decommission:127.0.0.{args.nodes}"
        # A request that fails (e.g. times out while a node stalls) is no
        # finding by itself: the oracles judge what was acknowledged (a
        # failed write may or may not have applied).  Go on.
        client_args += " --continue-after-error 1"
        if args.decommission_at is not None or args.joiners:
            # Survive servers that leave (their connections break) or are not
            # up yet: reconnect.
            client_args += " --connection-per-request 1"
        # Any server coordinates.
        client_args += " --coordinators " + ",".join(f"127.0.0.{i + 1}" for i in range(servers))
        nodes.append(f"{san}{scylla} perf-cql-raw --remote-host 127.0.0.1 --startup-delay {args.client_delay}"
                     f" {client_args} --smp {args.smp} -m 512M --overprovisioned")
    cmd = [sys.executable, str(HERE / "conductor.py"), "--run-dir", str(run_dir), "--chaos", str(args.chaos),
           "--timeout", str(args.timeout)]
    if args.seed is not None:
        cmd += ["--seed", str(args.seed)]
    for o in args.override:
        cmd += ["--override", o]
    if args.branches:
        cmd += ["--branch-at-ms", str(args.branch_at_ms), "--branches", str(args.branches)]
        if args.branch_plan:
            cmd += ["--branch-plan", args.branch_plan]
        if args.branch_prefix:
            cmd += ["--branch-prefix", args.branch_prefix]
    if args.decision_log:
        cmd += ["--decision-log"]
    if not args.no_client:
        # The servers run until stopped: end the run with the client.
        cmd += ["--ends-cluster", str(servers)]
    for n in nodes:
        cmd += ["--node", n]
    return subprocess.run(cmd).returncode


if __name__ == "__main__":
    sys.exit(main())
