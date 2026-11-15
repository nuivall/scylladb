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

# Fault points (error injections, utils/error_injection.hh) on paths a
# cluster under a write workload runs, whose handlers throw -- not those
# that wait for a message or abort.  "faults=default" in --nemesis stands
# for them.  The simulation decides when each fires, like every other
# fault of the plan.  Needs a build with fault points (configure.py
# --deterministic, or dev and debug builds).
DEFAULT_FAULT_POINTS = [
    "table_seal_active_memtable_start_op",
    "table_seal_active_memtable_try_flush",
    "table_seal_active_memtable_add_memtable",
    "table_seal_active_memtable_reacquire_write_permit",
    "fail_flush_separator_buffer",
    "apply_new_states_fail",
    "merge_endpoint_state_fail",
    "raft_topology_barrier_fail",
    "raft_topology_barrier_and_drain_fail_before",
    "storage_proxy_query_failure",
    "delete_atomically_after_prepare",
    "delete_atomically_after_unlink",
    "hinted_handoff_drain_fail",
]


def expand_fault_points(nemesis):
    """--nemesis with "default" in its faults= list replaced by
    DEFAULT_FAULT_POINTS."""
    items = []
    for item in nemesis.split(","):
        key, _, value = item.partition("=")
        if key == "faults":
            points = []
            for point in value.split(";"):
                name, sep, p = point.partition(":")
                points += [f"{n}{sep}{p}" for n in DEFAULT_FAULT_POINTS] if name == "default" else [point]
            item = "faults=" + ";".join(points)
        items.append(item)
    return ",".join(items)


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
        # directory, as the original run did, and a node restarted after a
        # crash finds its data again.
        "workdir": "data",
        # A unix socket path in a deep run directory exceeds the length limit.
        "maintenance_socket": "ignore",
        # Acknowledged writes are in the commit log on disk, so a crashed
        # node does not lose them: what the client's --verify checks.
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
                        help="run the workload for this many virtual seconds instead of --client-ops operations,"
                             " so that the nemesis has time to strike")
    parser.add_argument("--lwt", action="store_true",
                        help="register workload through LWT: conditional writes, SERIAL reads")
    parser.add_argument("--branch-at-ms", type=float, default=None, help="see conductor.py --branch-at-ms")
    parser.add_argument("--branches", type=int, default=0, help="see conductor.py --branches")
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
                        help="decommission the last of the --nodes servers this many seconds into the workload"
                             " (the nemesis spares it)")
    parser.add_argument("--no-client", action="store_true", help="only boot the cluster")
    parser.add_argument("--node-args", default="", help="extra arguments for every scylla node")
    parser.add_argument("--nemesis", default="",
                        help="the fault plan, as key=value,... (see nemesis() in seastar/src/core/sim.cc):"
                             " network partitions and resets, crashes, disk errors (disk_error=p, disk_full=p),"
                             " clock skew (clock_skew_ms=N), and fault points"
                             " (faults=name[:p];..., \"default\" for DEFAULT_FAULT_POINTS, and fault_probability=p)")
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
        delay = f"env SEASTAR_SIM_START_DELAY_MS={(args.client_delay + args.join_at) * 1000} " if i >= args.nodes else ""
        nodes.append(f"{delay}{scylla} --options-file {conf} {common} {args.node_args}")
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
        elif "clock_skew_ms=" in args.nemesis:
            # Coordinators stamp writes with their (skewed) clocks: last
            # write wins could legitimately reorder a register's writes.
            client_args += " --client-timestamps 1"
        if args.strong:
            client_args += " --keyspace-options \"AND tablets = {'initial': 4} AND consistency = 'global'\""
        elif args.tablets:
            client_args += " --keyspace-options \"AND tablets = {'enabled': true}\""
        if args.decommission_at is not None:
            client_args += f" --topology {args.decommission_at}:decommission:127.0.0.{args.nodes}"
        if args.nemesis or args.decommission_at is not None or args.joiners:
            # Survive server crashes, connection resets, and servers that
            # leave (their connections break) or are not up yet: reconnect.
            client_args += " --continue-after-error 1 --connection-per-request 1"
        # Any server coordinates: the client goes on while some are down.
        client_args += " --coordinators " + ",".join(f"127.0.0.{i + 1}" for i in range(servers))
        nodes.append(f"{scylla} perf-cql-raw --remote-host 127.0.0.1 --startup-delay {args.client_delay}"
                     f" {client_args} --smp {args.smp} -m 512M --overprovisioned")
    cmd = [sys.executable, str(HERE / "conductor.py"), "--run-dir", str(run_dir), "--chaos", str(args.chaos),
           "--timeout", str(args.timeout)]
    if args.seed is not None:
        cmd += ["--seed", str(args.seed)]
    for o in args.override:
        cmd += ["--override", o]
    if args.branches:
        cmd += ["--branch-at-ms", str(args.branch_at_ms), "--branches", str(args.branches)]
    if args.nemesis:
        nemesis = expand_fault_points(args.nemesis)
        if not args.no_client and "targets=" not in nemesis:
            # Crash and cut off servers only: the client drives the workload.
            # Nor the node to decommission (a restart after it left fails)
            # or joiners (one that crashes while joining may not come back).
            nemesis += f",targets={args.nodes - (args.decommission_at is not None)}"
        if "start_ms=" not in nemesis:
            # Not while nodes join: one that crashes then may not come back
            # ("requested to join before but didn't finish").
            nemesis += f",start_ms={args.client_delay * 1000}"
        cmd += ["--nemesis", nemesis]
    if not args.no_client:
        # The servers run until stopped: end the run with the client.
        cmd += ["--ends-cluster", str(servers)]
    for n in nodes:
        cmd += ["--node", n]
    return subprocess.run(cmd).returncode


if __name__ == "__main__":
    sys.exit(main())
