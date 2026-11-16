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
  --sim-cluster F --sim-node i --sim-nodes N --network-stack sim
and the simulation settings in the environment: SEASTAR_SIM_REPRO names a
repro file with the seed and parameters (node-i.0.in in the run directory)
and SEASTAR_SIM_REPRO_OUT the repro file the node writes (node-i.0.repro).  So a replay runs exactly the same command
lines, in the same directory (the original run is moved aside meanwhile),
with only the contents of the input files differing: programs keep and log
their command line and paths, and a different length would change their
allocations, and with them the run.

Example (an echo server and its client):

    scripts/determinism/conductor.py --seed 5 --run-dir /tmp/run \\
        --node "build/dev/seastar/tests/unit/sim_net_test -c 2 --role server" \\
        --node "build/dev/seastar/tests/unit/sim_net_test -c 2 --role client"
    scripts/determinism/conductor.py --replay /tmp/run
"""

import argparse
import ctypes
import json
import os
import pathlib
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time

# Enough for the pacer state and the simulated network (see
# seastar/src/core/sim.cc and seastar/src/net/sim-stack.cc); the file is
# sparse.
CLUSTER_FILE_SIZE = 192 << 20


class Cluster:
    """The node processes of a run."""

    def __init__(self, run_dir, nodes, write_input, ends_cluster=None, extra_env=None, restored=None):
        """restored: pids of nodes restored from a checkpoint (see
        run_branches()), instead of launching them."""
        self.run_dir = run_dir
        self.nodes = nodes
        self.write_input = write_input  # (node, path)
        self.shared = run_dir / "cluster.state"
        if restored is None:
            self.shared.unlink(missing_ok=True)
            with open(self.shared, "wb") as f:
                f.truncate(CLUSTER_FILE_SIZE)
        # Virtual time from the first clock read (see seastar/src/core/sim.cc).
        # A fixed environment, not the caller's: the environment is copied
        # onto the stack and into the heap at startup, so its size moves
        # addresses, and with the system allocator (sanitizer builds) heap
        # addresses decide pointer-keyed orders -- a replay started from
        # another shell diverged.
        self.env = dict(PATH="/usr/local/bin:/usr/bin:/bin", HOME=os.environ.get("HOME", "/"), LANG="C.UTF-8",
                        SEASTAR_SIM_CLOCK="1", **(extra_env or {}))
        # Debugging knobs (they only add output): passed through.
        for k in ("SEASTAR_SIM_BACKTRACE_AT", "SEASTAR_SIM_CLOCK_BACKTRACE_AT"):
            if k in os.environ:
                self.env[k] = os.environ[k]
        if DECISION_LOG:
            # Every decision of every node, for divergence hunts (inside the
            # run directory: snapshotted and restored with it).
            (run_dir / "dlog").mkdir(exist_ok=True)
            self.env["SEASTAR_SIM_DECISION_LOG"] = str(run_dir / "dlog")
        self.ends_cluster = ends_cluster
        self.procs = [None] * len(nodes)
        self.logs = []
        if restored is not None:
            self.procs = [Reaped(pid) for pid in restored]
            return
        try:
            for i in range(len(nodes)):
                self.launch(i)
        except BaseException:
            # The nodes started so far would wait for the others forever.
            self.kill()
            raise

    def launch(self, i):
        node_dir = self.run_dir / f"node-{i}"
        node_dir.mkdir(parents=True, exist_ok=True)
        repro_in = self.run_dir / f"node-{i}.0.in"
        self.write_input(i, repro_in)
        argv = shlex.split(self.nodes[i]) + [
            "--sim-cluster", str(self.shared), "--sim-node", str(i), "--sim-nodes", str(len(self.nodes)),
            "--network-stack", "sim"]
        env = dict(self.env, SEASTAR_SIM_REPRO=str(repro_in),
                   SEASTAR_SIM_REPRO_OUT=str(self.run_dir / f"node-{i}.0.repro"),
                   # Edge coverage, in a build with it (configure.py --sim-coverage).
                   SEASTAR_SIM_COVERAGE_OUT=str(self.run_dir / f"node-{i}.0.cov"))
        if i == self.ends_cluster:
            env["SEASTAR_SIM_ENDS_CLUSTER"] = "1"
        log = open(node_dir / "output.txt", "ab")
        self.logs.append(log)
        # No stdin: whatever the conductor's is (e.g. a socket to a
        # terminal), it is not part of the run, and CRIU could not
        # checkpoint a node holding it.
        self.procs[i] = subprocess.Popen(argv, cwd=node_dir, stdin=subprocess.DEVNULL, stdout=log,
                                         stderr=subprocess.STDOUT, env=env,
                                         start_new_session=True, preexec_fn=no_aslr)

    def wait(self, timeout, until=None):
        """Returns the exit codes and the node whose failure ended the run
        (None if none failed).  With `until`, returns None as soon as
        until() holds, leaving the nodes running."""
        try:
            return self._wait(timeout, until)
        except BaseException:
            self.kill()
            raise

    def _wait(self, timeout, until):
        deadline = time.monotonic() + timeout
        codes = [None] * len(self.procs)
        failed = None
        while any(c is None for c in codes):
            # Checked before the pass over the nodes, so that a node that
            # exited is reaped first (and not left a zombie).
            stop = until is not None and until()
            for i, p in enumerate(self.procs):
                if codes[i] is not None:
                    continue
                rc = p.poll()
                if rc is not None:
                    codes[i] = rc
                    # A node that exits, even with an error, gives up its
                    # place in the simulation, and the others go on.  One
                    # killed by a signal (an abort, a crash) ends the run:
                    # nothing kills nodes on purpose (no faults), so it is
                    # a finding -- even when the abort released the node's
                    # place first (on_internal_error does), after which the
                    # others would go on for as long as the timeout allows.
                    # Nor does the node that ends the cluster stop the
                    # others when it fails.
                    if failed is None and (rc < 0 or (rc != 0 and i == self.ends_cluster)):
                        failed = i
                        self.kill()
            if stop and failed is None:
                return None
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
        return codes, failed

    def released(self, i):
        """Whether node i gave up its place in the simulation before dying
        (an exit or a deliberate abort logs "node i exits")."""
        with open(self.run_dir / f"node-{i}" / "output.txt", "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - 65536))
            # Only the output after the node's command line.
            tail = f.read().rpartition(b"command used:")[2]
            return f"node {i} exits".encode() in tail

    def kill(self):
        for q in self.procs:
            if q is not None and q.poll() is None:
                os.killpg(q.pid, signal.SIGKILL)


ADDR_NO_RANDOMIZE = 0x0040000


def no_aslr():
    """Runs in the child before exec: no address space randomization.  Some
    behaviour depends on addresses -- abseil's hash maps seed their hash with
    the address of a global, so iterating over one (e.g. the tables in
    schema_applier) goes in a different order in every process -- so a run
    and its replay must have the same layout."""
    libc = ctypes.CDLL(None, use_errno=True)
    persona = libc.personality(0xffffffff)
    if persona == -1 or libc.personality(persona | ADDR_NO_RANDOMIZE) == -1:
        raise OSError(ctypes.get_errno(), "personality(ADDR_NO_RANDOMIZE) failed")


class Reaped:
    """A node restored by CRIU: not our child, but reparented to us (a
    child subreaper), with the part of Popen's interface Cluster uses."""

    def __init__(self, pid):
        self.pid = pid
        self.returncode = None

    def poll(self):
        if self.returncode is None:
            pid, status = os.waitpid(self.pid, os.WNOHANG)
            if pid:
                self.returncode = os.waitstatus_to_exitcode(status)
        return self.returncode

    def wait(self):
        while self.poll() is None:
            time.sleep(0.02)
        return self.returncode


CRIU = ["criu", "--unprivileged", "--network-lock", "skip", "--file-locks"]
PR_SET_CHILD_SUBREAPER = 36


def copy_tree(src, dst, skip=()):
    """Plain copies (not reflinks, see replay()), keeping sparse files sparse
    enough: the cluster state file is large and mostly zeros."""
    for root, dirs, files in os.walk(src):
        rel = pathlib.Path(root).relative_to(src)
        dirs[:] = [d for d in dirs if str(rel / d) not in skip]
        (dst / rel).mkdir(parents=True, exist_ok=True)
        for f in files:
            if str(rel / f) in skip:
                continue
            if f == "cluster.state":
                # Large and only memory-mapped (no direct I/O, so shared
                # extents do not matter): a reflink when the file system
                # can, instead of reading it all.
                subprocess.run(["cp", "--reflink=auto", "--sparse=always", "--preserve=all",
                                str(pathlib.Path(root) / f), str(dst / rel / f)], check=True)
                continue
            with open(pathlib.Path(root) / f, "rb") as i, open(dst / rel / f, "wb") as o:
                while chunk := i.read(1 << 20):
                    if chunk.count(0) == len(chunk):
                        o.seek(len(chunk), os.SEEK_CUR)
                    else:
                        o.write(chunk)
                o.truncate()
            shutil.copystat(pathlib.Path(root) / f, dst / rel / f)


# --decision-log (recorded in the manifest, so replays log too).
DECISION_LOG = False


def kill_descendants():
    """SIGKILLs every process below this one (the nodes, restored ones too:
    the conductor is their subreaper)."""
    def children(pid):
        out = []
        for task in pathlib.Path(f"/proc/{pid}/task").glob("*"):
            try:
                out += [int(c) for c in (task / "children").read_text().split()]
            except OSError:
                pass
        return out
    todo, seen = children(os.getpid()), []
    while todo:
        pid = todo.pop()
        seen.append(pid)
        todo += children(pid)
    for pid in seen:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def branch_text(salt, recipe):
    """The branch file of a branch (see maybe_branch() in
    seastar/src/core/sim.cc): its salt, and what else its recipe changes
    from the branch point on -- {"chaos": X, "stall": [[node, ms], ...],
    "slow": [[node, ms, delay_ms], ...]}."""
    lines = [f"salt {salt}"]
    if recipe.get("chaos") is not None:
        lines.append(f"chaos {recipe['chaos']!r}")
    lines += [f"stall {n} {ms!r}" for n, ms in recipe.get("stall", [])]
    lines += [f"slow {n} {ms!r} {d!r}" for n, ms, d in recipe.get("slow", [])]
    return "\n".join(lines) + "\n"


def write_branch_file(path, salt, recipe):
    # Whole or not at all: a node waiting at the branch point polls it.
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(branch_text(salt, recipe))
    tmp.rename(path)


def branch_setup(run_dir, prefix, at_ms):
    """For a branch point at at_ms after the branch points of prefix (a
    branch of a branch: [{"at_ms", "salt", "recipe"}, ...], taken as
    before): writes the earlier points' files, and returns the environment
    and the file of the new point."""
    for k, p in enumerate(prefix):
        write_branch_file(run_dir / ("branch" if k == 0 else f"branch.{k}"), p["salt"], p.get("recipe", {}))
    k = len(prefix)
    branch_file = run_dir / ("branch" if k == 0 else f"branch.{k}")
    env = {"SEASTAR_SIM_BRANCH_AT_MS": ",".join(repr(float(t)) for t in [p["at_ms"] for p in prefix] + [at_ms]),
           "SEASTAR_SIM_BRANCH_FILE": str(run_dir / "branch")}
    return env, branch_file


def run_branches(args, run_dir, nodes, write_input, manifest):
    """Runs the cluster up to the branch point (--branch-at-ms), checkpoints
    every node there with CRIU, and runs the continuation once per salt
    (0 .. --branches), each restored from the checkpoint.  Each is the run seastar's
    SEASTAR_SIM_BRANCH_* settings define (see maybe_branch() in
    seastar/src/core/sim.cc), so `--replay RUN --branch B` replays branch B
    from scratch, and the checkpoint only saves the prefix's time.  Branch
    i's recipe (see branch_text()) is entry i of --branch-plan, if any."""
    plan = json.loads(pathlib.Path(args.branch_plan).read_text()) if args.branch_plan else []

    def recipe(salt):
        return plan[salt] if salt < len(plan) else {}
    prefix = json.loads(pathlib.Path(args.branch_prefix).read_text()) if args.branch_prefix else []
    env, branch_file = branch_setup(run_dir, prefix, args.branch_at_ms)
    frozen = branch_file.with_name(branch_file.name + ".frozen")
    snap = run_dir.with_name(run_dir.name + ".snap")
    out = run_dir.with_name(run_dir.name + ".branches")
    for d in (snap, out):
        shutil.rmtree(d, ignore_errors=True)
    libc = ctypes.CDLL(None, use_errno=True)
    libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
    cluster = Cluster(run_dir, nodes, write_input, args.ends_cluster, extra_env=env)
    ended = cluster.wait(args.timeout, until=frozen.exists)
    if ended is not None:
        print("the run ended before the branch point")
        return [ended]
    # A node may give up its turn just before it exits, and one that gave up
    # its place (an exit, an abort) may still be dying, e.g. writing a core:
    # wait for it, and reap it (a pass over the nodes), before the
    # checkpoint.
    time.sleep(0.5)
    for i, p in enumerate(cluster.procs):
        if p.poll() is None and cluster.released(i):
            p.wait()
    cluster.wait(args.timeout, until=lambda: True)
    if any(p.poll() is not None for p in cluster.procs):
        # A node left the run (an exit) before the branch point: a checkpoint
        # of the rest could not be restored as a cluster.  No branches.
        # The nodes took the branch point, so this is branch 0 (salt 0 is
        # mixed in like any other): recorded as such, so that
        # `--replay RUN --branch 0` replays it.
        print("a node exited before the branch point; only branch 0")
        t0 = time.monotonic()
        write_branch_file(branch_file, 0, recipe(0))
        codes, failed = cluster.wait(args.timeout)
        result = {"salt": 0, "recipe": recipe(0), "exit": codes, "failed": failed,
                  "seconds": round(time.monotonic() - t0, 1)}
        copy_tree(run_dir, out / "0")
        (out / "0" / "cluster.json").write_text(json.dumps(
            dict(manifest, exit=codes, failed=failed, branch_at_ms=args.branch_at_ms, branch_salt=0), indent=2))
        return [result]
    # Every node waits: dump them, which ends them, and the files they use.
    # Every branch, the first included, is a restore of these images: a
    # process that CRIU attached to and let run on may not continue exactly
    # as one restored (a branch 0 that went on in the dumped processes once
    # did not replay).
    t0 = time.monotonic()
    pids = [p.pid for p in cluster.procs]
    for i, pid in enumerate(pids):
        d = snap / f"node-{i}"
        d.mkdir(parents=True)
        subprocess.run(CRIU + ["dump", "-t", str(pid), "-D", str(d), "-o", "dump.log"], check=True)
    for p in cluster.procs:
        p.wait()
    copy_tree(run_dir, snap / "files", skip={frozen.name, branch_file.name + ".tmp"})
    print(f"checkpoint at {args.branch_at_ms}ms: {time.monotonic() - t0:.1f}s", flush=True)
    results = []
    for salt in range(args.branches + 1):
        t0 = time.monotonic()
        # Back to the checkpoint: its files, then its processes.
        shutil.rmtree(run_dir)
        copy_tree(snap / "files", run_dir)
        write_branch_file(branch_file, salt, recipe(salt))
        restores = [subprocess.Popen(CRIU + ["restore", "-d", "-D", str(snap / f"node-{i}"), "-o", f"restore-{salt}.log"])
                    for i in range(len(nodes))]
        if any(r.wait() for r in restores):
            raise RuntimeError(f"criu restore failed (see {snap}/node-*/restore-{salt}.log)")
        cluster = Cluster(run_dir, nodes, write_input, args.ends_cluster, extra_env=env, restored=pids)
        codes, failed = cluster.wait(args.timeout)
        results.append({"salt": salt, "recipe": recipe(salt), "exit": codes, "failed": failed, "seconds": round(time.monotonic() - t0, 1)})
        print(f"branch {salt}: exit {codes}, {results[-1]['seconds']}s", flush=True)
        copy_tree(run_dir, out / str(salt))
        # The branch's own record, as a run's (for tools that classify runs).
        (out / str(salt) / "cluster.json").write_text(json.dumps(
            dict(manifest, exit=codes, failed=failed, branch_at_ms=args.branch_at_ms, branch_salt=salt), indent=2))
    return results


def run_files(run_dir):
    """Files in the run directory, relative to it."""
    return sorted(str(p.relative_to(run_dir)) for p in run_dir.rglob("*") if p.is_file())


def replay(args):
    global DECISION_LOG
    run_dir = pathlib.Path(args.replay).resolve()
    manifest = json.loads((run_dir / "cluster.json").read_text())
    DECISION_LOG = DECISION_LOG or manifest.get("decision_log", False)
    if "failed" in manifest and manifest["failed"] is not None and not all(
            (run_dir / f"node-{i}.0.repro").exists() for i in range(len(manifest["nodes"]))):
        sys.exit(f"{run_dir}: the run failed before every node started; nothing to replay")
    if "inputs" not in manifest:
        sys.exit(f"{run_dir}: recorded by an older conductor.py, which cannot replay it exactly")
    if manifest.get("nemesis"):
        # The simulation has no faults any more.
        sys.exit(f"{run_dir}: recorded with faults (a nemesis), which the simulation no longer has")
    if manifest.get("run_dir") != str(run_dir):
        # The node command lines and the paths the nodes see name it.
        sys.exit(f"{run_dir}: the run was recorded in {manifest.get('run_dir')}; replay it there")
    orig = run_dir.with_name(run_dir.name + ".orig")
    out = run_dir.with_name(run_dir.name + ".replay")
    branch_env = None
    expected = manifest
    if args.branch is not None:
        # A branch replays from scratch: its salt is there from the start.
        expected = manifest["branches"][args.branch]
        out = run_dir.with_name(run_dir.name + f".replay-branch{args.branch}")
    if orig.exists():
        sys.exit(f"{orig} exists: an interrupted replay? Move it back to {run_dir} first")
    shutil.rmtree(out, ignore_errors=True)
    # Replay in the same directory as the original run, which waits aside.
    run_dir.rename(orig)
    try:
        run_dir.mkdir()
        # Plain copies: shutil's may reflink, and a file with shared
        # extents is not the same to the file system (XFS, for one,
        # requires coarser direct I/O alignment for it).
        for f in manifest["inputs"]:
            (run_dir / f).parent.mkdir(parents=True, exist_ok=True)
            (run_dir / f).write_bytes((orig / f).read_bytes())

        if args.branch is not None:
            branch_env, branch_file = branch_setup(run_dir, manifest.get("branch_prefix", []), manifest["branch_at_ms"])
            write_branch_file(branch_file, args.branch, expected.get("recipe", {}))
        source = orig.with_name(orig.name.removesuffix(".orig") + ".branches") / str(args.branch) \
            if args.branch is not None else orig

        def write_input(i, path):
            recorded = source / f"node-{i}.0.repro"
            if not recorded.exists():
                # A node killed before it wrote its repro file (the run
                # ended meanwhile): it started from this input.
                recorded = source / f"node-{i}.0.in"
            path.write_bytes(recorded.read_bytes())

        cluster = Cluster(run_dir, manifest["nodes"], write_input, manifest.get("ends_cluster"), extra_env=branch_env)
        codes, failed = cluster.wait(args.timeout)
    finally:
        if run_dir.exists():
            run_dir.rename(out)
        orig.rename(run_dir)
    for i, c in enumerate(codes):
        print(f"node {i}: exit {c}, output {out / f'node-{i}' / 'output.txt'}")
    recorded_dir = run_dir.with_name(run_dir.name + ".branches") / str(args.branch) if args.branch is not None else run_dir
    orig_failed = expected.get("failed")
    if orig_failed is None:
        # Every node checked its decision hashes against the recorded ones (a
        # node that does not reproduce aborts), and ended as recorded: a node
        # may exit with an error, or abort on purpose, and the run go on.
        ok = codes == expected["exit"]
        if not ok:
            print(f"exit codes {codes}, the original run had {expected['exit']}")
    else:
        # The run failed: the same node must fail the same way, with the same
        # output (the others were killed at a real time, so they are not
        # compared).
        ok = (failed == orig_failed and codes[failed] == expected["exit"][failed]
              and comparable_output(recorded_dir / f"node-{failed}" / "output.txt")
              == comparable_output(out / f"node-{failed}" / "output.txt"))
        print(f"the original run failed on node {orig_failed} (exit {manifest['exit'][orig_failed]});"
              f" the replay {'failed the same way' if ok else 'did not'}")
    print("REPRODUCED" if ok else "FAILED")
    return 0 if ok else 1


def comparable_output(path):
    """A node's output without what legitimately differs between a run and
    its replay: the pid, backtrace addresses (ASLR), and the hardware
    counters perf tools report (instructions and cycles per operation), and
    the branch point's wait."""
    keep = []
    skip = 0
    # A branch's run waited at the branch point for its salt, and said so
    # (on stderr, so maybe mid-line); its replay had the salt from the start.
    text = re.sub(r"sim - branch point at \d+ms: waiting for a salt in \S+\n", "", path.read_text(errors="replace"))
    for line in text.splitlines():
        if skip:
            skip -= 1
            continue
        if line.strip() in ("instructions_per_op:", "cpu_cycles_per_op:"):
            skip = 3  # mean, median, maximum lines
            continue
        if line.startswith("pid: ") or "Backtrace:" in line or line.lstrip().startswith("0x"):
            continue
        # Sanitizer reports start their lines with the pid: ==1234==.
        line = re.sub(r"^==\d+==", "==PID==", line)
        keep.append(re.sub(r"\s*[\d.]+ (insns|cycles)/op", r" # \1/op", line))
    return keep


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--node", action="append", default=[], help="command line of a node (repeat per node)")
    parser.add_argument("--seed", type=int, default=None, help="cluster seed (default: random)")
    parser.add_argument("--chaos", type=float, default=0.5, help="chaos level (default: 0.5)")
    parser.add_argument("--run-dir", help="directory for node outputs and repro files")
    parser.add_argument("--replay", metavar="RUN_DIR",
                        help="run the cluster of an earlier run again, in the same directory, and check that it"
                             " reproduces; the replay's outputs go to RUN_DIR.replay")
    parser.add_argument("--timeout", type=float, default=600, help="seconds before the cluster is killed")
    parser.add_argument("--decision-log", action="store_true",
                        help="every node logs its decisions to <run dir>/dlog (replays too)")
    parser.add_argument("--branch-at-ms", type=float, default=None,
                        help="with --branches: checkpoint the whole cluster (CRIU) at this virtual time and run"
                             " the continuation once per branch salt")
    parser.add_argument("--branches", type=int, default=0, help="branches besides the original (salt 0)")
    parser.add_argument("--branch-plan", metavar="JSON_FILE",
                        help="with --branches: a list of recipes, one per branch (see branch_text()), of what each"
                             " changes at the branch point besides its salt")
    parser.add_argument("--branch-prefix", metavar="JSON_FILE",
                        help="with --branches: branch a branch -- the branch points taken before --branch-at-ms,"
                             " a list of {\"at_ms\", \"salt\", \"recipe\"}")
    parser.add_argument("--branch", type=int, default=None, help="with --replay: replay this branch from scratch")
    parser.add_argument("--override", action="append", default=[], metavar="NODE:SHARD:STREAM:INDEX:VALUE",
                        help="override one decision of a node (VALUE in hex), as a fuzzer"
                             " flips a bit of its input: the run follows the seed up to that decision")
    parser.add_argument("--ends-cluster", type=int, default=None, metavar="I",
                        help="when node I exits, the other nodes exit too (at a deterministic point); for"
                             " servers that run until stopped, with a client node that ends the run")
    args = parser.parse_args()
    global DECISION_LOG
    DECISION_LOG = args.decision_log

    if args.replay:
        return replay(args)
    if not args.node or not args.run_dir:
        parser.error("give --node for every node and --run-dir, or --replay")
    nodes = args.node
    seed = args.seed if args.seed is not None else int.from_bytes(os.urandom(4), "little")
    run_dir = pathlib.Path(args.run_dir).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"nodes": nodes, "seed": seed, "chaos": args.chaos,
                "ends_cluster": args.ends_cluster, "overrides": args.override,
                "decision_log": args.decision_log,
                "inputs": run_files(run_dir),
                "run_dir": str(run_dir)}
    (run_dir / "cluster.json").write_text(json.dumps(manifest, indent=2))

    overrides = {}
    for o in args.override:
        node, shard, stream, index, value = o.split(":")
        overrides.setdefault(int(node), []).append(f"override {int(shard)} {stream} {int(index)} {value}\n")

    def write_input(i, path):
        path.write_text(f"# seastar sim run settings (see conductor.py)\nseed {seed}\nnode {i}\nnodes {len(nodes)}\n"
                        f"chaos {args.chaos!r}\n" + "".join(overrides.get(i, [])))

    print(f"cluster seed {seed}, chaos {args.chaos}, {len(nodes)} nodes, run dir {run_dir}")
    if args.branches:
        try:
            branches = run_branches(args, run_dir, nodes, write_input, manifest)
        except BaseException:
            # Never leave nodes behind (e.g. frozen at the branch point after
            # a failed checkpoint): they would hold memory and run forever.
            kill_descendants()
            raise
        if len(branches) > 1 or isinstance(branches[0], dict):
            manifest.update({"branch_at_ms": args.branch_at_ms, "branches": branches,
                             "branch_prefix": json.loads(pathlib.Path(args.branch_prefix).read_text())
                             if args.branch_prefix else []})
            codes, failed = branches[0]["exit"], branches[0]["failed"]
            # The run directory holds the original's continuation (salt 0).
            shutil.rmtree(run_dir)
            copy_tree(run_dir.with_name(run_dir.name + ".branches") / "0", run_dir)
        else:
            codes, failed = branches[0]
    else:
        cluster = Cluster(run_dir, nodes, write_input, args.ends_cluster)
        codes, failed = cluster.wait(args.timeout)
    ok = all(c == 0 for c in codes)
    for i, c in enumerate(codes):
        print(f"node {i}: exit {c}, output {run_dir / f'node-{i}' / 'output.txt'}")
    manifest.update({"exit": codes, "failed": failed})
    (run_dir / "cluster.json").write_text(json.dumps(manifest, indent=2))
    print("OK" if ok else "FAILED", f"(replay with: {sys.argv[0]} --replay {run_dir})")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
