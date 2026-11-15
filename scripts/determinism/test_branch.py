#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Branch a running Python test: run one test under plain pytest (no xdist,
no LDAP, toxiproxy or S3 services: SCYLLA_TEST_NO_SERVICES), checkpoint
the whole session with CRIU -- pytest, the driver's connections, the
Scylla nodes -- a while after the test's body starts (which ends that
session), then restore the checkpoint once per branch and let it finish.
The setup (cluster start) runs once; each branch re-runs only the rest of
the test.  Under chaos (--chaos), branch b's nodes mix salt b into their
decisions as soon as they are restored (branch 0 is the plain
continuation), so the branches explore different stalls, slow networks and
interleavings from the same state.

    sudo is used for criu (restoring established TCP connections needs
    CAP_NET_ADMIN).

Example:

    scripts/determinism/test_branch.py --mode dev --work-dir ~/drm-work/tb1 \\
        --after 5 --branches 4 --chaos 1:0.5 test/cluster/test_x.py::test_y
"""

import argparse
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import time

REPO = pathlib.Path(__file__).resolve().parents[2]
CRIU = ["sudo", "criu", "--tcp-established", "--link-remap", "--file-locks", "--ext-unix-sk", "--shell-job"]


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return pathlib.Path(f"/proc/{pid}").exists() and \
        pathlib.Path(f"/proc/{pid}/stat").read_text().split(") ")[1][0] != "Z"


def tree(pid):
    """pid and its descendants."""
    out = [pid]
    children = []
    # Children of any of its threads.
    for task in pathlib.Path(f"/proc/{pid}/task").glob("*"):
        try:
            children += (task / "children").read_text().split()
        except OSError:
            pass
    for c in children:
        out += tree(int(c))
    return out


def kill_tree(pid):
    for p in reversed(tree(pid)):
        try:
            os.kill(p, signal.SIGKILL)
        except OSError:
            pass


def kill_by_path(path):
    """Kills every process whose command line mentions path or whose working
    directory is under it (Scylla nodes run in their work directory)."""
    me = os.getpid()
    victims = []
    for d in pathlib.Path("/proc").glob("[0-9]*"):
        try:
            cmdline = (d / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        except OSError:
            continue
        try:
            cwd = os.readlink(d / "cwd")
        except OSError:
            cwd = ""
        if int(d.name) != me and (str(path) in cmdline or cwd.startswith(str(path))):
            victims.append(d.name)
    if victims:
        # Restored processes may not be ours to signal without sudo.
        subprocess.run(["sudo", "kill", "-9", *victims], stderr=subprocess.DEVNULL)


def drop_sockets(run):
    """Destroys the TCP sockets a previous branch left on the nodes'
    addresses (TIME_WAIT, closing): a restored connection with the same
    addresses and ports would be reset."""
    addrs = set()
    for conf in run.glob("tmp/*/*/conf/scylla.yaml"):
        for line in conf.read_text().splitlines():
            key, _, value = line.partition(":")
            if key in ("listen_address", "rpc_address") and value.strip():
                addrs.add(value.strip())
    if addrs:
        cond = " or ".join(f"src {a} or dst {a}" for a in sorted(addrs))
        subprocess.run(["sudo", "ss", "-K", "-tan", "state", "all", f"( {cond} )"], stdout=subprocess.DEVNULL)


def copy_tree(src, dst):
    subprocess.run(["cp", "-a", "--reflink=auto", str(src), str(dst)], check=True)


def wait_exit(pid, timeout):
    deadline = time.monotonic() + timeout
    while alive(pid):
        if time.monotonic() > deadline:
            kill_tree(pid)
            return "timeout"
        time.sleep(0.2)
    return "exited"


def outcome(junit):
    """passed / failed / error, from pytest's junit xml."""
    import xml.etree.ElementTree as ET
    try:
        root = ET.parse(junit).getroot()
    except (OSError, ET.ParseError):
        return "no result", ""
    for case in root.iter("testcase"):
        for tag in ("failure", "error"):
            e = case.find(tag)
            if e is not None:
                return "failed", (e.get("message") or "")[:500]
        if case.find("skipped") is not None:
            return "skipped", ""
        return "passed", ""
    return "no result", ""


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("test", help="pytest node id")
    parser.add_argument("--mode", default="dev")
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--after", type=float, default=5, help="checkpoint this many seconds into the test's body")
    parser.add_argument("--branches", type=int, default=3, help="restored branches, after the original")
    parser.add_argument("--chaos", default="", help="SCYLLA_TEST_SIM_CHAOS of the nodes (<seed>:<level>)")
    parser.add_argument("--timeout", type=float, default=900)
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir).resolve()
    shutil.rmtree(work, ignore_errors=True)
    run = work / "run"          # everything the session writes, at fixed paths
    (run / "sys-tmp").mkdir(parents=True)
    marker = work / "test-started"
    # Chaos-mode nodes read the branch's salt from here (see
    # poll_chaos_branch() in seastar/src/core/sim.cc): restored branches
    # take different chaos decisions from the checkpoint on.
    salt_file = work / "branch-salt"
    salt_file.write_text("salt 0\n")
    env = dict(os.environ, SCYLLA_TEST_NO_SERVICES="1", SCYLLA_TEST_BRANCH_MARKER=str(marker),
               SEASTAR_SIM_BRANCH_FILE=str(salt_file),
               TMPDIR=str(run / "sys-tmp"))
    env.pop("SCYLLA_TEST_SIM_CHAOS", None)
    if args.chaos:
        env["SCYLLA_TEST_SIM_CHAOS"] = args.chaos
    # test.py's venv (see _ensure_running_under_uv() in test.py).
    venv = sorted(REPO.glob("build/test-dependencies/*/bin/python"))
    cmd = [str(venv[0]) if venv else sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-n0", f"--mode={args.mode}",
           f"--tmpdir={run / 'tmp'}", f"--junit-xml={run / 'junit.xml'}", "-rf", "--save-log-on-success", args.test]
    with open(run / "pytest.log", "w") as log:
        proc = subprocess.Popen(cmd, cwd=REPO, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=True)
    t0 = time.monotonic()
    while not marker.exists():
        if proc.poll() is not None:
            sys.exit(f"pytest ended before the test started (exit {proc.returncode}); see {run / 'pytest.log'}")
        if time.monotonic() - t0 > args.timeout:
            kill_tree(proc.pid)
            sys.exit("the test did not start in time")
        time.sleep(0.05)
    time.sleep(args.after)
    if proc.poll() is not None:
        sys.exit(f"the test ended before the checkpoint (exit {proc.returncode}); try a smaller --after")

    snap = work / "snap"
    (snap / "images").mkdir(parents=True)
    t = time.monotonic()
    # The dump ends the session (with its connections locked), so the files
    # are copied as the images saw them; every branch, the first included,
    # is a restore of the checkpoint.
    shm_before = set(os.listdir("/dev/shm"))
    dump = subprocess.run(CRIU + ["dump", "-t", str(proc.pid), "-D", str(snap / "images"), "-o", "dump.log", "-v4"])
    proc.wait()
    if dump.returncode:
        kill_by_path(run)
        sys.exit(f"criu dump failed; see {snap / 'images' / 'dump.log'}")
    copy_tree(run, snap / "files")
    # --link-remap keeps unlinked files (e.g. POSIX semaphores) as links in
    # their directory, which a restore consumes: keep them for every branch.
    shm = sorted(set(os.listdir("/dev/shm")) - shm_before)
    (snap / "shm").mkdir()
    for f in shm:
        subprocess.run(["sudo", "cp", "-a", f"/dev/shm/{f}", str(snap / "shm")], check=True)
    print(f"checkpoint {args.after}s into {args.test}: {time.monotonic() - t:.1f}s", flush=True)

    results = []
    for b in range(args.branches + 1):
        t = time.monotonic()
        shutil.rmtree(run)
        copy_tree(snap / "files", run)
        for f in shm:
            subprocess.run(["sudo", "cp", "-a", str(snap / "shm" / f), "/dev/shm/"], check=True)
        drop_sockets(run)
        salt_file.write_text(f"salt {b}\n")
        r = subprocess.run(CRIU + ["restore", "-d", "-D", str(snap / "images"), "-o", f"restore-{b}.log", "-v4"])
        if r.returncode:
            results.append({"branch": b, "outcome": "restore failed"})
            print(f"branch {b}: criu restore failed; see {snap / 'images' / f'restore-{b}.log'}", flush=True)
            kill_by_path(run)
            continue
        how = wait_exit(proc.pid, args.timeout)
        # Whatever the session left behind (nodes of a failed test, ...).
        kill_by_path(run)
        result, message = outcome(run / "junit.xml") if how == "exited" else ("timeout", "")
        results.append({"branch": b, "outcome": result, "message": message,
                        "seconds": round(time.monotonic() - t, 1)})
        print(f"branch {b}: {result} in {results[-1]['seconds']}s {message[:200]}", flush=True)
        copy_tree(run, work / f"branch-{b}")
    (work / "results.json").write_text(json.dumps({"test": args.test, "after": args.after, "chaos": args.chaos,
                                                   "branches": results}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
