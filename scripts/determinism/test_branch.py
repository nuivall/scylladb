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


class Session:
    """A test's pytest session in <work>/run, checkpointed and restored.
    Everything it writes is under run/ (at fixed paths: restores need
    them), except the salt file, which the restored nodes read."""

    def __init__(self, work, test, mode, chaos, timeout, coverage=False):
        self.work = work
        self.run = work / "run"
        self.timeout = timeout
        self.test = test
        shutil.rmtree(work, ignore_errors=True)
        (self.run / "sys-tmp").mkdir(parents=True)
        marker = work / "test-started"
        # Chaos-mode nodes read the branch's salt from here (see
        # poll_chaos_branch() in seastar/src/core/sim.cc): restored branches
        # take different chaos decisions from the checkpoint on.
        self.salt_file = work / "branch-salt"
        self.salt_file.write_text("salt 0\n")
        env = dict(os.environ, SCYLLA_TEST_NO_SERVICES="1", SCYLLA_TEST_BRANCH_MARKER=str(marker),
                   SEASTAR_SIM_BRANCH_FILE=str(self.salt_file), TMPDIR=str(self.run / "sys-tmp"))
        env.pop("SCYLLA_TEST_SIM_CHAOS", None)
        if chaos:
            env["SCYLLA_TEST_SIM_CHAOS"] = chaos
        if coverage:
            # Edge coverage of every node (--sim-coverage builds), one file
            # per process, written at exit.
            (self.run / "cov").mkdir()
            env["SEASTAR_SIM_COVERAGE_OUT"] = str(self.run / "cov" / "%p.cov")
        # test.py's venv (see _ensure_running_under_uv() in test.py).
        venv = sorted(REPO.glob("build/test-dependencies/*/bin/python"))
        cmd = [str(venv[0]) if venv else sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-n0",
               f"--mode={mode}", f"--tmpdir={self.run / 'tmp'}", f"--junit-xml={self.run / 'junit.xml'}", "-rf",
               "--save-log-on-success", test]
        with open(self.run / "pytest.log", "w") as log:
            self.proc = subprocess.Popen(cmd, cwd=REPO, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                         stderr=subprocess.STDOUT, start_new_session=True)
        self.pid = self.proc.pid
        t0 = time.monotonic()
        while not marker.exists():
            if self.proc.poll() is not None:
                raise RuntimeError(f"pytest ended before the test started (exit {self.proc.returncode})")
            if time.monotonic() - t0 > timeout:
                kill_tree(self.pid)
                raise RuntimeError("the test did not start in time")
            time.sleep(0.05)

    def checkpoint(self, snap):
        """Dumps the running session into snap/ (which ends it: the files
        are copied as the images saw them).  False if it had ended."""
        if not alive(self.pid):
            return False
        (snap / "images").mkdir(parents=True)
        shm_before = set(os.listdir("/dev/shm"))
        dump = subprocess.run(CRIU + ["dump", "-t", str(self.pid), "-D", str(snap / "images"), "-o", "dump.log",
                                      "-v4"])
        # The original process is our child (reap it); a restored one is not.
        if self.proc.poll() is None:
            self.proc.wait()
        wait_exit(self.pid, 30)
        if dump.returncode:
            kill_by_path(self.run)
            return False
        copy_tree(self.run, snap / "files")
        # --link-remap keeps unlinked files (e.g. POSIX semaphores) as links
        # in their directory, which a restore consumes: keep them.
        (snap / "shm").mkdir()
        shm = sorted(set(os.listdir("/dev/shm")) - shm_before)
        for f in shm:
            subprocess.run(["sudo", "cp", "-a", f"/dev/shm/{f}", str(snap / "shm")], check=True)
        (snap / "shm.json").write_text(json.dumps(shm))
        return True

    def restore(self, snap, salt, log):
        """Restores the session from snap/, with this salt for its nodes."""
        shutil.rmtree(self.run)
        copy_tree(snap / "files", self.run)
        for f in json.loads((snap / "shm.json").read_text()):
            subprocess.run(["sudo", "cp", "-a", str(snap / "shm" / f), "/dev/shm/"], check=True)
        drop_sockets(self.run)
        self.salt_file.write_text(f"salt {salt}\n")
        r = subprocess.run(CRIU + ["restore", "-d", "-D", str(snap / "images"), "-o", log, "-v4"])
        if r.returncode:
            kill_by_path(self.run)
            return False
        return True

    def finish(self):
        """Waits for the session to end; its outcome and message."""
        how = wait_exit(self.pid, self.timeout)
        # Whatever the session left behind (nodes of a failed test, ...).
        kill_by_path(self.run)
        return outcome(self.run / "junit.xml") if how == "exited" else ("timeout", "")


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
    try:
        session = Session(work, args.test, args.mode, args.chaos, args.timeout)
    except RuntimeError as e:
        sys.exit(f"{e}; see {work / 'run' / 'pytest.log'}")
    time.sleep(args.after)
    snap = work / "snap"
    t = time.monotonic()
    if not session.checkpoint(snap):
        sys.exit("the test ended before the checkpoint, or criu dump failed; try a smaller --after")
    print(f"checkpoint {args.after}s into {args.test}: {time.monotonic() - t:.1f}s", flush=True)

    results = []
    for b in range(args.branches + 1):
        t = time.monotonic()
        if not session.restore(snap, b, f"restore-{b}.log"):
            results.append({"branch": b, "outcome": "restore failed"})
            print(f"branch {b}: criu restore failed; see {snap / 'images' / f'restore-{b}.log'}", flush=True)
            continue
        result, message = session.finish()
        results.append({"branch": b, "outcome": result, "message": message,
                        "seconds": round(time.monotonic() - t, 1)})
        print(f"branch {b}: {result} in {results[-1]['seconds']}s {message[:200]}", flush=True)
        copy_tree(session.run, work / f"branch-{b}")
    (work / "results.json").write_text(json.dumps({"test": args.test, "after": args.after, "chaos": args.chaos,
                                                   "branches": results}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
