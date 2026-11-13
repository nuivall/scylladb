#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Check whether a command runs deterministically.

Runs the command several times and compares the runs with one or more
oracles (see docs/dev/deterministic-runtime.md):

* summary  - the per-shard "shard summary: decisions=N hash=H" lines that
             the seastar decision source logs on exit;
* coverage - LLVM coverage counters; needs a binary built with
             -fprofile-instr-generate -fprofile-update=atomic: without
             atomic updates, threads that run concurrently (e.g. while
             exiting) lose counter increments, which looks like a
             difference between runs;
* pt       - Intel PT branch traces of user code, one stream per thread,
             with ASLR disabled.  Reports the first divergent branch.

Exit status is 0 if all runs agree under every requested oracle, 1 if they
differ, 2 on a usage or tool error, 3 if they agree but an oracle could not
decide (Intel PT lost trace data, e.g. on internal buffer overflow).

Example:

    scripts/determinism/check.py --oracle summary --oracle coverage -- \\
        build/coverage/test/raft/randomized_nemesis_test -- --smp 1 \\
        --sim-mode chaos --sim-seed 42
"""

import argparse
import collections
import hashlib
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

SUMMARY_RE = re.compile(rb"\[shard (\d+)[^\]]*\] sim - shard summary: decisions=(\d+) hash=([0-9a-f]+)")
PT_WINDOW = 1 << 16


def run(cmd, env, cwd, log_path, wrapper=()):
    with open(log_path, "wb") as log:
        proc = subprocess.run(list(wrapper) + cmd, env=env, cwd=cwd, stdout=log, stderr=subprocess.STDOUT)
    return proc.returncode


def summaries(log_path):
    out = {}
    for m in SUMMARY_RE.finditer(pathlib.Path(log_path).read_bytes()):
        out[int(m.group(1))] = (int(m.group(2)), m.group(3).decode())
    return out


def compare_summaries(logs):
    sums = [summaries(log) for log in logs]
    if not sums[0]:
        print("summary: no 'shard summary' lines found; is --sim-mode set?")
        return False
    ok = True
    for i, s in enumerate(sums[1:], start=1):
        if s != sums[0]:
            ok = False
            for shard in sorted(set(s) | set(sums[0])):
                a, b = sums[0].get(shard), s.get(shard)
                if a != b:
                    print(f"summary: run 0 vs run {i}, shard {shard}: {a} != {b}")
    if ok:
        print(f"summary: {len(logs)} runs agree: {sums[0]}")
    return ok


def compare_output(logs, patterns):
    regexes = [re.compile(p.encode()) for p in patterns]
    outs = [[line for line in pathlib.Path(log).read_bytes().splitlines() if any(r.search(line) for r in regexes)]
            for log in logs]
    if not outs[0]:
        print("output: no line matches --match in run 0")
        return False
    ok = True
    for i, o in enumerate(outs[1:], start=1):
        if o != outs[0]:
            ok = False
            print(f"output: run 0 vs run {i} differ:")
            for a, b in zip(outs[0], o):
                if a != b:
                    print(f"    run 0: {a.decode(errors='replace')}\n    run {i}: {b.decode(errors='replace')}")
                    break
    if ok:
        print(f"output: {len(logs)} runs agree on {len(outs[0])} matching lines")
    return ok


def profdata_counts(llvm_profdata, profraws, out):
    subprocess.run([llvm_profdata, "merge", "-o", out] + profraws, check=True)
    text = subprocess.run([llvm_profdata, "show", "--all-functions", "--counts", out],
                          check=True, capture_output=True).stdout
    funcs = {}
    name = None
    for line in text.splitlines():
        line = line.strip()
        if line.endswith(b":") and not line.startswith((b"Hash", b"Counters", b"Function count", b"Block counts")):
            name = line[:-1]
        elif line.startswith(b"Block counts:") and name is not None:
            funcs[name] = line
        elif line.startswith(b"Function count:") and name is not None:
            funcs.setdefault(name, line)
    return funcs


def compare_coverage(llvm_profdata, workdir, runs):
    counts = []
    for i in range(runs):
        raws = sorted(str(p) for p in (workdir / f"cov{i}").glob("*.profraw"))
        if not raws:
            print(f"coverage: run {i} produced no .profraw files; is the binary instrumented?")
            return False
        counts.append(profdata_counts(llvm_profdata, raws, str(workdir / f"run{i}.profdata")))
    ok = True
    for i, c in enumerate(counts[1:], start=1):
        diff = [f for f in set(c) | set(counts[0]) if c.get(f) != counts[0].get(f)]
        if diff:
            ok = False
            print(f"coverage: run 0 vs run {i}: {len(diff)} of {len(c)} functions have different counters, e.g.:")
            for f in sorted(diff)[:20]:
                print(f"    {f.decode(errors='replace')}")
    if ok:
        print(f"coverage: {len(counts)} runs agree on {len(counts[0])} functions")
    return ok


def thread_keys(last_comm):
    """Names threads by their final name (comm) and, among threads of the
    same name, their rank by thread id.  Thread ids differ between runs and
    perf's output order of threads is not stable, but ids are allocated in
    creation order.  Assumes the program names its threads, as seastar does
    (reactor-N, syscall-N)."""
    by_comm = collections.defaultdict(list)
    for tid, comm in last_comm.items():
        by_comm[comm].append(tid)
    keys = {}
    for comm, tids in by_comm.items():
        for rank, tid in enumerate(sorted(tids, key=int)):
            keys[tid] = f"{comm.decode(errors='replace')}#{rank}"
    return keys


def pt_branches(perf, data):
    """Yields (comm, tid, from, to) of the branches of each thread.

    Interrupts, context switches and trace start/stop show up as a branch
    to address 0 ("X => 0") followed, in the same thread, by one from 0
    ("0 => Y").  They happen at timing-dependent points and are not part of
    the program's control flow, so the pair is dropped -- unless it hides a
    taken branch (Y != X), which is then reported as X => Y.
    """
    proc = subprocess.Popen([perf, "script", "-i", data, "--itrace=b", "-F", "comm,tid,ip,addr"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    pending = {}
    for line in proc.stdout:
        parts = line.split()
        if len(parts) < 5:
            continue
        comm, tid, ip, to = parts[0], parts[1], parts[2], parts[-1]
        if to == b"0":
            pending[tid] = ip
            continue
        if ip == b"0":
            stopped = pending.pop(tid, None)
            if stopped is not None and stopped != to:
                yield comm, tid, stopped, to
            continue
        yield comm, tid, ip, to
    proc.stdout.close()
    proc.err = proc.stderr.read().decode(errors="replace")
    proc.wait()
    pt_branches.last_stderr = proc.err


def symbolize(exe, addr):
    try:
        out = subprocess.run(["addr2line", "-f", "-C", "-i", "-e", exe, addr.decode()],
                             capture_output=True, check=True).stdout.decode(errors="replace").split("\n")
        return " <- ".join(f"{out[k]} ({out[k + 1]})" for k in range(0, len(out) - 1, 2))
    except (OSError, subprocess.CalledProcessError):
        return "?"


def pt_first_difference(perf, exe, data_a, keys_a, data_b, keys_b, thread, start):
    """Prints the first differing branch of a thread, with source locations."""
    def stream(data, keys):
        n = 0
        for _, tid, ip, to in pt_branches(perf, data):
            if keys.get(tid) != thread:
                continue
            if n >= start:
                yield n, ip, to
            n += 1
    for (n, ip_a, to_a), (_, ip_b, to_b) in zip(stream(data_a, keys_a), stream(data_b, keys_b)):
        if (ip_a, to_a) != (ip_b, to_b):
            print(f"    branch {n}:")
            for run, ip, to in (("run 0", ip_a, to_a), ("run 1", ip_b, to_b)):
                print(f"      {run}: {ip.decode()} => {to.decode()}")
                print(f"        from {symbolize(exe, ip)}")
            return



def pt_windows(perf, data):
    """Hashes of consecutive windows of each thread's branch stream.

    Threads are named by thread_keys(), since thread ids differ between
    runs.  Returns {thread: [window hashes]}, {tid: thread} and the stderr
    of perf.
    """
    last_comm = {}
    state = collections.defaultdict(lambda: [hashlib.blake2b(digest_size=16), 0, []])
    for comm, t, ip, to in pt_branches(perf, data):
        last_comm[t] = comm
        st = state[t]
        st[0].update(ip + b">" + to + b"\n")
        st[1] += 1
        if st[1] == PT_WINDOW:
            st[2].append(st[0].hexdigest())
            st[0], st[1] = hashlib.blake2b(digest_size=16), 0
    err = pt_branches.last_stderr
    for st in state.values():
        if st[1]:
            st[2].append(st[0].hexdigest())
    keys = thread_keys(last_comm)
    return {keys[t]: st[2] for t, st in state.items()}, keys, err


def compare_pt(perf, exe, workdir, runs):
    traces = []
    all_keys = []
    for i in range(runs):
        data = str(workdir / f"pt{i}.data")
        w, keys, err = pt_windows(perf, data)
        errors = subprocess.run([perf, "script", "-i", data, "--itrace=e"],
                                capture_output=True).stdout.decode(errors="replace").splitlines()
        if "lost" in err.lower() or errors:
            print(f"pt: run {i} lost trace data ({len(errors)} decoding errors), inconclusive:"
                  f"\n{err}{chr(10).join(errors[:5])}")
            return None
        traces.append(w)
        all_keys.append(keys)
    ok = True
    for i, t in enumerate(traces[1:], start=1):
        if set(t) != set(traces[0]):
            ok = False
            print(f"pt: run 0 vs run {i}: {len(traces[0])} vs {len(t)} threads")
        for th in sorted(set(t) & set(traces[0])):
            a, b = traces[0][th], t[th]
            first = next((k for k in range(min(len(a), len(b))) if a[k] != b[k]), None)
            if first is None and len(a) == len(b):
                continue
            ok = False
            first = first if first is not None else min(len(a), len(b))
            print(f"pt: run 0 vs run {i}, thread {th}: first divergent window {first}"
                  f" (branches {first * PT_WINDOW}..{(first + 1) * PT_WINDOW}), {len(a)} vs {len(b)} windows")
            pt_first_difference(perf, exe, str(workdir / "pt0.data"), all_keys[0], str(workdir / f"pt{i}.data"),
                                all_keys[i], th, first * PT_WINDOW)
    if ok:
        print(f"pt: {len(traces)} runs agree on {len(traces[0])} threads,"
              f" {sum(len(w) for w in traces[0].values())} windows of {PT_WINDOW} branches")
    return ok


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=int, default=2, help="number of runs to compare (default: 2)")
    parser.add_argument("--match", action="append", default=[],
                        help="regular expression; output lines matching it must be equal in all runs (e.g. a"
                             " digest the program prints); implies the 'output' oracle")
    parser.add_argument("--oracle", action="append", choices=["summary", "output", "coverage", "pt"],
                        help="oracle to compare runs with; may be repeated (default: summary)")
    parser.add_argument("--workdir", help="directory for logs and traces (default: a new temporary directory)")
    parser.add_argument("--cwd", help="directory to run the command in (default: a fresh one per run)")
    parser.add_argument("--llvm-profdata", default=shutil.which("llvm-profdata") or "llvm-profdata")
    parser.add_argument("--perf", default=shutil.which("perf") or "perf")
    parser.add_argument("--pt-aux", default="4M",
                        help="Intel PT AUX buffer size per thread; larger buffers lose less trace data but are"
                             " limited by RLIMIT_MEMLOCK and kernel.perf_event_mlock_kb (default: 4M)")
    parser.add_argument("--pt-all-code", action="store_true",
                        help="trace all user code, not only the executable's own (the dynamic loader and"
                             " libc differ between runs because of the environment and the pid)")
    parser.add_argument("--keep-aslr", action="store_true",
                        help="do not disable address space layout randomization (the pt oracle needs it off)")
    parser.add_argument("--allow-failure", action="store_true",
                        help="compare runs even if the command exits with a non-zero status")
    parser.add_argument("cmd", nargs=argparse.REMAINDER, help="command to run, after --")
    args = parser.parse_args()
    cmd = args.cmd[1:] if args.cmd[:1] == ["--"] else args.cmd
    if not cmd:
        parser.error("no command given")
    oracles = args.oracle or ["summary"]
    if args.match and "output" not in oracles:
        oracles.append("output")
    workdir = pathlib.Path(args.workdir or tempfile.mkdtemp(prefix="determinism-"))
    workdir.mkdir(parents=True, exist_ok=True)
    print(f"workdir: {workdir}")

    # Every run sees the same environment, paths and working directory, so
    # that they do not make the runs differ; outputs are moved aside after
    # each run.
    exe = shutil.which(cmd[0]) or cmd[0]
    cur = workdir / "current"
    logs = []
    for i in range(args.runs):
        if cur.exists():
            shutil.rmtree(cur)
        (cur / "cov").mkdir(parents=True)
        (cur / "cwd").mkdir()
        env = dict(os.environ)
        wrapper = [] if args.keep_aslr else ["setarch", "-R"]
        if "coverage" in oracles:
            env["LLVM_PROFILE_FILE"] = str(cur / "cov" / "default.profraw")
        if "pt" in oracles:
            # No timing packets: they are not needed to compare control flow,
            # and the bandwidth they take makes the tracer overflow and drop
            # data.
            pt = [args.perf, "record", "-q", "-e", "intel_pt/tsc=0,mtc=0,cyc=0/u", "--per-thread", f"-m,{args.pt_aux}",
                  "-o", str(cur / "pt.data")]
            if not args.pt_all_code:
                pt += ["--filter", f"filter * @ {os.path.realpath(exe)}"]
            wrapper = pt + ["--"] + wrapper
        cwd = args.cwd or str(cur / "cwd")
        log = workdir / f"run{i}.log"
        rc = run(cmd, env, cwd, log, wrapper)
        (cur / "cov").rename(workdir / f"cov{i}")
        if (cur / "pt.data").exists():
            (cur / "pt.data").rename(workdir / f"pt{i}.data")
        print(f"run {i}: exit status {rc}, log {log}")
        if rc != 0 and not args.allow_failure:
            print("command failed; use --allow-failure to compare anyway")
            return 2
        logs.append(log)

    ok = True
    inconclusive = False
    if "summary" in oracles:
        ok &= compare_summaries(logs)
    if "output" in oracles:
        ok &= compare_output(logs, args.match)
    if "coverage" in oracles:
        ok &= compare_coverage(args.llvm_profdata, workdir, args.runs)
    if "pt" in oracles:
        pt_ok = compare_pt(args.perf, os.path.realpath(exe), workdir, args.runs)
        if pt_ok is None:
            inconclusive = True
        else:
            ok &= pt_ok
    if not ok:
        print("NOT DETERMINISTIC")
        return 1
    if inconclusive:
        print("INCONCLUSIVE")
        return 3
    print("DETERMINISTIC")
    return 0


if __name__ == "__main__":
    sys.exit(main())
