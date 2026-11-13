#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Run test binaries under --sim-mode deterministic across seeds and chaos
levels, and report which runs fail or hang.

Each test is run once in normal mode as a baseline; a test that fails
there is reported as such and skipped.  Every deterministic run writes a
repro file; failing and hanging runs keep theirs, with a replay.sh, so
each finding reproduces exactly.

Example:

    scripts/determinism/sweep.py --workdir /tmp/sweep --seeds 20 \\
        build/dev/seastar/tests/unit/*_test -- -c 2 -m 1G --overprovisioned
"""

import argparse
import concurrent.futures
import os
import pathlib
import shlex
import shutil
import subprocess
import sys


def run(argv, cwd, timeout, sim=False):
    cwd.mkdir(parents=True, exist_ok=True)
    # SEASTAR_SIM_CLOCK: virtual time from the first clock read (see
    # seastar/src/core/sim.cc).
    env = dict(os.environ, SEASTAR_SIM_CLOCK="1") if sim else None
    try:
        p = subprocess.run(argv, cwd=cwd, capture_output=True, timeout=timeout, env=env)
        return p.returncode, p.stdout + p.stderr
    except subprocess.TimeoutExpired as e:
        return "hang", (e.stdout or b"") + (e.stderr or b"")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--seeds", type=int, default=10, help="seeds per test and chaos level (default: 10)")
    parser.add_argument("--chaos", type=float, action="append", help="chaos levels (default: 0, 0.5, 1)")
    parser.add_argument("--timeout", type=float, default=120, help="per-run timeout in seconds")
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("args", nargs=argparse.REMAINDER, help="test binaries, then -- and arguments for all of them")
    args = parser.parse_args()
    if "--" in args.args:
        i = args.args.index("--")
        tests, common = args.args[:i], args.args[i + 1:]
    else:
        tests, common = args.args, []
    chaos_levels = args.chaos or [0, 0.5, 1]
    workdir = pathlib.Path(args.workdir).resolve()

    def baseline(test):
        name = pathlib.Path(test).name
        rc, _ = run([os.path.realpath(test)] + common, workdir / "baseline" / name, args.timeout)
        shutil.rmtree(workdir / "baseline" / name, ignore_errors=True)
        return test, rc

    with concurrent.futures.ThreadPoolExecutor(args.jobs) as ex:
        base = dict(ex.map(baseline, tests))
    good = [t for t in tests if base[t] == 0]
    for t in tests:
        if base[t] != 0:
            print(f"SKIP {pathlib.Path(t).name}: fails without --sim-mode ({base[t]})", flush=True)

    def sim_run(job):
        test, chaos, seed = job
        name = pathlib.Path(test).name
        d = workdir / "runs" / f"{name}-c{chaos}-s{seed}"
        exe = os.path.realpath(test)
        argv = [exe] + common + ["--sim-mode", "deterministic", "--sim-seed", str(seed), "--sim-chaos", str(chaos),
                                 "--sim-repro-out", str(d / "repro")]
        d.mkdir(parents=True, exist_ok=True)
        rc, out = run(argv, d / "cwd", args.timeout, sim=True)
        if rc == 0:
            shutil.rmtree(d)
            return name, chaos, seed, rc
        (d / "output.txt").write_bytes(out)
        (d / "replay.sh").write_text(f"#!/bin/sh\ncd \"$(mktemp -d)\" && SEASTAR_SIM_CLOCK=1 exec {shlex.quote(exe)} "
                                     + " ".join(shlex.quote(a) for a in common)
                                     + f" --sim-repro {shlex.quote(str(d / 'repro'))} \"$@\"\n")
        (d / "replay.sh").chmod(0o755)
        return name, chaos, seed, rc

    jobs = [(t, c, s) for t in good for c in chaos_levels for s in range(1, args.seeds + 1)]
    results = {}
    with concurrent.futures.ThreadPoolExecutor(args.jobs) as ex:
        for name, chaos, seed, rc in ex.map(sim_run, jobs):
            results.setdefault(name, []).append((chaos, seed, rc))
            if rc != 0:
                print(f"{'HANG' if rc == 'hang' else 'FAIL'} {name} chaos={chaos} seed={seed} (exit {rc}):"
                      f" {workdir / 'runs' / f'{name}-c{chaos}-s{seed}' / 'replay.sh'}", flush=True)
    bad = 0
    for name, rs in sorted(results.items()):
        n_bad = sum(1 for _, _, rc in rs if rc != 0)
        bad += n_bad
        print(f"{name}: {len(rs) - n_bad}/{len(rs)} passed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
