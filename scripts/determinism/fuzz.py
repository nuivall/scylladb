#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Coverage-guided exploration of schedules.

Runs a seastar program in --sim-mode deterministic again and again, each
time with a different stream of decisions (task order, preemption, I/O and
message delivery, timer jitter; see
docs/dev/deterministic-runtime.md), in the style of AFL:

* every run is described by a repro file (seed, chaos level, build, and
  optionally overrides of single decisions), and writes the repro file of
  what it did, with the decision hash each shard ended with;
* a new input is a fresh seed at a random chaos level, or a corpus entry
  with a few decisions overridden (positions picked from its decision
  log);
* behaviour is LLVM coverage (counters that became non-zero, bucketed),
  when the binary is built with -fprofile-instr-generate; otherwise the
  distinct values of --signal, a regular expression on the output;
* a run that exits with a non-zero status, or prints a line matching
  --failure, is saved with its repro file and a replay.sh that runs the
  same command with --sim-repro, which reproduces the run exactly (and
  fails loudly if it does not).

Example:

    scripts/determinism/fuzz.py --workdir /tmp/fz --runs 200 -- \\
        build/release/test/raft/randomized_nemesis_test --run_test=basic_generator_test -- \\
        --smp 1 -m 1G --overprovisioned --random-seed 42
"""

import argparse
import collections
import os
import pathlib
import random
import re
import shlex
import shutil
import struct
import subprocess
import sys
import time

RECORD = struct.Struct("<BQQqQ")  # stream, value, global seq, virtual ns, free memory -- see seastar/src/core/sim.cc
# As seastar names them; "fault" and "nemesis" are unused (no faults any more), kept so that the
# stream numbers do not change.
STREAMS = ["tasks", "preempt", "smp", "io", "timers", "fault", "user", "schedule", "net", "nemesis"]
CHAOS_LEVELS = [0, 0.1, 0.25, 0.5, 0.75, 1]


def read_log(path):
    """Decisions of one shard, as (stream name, index within the stream)."""
    data = pathlib.Path(path).read_bytes()
    counts = collections.Counter()
    out = []
    for i in range(0, len(data) - RECORD.size + 1, RECORD.size):
        s = RECORD.unpack_from(data, i)[0]
        out.append((STREAMS[s], counts[s]))
        counts[s] += 1
    return out


def log_files(prefix):
    p = pathlib.Path(prefix)
    return sorted(p.parent.glob(p.name + ".*"), key=lambda f: int(f.suffix[1:]))


class Coverage:
    """Set of LLVM coverage counters seen non-zero, bucketed by count."""

    def __init__(self, llvm_profdata):
        self.llvm_profdata = llvm_profdata

    def features(self, profraw_dir):
        raws = [str(p) for p in pathlib.Path(profraw_dir).glob("*.profraw")]
        if not raws:
            return None
        out = pathlib.Path(profraw_dir) / "merged.profdata"
        subprocess.run([self.llvm_profdata, "merge", "-o", str(out)] + raws, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        text = subprocess.run([self.llvm_profdata, "show", "--all-functions", "--counts", str(out)],
                              check=True, capture_output=True).stdout
        features = set()
        name = None
        for line in text.splitlines():
            line = line.strip()
            if line.endswith(b":") and not line.startswith((b"Hash", b"Counters", b"Function count", b"Block counts")):
                name = line[:-1]
            elif line.startswith(b"Block counts:") and name is not None:
                counts = line[len(b"Block counts:"):].strip(b" []").split(b",")
                for i, c in enumerate(counts):
                    c = c.strip()
                    if c and c != b"0":
                        # Bucket the count like AFL, so that loops running
                        # more often also count as new behaviour.
                        features.add((name, i, min(int(c), 128).bit_length()))
        return features


def run_once(cmd, workdir, sim_args, timeout):
    for d in ("cwd", "cov"):
        if (workdir / d).exists():
            shutil.rmtree(workdir / d)
        (workdir / d).mkdir(parents=True)
    for f in log_files(workdir / "log"):
        f.unlink()
    repro_out = workdir / "repro.out"
    repro_out.unlink(missing_ok=True)
    # SEASTAR_SIM_CLOCK: virtual time from the first clock read (see
    # seastar/src/core/sim.cc).
    env = dict(os.environ, LLVM_PROFILE_FILE=str(workdir / "cov" / "%p-%m.profraw"), SEASTAR_SIM_CLOCK="1")
    args = cmd + sim_args + ["--sim-repro-out", str(repro_out), "--sim-decision-log", str(workdir / "log")]
    start = time.monotonic()
    try:
        proc = subprocess.run(args, cwd=workdir / "cwd", env=env, capture_output=True, timeout=timeout)
        rc, out = proc.returncode, proc.stdout + proc.stderr
    except subprocess.TimeoutExpired as e:
        rc, out = "timeout", (e.stdout or b"") + (e.stderr or b"")
    return rc, out, time.monotonic() - start


def mutate(repro_text, logs, rng):
    """Adds overrides of a few decisions to a repro file."""
    lines = [line for line in repro_text.splitlines() if not line.startswith("expect ")]
    shards = [s for s, decisions in enumerate(logs) if decisions]
    if not shards:
        return "\n".join(lines) + "\n"
    shard = rng.choice(shards)
    decisions = logs[shard]
    for _ in range(rng.choice([1, 1, 2, 4, 16])):
        stream, index = rng.choice(decisions)
        lines.append(f"override {shard} {stream} {index} {rng.getrandbits(64):016x}")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--runs", type=int, default=100, help="number of runs (default: 100)")
    parser.add_argument("--time", type=float, default=0, help="stop after this many seconds (default: no limit)")
    parser.add_argument("--timeout", type=float, default=300, help="per-run timeout in seconds; a timeout is a failure")
    parser.add_argument("--rng-seed", type=int, default=None, help="seed of the fuzzer itself")
    parser.add_argument("--chaos", type=float, action="append",
                        help="chaos level(s) to pick from for fresh seeds (default: several from 0 to 1)")
    parser.add_argument("--signal", help="regular expression; without coverage, a run is interesting if the"
                                         " text it matches was not seen before")
    parser.add_argument("--failure", help="regular expression; a matching output line is a failure")
    parser.add_argument("--stop-on-failure", action="store_true", help="stop at the first failure")
    parser.add_argument("--llvm-profdata", default=shutil.which("llvm-profdata") or "llvm-profdata")
    parser.add_argument("cmd", nargs=argparse.REMAINDER, help="command to run, after --")
    args = parser.parse_args()
    cmd = args.cmd[1:] if args.cmd[:1] == ["--"] else args.cmd
    if not cmd:
        parser.error("no command given")
    cmd[0] = os.path.realpath(shutil.which(cmd[0]) or cmd[0])
    rng = random.Random(args.rng_seed)
    chaos_levels = args.chaos or CHAOS_LEVELS
    workdir = pathlib.Path(args.workdir).resolve()
    (workdir / "corpus").mkdir(parents=True, exist_ok=True)
    (workdir / "failures").mkdir(exist_ok=True)
    coverage = Coverage(args.llvm_profdata)
    signal = re.compile(args.signal.encode()) if args.signal else None
    failure = re.compile(args.failure.encode()) if args.failure else None

    seen = set()
    corpus = []  # (repro text, decision logs)
    failures = 0
    start = time.monotonic()
    n = -1
    for n in range(args.runs):
        if args.time and time.monotonic() - start > args.time:
            break
        if corpus and rng.random() < 0.7:
            base, logs, base_name = rng.choice(corpus)
            repro_in = workdir / "repro.in"
            repro_in.write_text(mutate(base, logs, rng))
            sim_args = ["--sim-repro", str(repro_in)]
            origin = f"mutation of {base_name}"
        else:
            seed, chaos = rng.getrandbits(32), rng.choice(chaos_levels)
            sim_args = ["--sim-mode", "deterministic", "--sim-seed", str(seed), "--sim-chaos", str(chaos)]
            origin = f"seed {seed} chaos {chaos}"
        rc, out, elapsed = run_once(cmd, workdir, sim_args, args.timeout)

        failed = rc != 0 or (failure is not None and failure.search(out))
        features = coverage.features(workdir / "cov")
        if features is None and signal is not None:
            features = {m.group(0) for m in signal.finditer(out)}
        new = (features or set()) - seen
        seen |= features or set()
        repro_out = workdir / "repro.out"

        def save(dest):
            dest.mkdir(parents=True, exist_ok=True)
            if repro_out.exists():
                shutil.copy(repro_out, dest / "repro")
            (dest / "output.txt").write_bytes(out)
            (dest / "replay.sh").write_text(
                f"#!/bin/sh\n# {origin}, exit status {rc}\n"
                f"cd \"$(mktemp -d)\" && SEASTAR_SIM_CLOCK=1 exec {' '.join(shlex.quote(a) for a in cmd)}"
                f" --sim-repro {shlex.quote(str(dest / 'repro'))} \"$@\"\n")
            (dest / "replay.sh").chmod(0o755)
            return dest

        if failed:
            failures += 1
            dest = save(workdir / "failures" / f"{n:06d}")
            checked = repro_out.exists() and "\nexpect " in repro_out.read_text()
            note = "" if checked else " (the run did not exit cleanly, so replay cannot check its final hashes)"
            print(f"[{n}] FAILURE (exit {rc}, {origin}, {elapsed:.1f}s): {dest / 'replay.sh'}{note}", flush=True)
            if args.stop_on_failure:
                break
        elif new and repro_out.exists():
            dest = save(workdir / "corpus" / f"{n:06d}")
            logs = [read_log(f) for f in log_files(workdir / "log")]
            corpus.append((repro_out.read_text(), logs, dest.name))
            print(f"[{n}] new behaviour (+{len(new)}, total {len(seen)}, corpus {len(corpus)}, {origin},"
                  f" {elapsed:.1f}s)", flush=True)
    print(f"done: {n + 1} runs, {len(corpus)} in corpus, {len(seen)} features, {failures} failures"
          f" in {time.monotonic() - start:.0f}s")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
