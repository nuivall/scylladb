#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Coverage-guided exploration of schedules and faults.

Runs a seastar program in --sim-mode deterministic again and again, each
time with a different stream of decisions (task order, preemption, I/O and
message delivery, timer jitter, fault injection; see
docs/dev/deterministic-runtime.md), in the style of AFL:

* the corpus holds decision sources -- a seed, optionally with a recorded
  tape -- that reached new behaviour;
* a new input is a fresh seed, or a corpus tape with some decisions
  changed (replay follows the tape until the run diverges from it, then
  continues from the seed) or cut short;
* behaviour is LLVM coverage (counters that became non-zero), when the
  binary is built with -fprofile-instr-generate; otherwise the distinct
  values of --signal, a regular expression on the output;
* a run that exits with a non-zero status, or prints a line matching
  --failure, is saved with its tapes and a command line that replays it.

Since runs are deterministic, every saved failure reproduces.

Example:

    scripts/determinism/fuzz.py --workdir /tmp/fz --runs 200 -- \\
        build/dev/test/raft/randomized_nemesis_test --run_test=basic_generator_test -- \\
        --smp 1 -m 1G --overprovisioned --random-seed 42
"""

import argparse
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

RECORD = struct.Struct("<BQ")  # stream, value -- see seastar/src/core/sim.cc


def read_tape(path):
    data = pathlib.Path(path).read_bytes()
    return [RECORD.unpack_from(data, i) for i in range(0, len(data) - RECORD.size + 1, RECORD.size)]


def write_tape(path, records):
    with open(path, "wb") as f:
        for r in records:
            f.write(RECORD.pack(*r))


def tape_files(prefix):
    p = pathlib.Path(prefix)
    return sorted(p.parent.glob(p.name + ".*"))


class Coverage:
    """Set of LLVM coverage counters seen non-zero, as (function, index)."""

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


def run_once(cmd, workdir, seed, tape_in, tape_out, timeout):
    cwd = workdir / "cwd"
    if cwd.exists():
        shutil.rmtree(cwd)
    cwd.mkdir(parents=True)
    cov = workdir / "cov"
    if cov.exists():
        shutil.rmtree(cov)
    cov.mkdir()
    env = dict(os.environ, LLVM_PROFILE_FILE=str(cov / "%p-%m.profraw"))
    args = cmd + ["--sim-mode", "deterministic", "--sim-seed", str(seed), "--sim-tape-out", str(tape_out)]
    if tape_in:
        args += ["--sim-tape-in", str(tape_in)]
    start = time.monotonic()
    try:
        proc = subprocess.run(["setarch", "-R"] + args, cwd=cwd, env=env, capture_output=True, timeout=timeout)
        rc, out = proc.returncode, proc.stdout + proc.stderr
    except subprocess.TimeoutExpired as e:
        rc, out = "timeout", (e.stdout or b"") + (e.stderr or b"")
    return rc, out, time.monotonic() - start, args


def mutate(records, rng):
    """Changes a few decisions of one shard's tape, or cuts it short."""
    if not records:
        return records
    records = list(records)
    op = rng.random()
    if op < 0.2:
        # Keep a prefix: the rest of the run comes from the seed.
        return records[:rng.randrange(len(records))]
    for _ in range(rng.choice([1, 1, 2, 4, 16])):
        i = rng.randrange(len(records))
        stream, value = records[i]
        if rng.random() < 0.5:
            value = rng.getrandbits(64)
        else:
            # Small changes in the high bits move decide() results a little.
            value ^= 1 << rng.randrange(48, 64)
        records[i] = (stream, value)
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--runs", type=int, default=100, help="number of runs (default: 100)")
    parser.add_argument("--time", type=float, default=0, help="stop after this many seconds (default: no limit)")
    parser.add_argument("--timeout", type=float, default=300, help="per-run timeout in seconds; a timeout is a failure")
    parser.add_argument("--rng-seed", type=int, default=None, help="seed of the fuzzer itself")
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
    rng = random.Random(args.rng_seed)
    workdir = pathlib.Path(args.workdir)
    (workdir / "corpus").mkdir(parents=True, exist_ok=True)
    (workdir / "failures").mkdir(exist_ok=True)
    coverage = Coverage(args.llvm_profdata)
    signal = re.compile(args.signal.encode()) if args.signal else None
    failure = re.compile(args.failure.encode()) if args.failure else None

    seen = set()
    corpus = []  # (seed, tape prefix)
    failures = 0
    start = time.monotonic()
    for n in range(args.runs):
        if args.time and time.monotonic() - start > args.time:
            break
        seed = rng.getrandbits(32)
        tape_in = None
        origin = "seed"
        if corpus and rng.random() < 0.7:
            base_seed, base_tape = rng.choice(corpus)
            tape_in = workdir / "in" / "tape"
            (workdir / "in").mkdir(exist_ok=True)
            for f in tape_files(workdir / "in" / "tape"):
                f.unlink()
            files = tape_files(base_tape)
            victim = rng.randrange(len(files)) if files else None
            for k, f in enumerate(files):
                records = read_tape(f)
                if k == victim:
                    records = mutate(records, rng)
                write_tape(f"{tape_in}{f.suffix}", records)
            seed = base_seed if rng.random() < 0.5 else seed
            origin = f"mutation of {base_tape.parent.name}"
        tape_out = workdir / "out" / "tape"
        (workdir / "out").mkdir(exist_ok=True)
        for f in tape_files(tape_out):
            f.unlink()
        rc, out, elapsed, _ = run_once(cmd, workdir, seed, tape_in, tape_out, args.timeout)

        failed = rc != 0 or (failure is not None and failure.search(out))
        features = coverage.features(workdir / "cov")
        if features is None and signal is not None:
            features = {m.group(0) for m in signal.finditer(out)}
        new = (features or set()) - seen
        seen |= features or set()

        def save(dest):
            dest.mkdir(parents=True, exist_ok=True)
            for f in tape_files(tape_out):
                shutil.copy(f, dest / f.name)
            (dest / "output.txt").write_bytes(out)
            # The recorded tape holds every decision the run took, so it
            # replays the run on its own.
            replay = cmd + ["--sim-mode", "deterministic", "--sim-seed", str(seed)]
            (dest / "replay.sh").write_text(
                f"#!/bin/sh\n# exit status {rc}, {origin}\ncd \"$(mktemp -d)\" && exec setarch -R "
                + " ".join(shlex.quote(a) for a in replay)
                + f" --sim-tape-in {shlex.quote(str(dest / 'tape'))}\n")
            (dest / "replay.sh").chmod(0o755)
            return dest

        if failed:
            failures += 1
            dest = save(workdir / "failures" / f"{n:06d}")
            print(f"[{n}] FAILURE (exit {rc}, {origin}, {elapsed:.1f}s): {dest / 'replay.sh'}", flush=True)
            if args.stop_on_failure:
                break
        elif new:
            dest = save(workdir / "corpus" / f"{n:06d}")
            corpus.append((seed, dest / "tape"))
            print(f"[{n}] new behaviour (+{len(new)}, total {len(seen)}, corpus {len(corpus)}, {origin},"
                  f" {elapsed:.1f}s)", flush=True)
    print(f"done: {n + 1} runs, {len(corpus)} in corpus, {len(seen)} features, {failures} failures"
          f" in {time.monotonic() - start:.0f}s")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
