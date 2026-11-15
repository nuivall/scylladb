#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Snapshot-based exploration of Python tests: for each test, run it under
chaos, checkpoint the whole session a while into the test's body (CRIU; see
test_branch.py), and restore the checkpoint as several branches, each with
its own salt, so that each takes different chaos decisions (reactor
stalls, slow network windows, task order, ...) from the same state.  The
setup (cluster start) runs once per test.  A branch that fails is a
finding: <work dir>/report.md lists them with what replays them (test,
seed, checkpoint time, salt).

Tests that need LDAP, toxiproxy or the S3 services are out of scope (the
session runs without them) and fail at once.

Example:

    scripts/determinism/branch_hunt.py --mode release --work-dir ~/drm-work/bh1 \\
        --ids-file ids.txt --branches 4 --chaos 1.0
"""

import argparse
import json
import pathlib
import random
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ids-file", required=True, help="pytest node ids, one per line")
    parser.add_argument("--mode", default="release")
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--branches", type=int, default=4)
    parser.add_argument("--chaos", type=float, default=1.0)
    parser.add_argument("--rng-seed", type=int, default=1, help="seed of the choice of tests, chaos seeds and"
                                                                  " checkpoint times")
    parser.add_argument("--min-after", type=float, default=2)
    parser.add_argument("--max-after", type=float, default=20)
    parser.add_argument("--timeout", type=float, default=900, help="per branch")
    parser.add_argument("--resume", action="store_true", help="skip the tests an earlier run finished")
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir).resolve()
    work.mkdir(parents=True, exist_ok=True)
    ids = [line.strip() for line in pathlib.Path(args.ids_file).read_text().splitlines() if line.strip()]
    rng = random.Random(args.rng_seed)
    rng.shuffle(ids)
    results_file = work / "results.jsonl"
    done = set()
    if args.resume and results_file.exists():
        done = {json.loads(line)["test"] for line in results_file.read_text().splitlines()}
    print(f"{len(ids)} tests, {len(done)} done before", flush=True)

    for k, test in enumerate(ids):
        seed = rng.randrange(1, 1 << 20)
        after = round(rng.uniform(args.min_after, args.max_after), 1)
        if test in done:
            continue
        d = work / f"t{k:04d}"
        t0 = time.monotonic()
        out = subprocess.run([sys.executable, str(HERE / "test_branch.py"), "--mode", args.mode,
                              "--work-dir", str(d), "--after", str(after), "--branches", str(args.branches),
                              "--chaos", f"{seed}:{args.chaos}", "--timeout", str(args.timeout), test],
                             capture_output=True, text=True)
        rec = {"test": test, "dir": str(d), "seed": seed, "after": after, "exit": out.returncode,
               "seconds": round(time.monotonic() - t0)}
        try:
            rec["branches"] = json.loads((d / "results.json").read_text())["branches"]
        except (OSError, ValueError):
            rec["error"] = (out.stdout + out.stderr).strip().splitlines()[-1:] or [""]
        with open(results_file, "a") as f:
            f.write(json.dumps(rec) + "\n")
        outcomes = [b["outcome"] for b in rec.get("branches", [])]
        print(f"[{k + 1}/{len(ids)}] {test} seed={seed} after={after}s {outcomes or rec.get('error')} "
              f"{rec['seconds']}s", flush=True)
        # Keep only what a finding needs: the branches of a test where some
        # branch failed (with the checkpoint, to replay it).
        if not any(o not in ("passed", "skipped") for o in outcomes):
            subprocess.run(["sudo", "rm", "-rf", str(d)])

    write_report(work, results_file)
    return 0


def write_report(work, results_file):
    recs = [json.loads(line) for line in results_file.read_text().splitlines()]
    lines = ["# Snapshot-branch exploration", ""]
    branched = [r for r in recs if r.get("branches")]
    lines.append(f"{len(recs)} tests; {len(branched)} branched; "
                 f"{sum(len(r['branches']) for r in branched)} branches.")
    lines += ["", "## Tests with a failing branch", ""]
    for r in branched:
        failed = [b for b in r["branches"] if b["outcome"] not in ("passed", "skipped")]
        if not failed:
            continue
        lines += [f"### {r['test']}", "",
                  f"- seed {r['seed']}, checkpoint {r['after']}s into the body; branches: "
                  f"{[b['outcome'] for b in r['branches']]}",
                  f"- saved in {r['dir']} (restore a branch: test_branch.py's snap/)", ""]
        for b in failed:
            lines += [f"  - branch {b['branch']} (salt {b['branch']}): {b['outcome']}: "
                      f"{(b.get('message') or '')[:300]}"]
        lines.append("")
    lines += ["## Not branched", ""]
    for r in recs:
        if not r.get("branches"):
            lines.append(f"- {r['test']}: {' '.join(r.get('error') or [])[:200]}")
    (work / "report.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    sys.exit(main())
