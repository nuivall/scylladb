#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Active path exploration of Python tests from snapshots: per test, a tree
of CRIU checkpoints (see test_branch.py) grown towards new behaviour.

  - Run the test under chaos; checkpoint it --after seconds into its body.
  - At each level, restore the current checkpoint as --width branches, each
    with a new salt (so different chaos decisions: reactor stalls, slow
    network windows, task order, ...).  Each branch runs --step seconds, is
    checkpointed again, and continues from that checkpoint to the end of
    the test, which gives its outcome and its nodes' edge coverage (needs a
    --sim-coverage build).
  - The next level starts from the checkpoint of the branch that reached the
    most coverage new to this test (edges, or new AFL count buckets of
    them); without coverage, from the slowest branch.
  - Up to --levels levels, or until no branch could be checkpointed (the
    test ended).

A branch that fails is a finding; <work dir>/report.md lists each with its
path (checkpoints and salts), and its checkpoint is kept to restore again.
Tests that need LDAP, toxiproxy or the S3 services are out of scope.

Example:

    scripts/determinism/path_explore.py --mode dev --work-dir ~/drm-work/px \\
        --ids-file ids.txt --parallel 4 --chaos 1.0
"""

import argparse
import concurrent.futures
import json
import pathlib
import random
import shutil
import struct
import subprocess
import sys
import time
import traceback

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import test_branch  # noqa: E402


def coverage(run):
    """The (edge, AFL bucket) pairs the session's nodes reached, as ints."""
    out = set()
    for f in run.glob("cov/*.cov"):
        data = f.read_bytes()
        for i in range(0, len(data) - 4, 5):
            edge, bits = struct.unpack_from("<IB", data, i)
            for b in range(8):
                if bits & (1 << b):
                    out.add(edge * 8 + b)
    return out


def explore(test, work, args, seed):
    rng = random.Random(seed)
    chaos = f"{seed}:{args.chaos}"
    after = round(rng.uniform(args.min_after, args.max_after), 1)
    t0 = time.monotonic()
    rec = {"test": test, "seed": seed, "chaos": chaos, "after": after, "levels": [], "findings": []}
    try:
        session = test_branch.Session(work, test, args.mode, chaos, args.timeout, coverage=True)
    except RuntimeError as e:
        rec["error"] = str(e)
        return rec
    time.sleep(after)
    root = work / "c0"
    if not session.checkpoint(root):
        rec["error"] = "ended before the first checkpoint"
        test_branch.kill_by_path(session.run)
        return rec
    virgin = set()
    current, path = root, [f"c0 ({after}s)"]
    salt = 0
    for level in range(args.levels):
        children = []
        for k in range(args.width):
            salt += 1
            b = {"level": level, "salt": salt}
            if not session.restore(current, salt, f"restore-{salt}.log"):
                b["outcome"] = "restore failed"
                children.append(b)
                continue
            tb = time.monotonic()
            time.sleep(args.step)
            child = work / f"c{salt}"
            # Checkpoint the branch further in, and continue from there.
            if session.checkpoint(child):
                b["checkpoint"] = str(child)
                if not session.restore(child, salt, f"resume-{salt}.log"):
                    b["outcome"] = "restore failed"
                    children.append(b)
                    continue
            b["outcome"], b["message"] = session.finish()
            b["seconds"] = round(time.monotonic() - tb, 1)
            cov = coverage(session.run)
            b["new"] = len(cov - virgin)
            virgin |= cov
            children.append(b)
            if b["outcome"] not in ("passed", "skipped"):
                kept = work / f"branch-{salt}"
                test_branch.copy_tree(session.run, kept)
                rec["findings"].append(dict(b, path=path + [f"salt {salt}"], files=str(kept)))
        rec["levels"].append(children)
        # Deeper from the most novel (or, without coverage, slowest) branch
        # that could be checkpointed.
        nexts = [c for c in children if c.get("checkpoint")]
        if not nexts:
            break
        best = max(nexts, key=lambda c: (c.get("new", 0), c.get("seconds", 0)))
        current = pathlib.Path(best["checkpoint"])
        path = path + [f"salt {best['salt']} +{args.step}s"]
    rec["seconds"] = round(time.monotonic() - t0)
    rec["edges"] = len(virgin)
    return rec


def run_one(job):
    test, work, args, seed = job
    try:
        rec = explore(test, work, args, seed)
    except Exception:
        rec = {"test": test, "seed": seed, "error": traceback.format_exc()[-500:]}
    finally:
        test_branch.kill_by_path(work / "run")
    # Keep only what findings need.
    if not rec.get("findings"):
        subprocess.run(["sudo", "rm", "-rf", str(work)])
    else:
        for c in work.glob("c*"):
            if not any(str(c) in json.dumps(f) for f in rec["findings"]):
                subprocess.run(["sudo", "rm", "-rf", str(c)])
    return rec


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ids-file", required=True, help="pytest node ids, one per line")
    parser.add_argument("--mode", default="dev")
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--chaos", type=float, default=1.0)
    parser.add_argument("--levels", type=int, default=3)
    parser.add_argument("--width", type=int, default=4)
    parser.add_argument("--step", type=float, default=5, help="seconds between a checkpoint and the next level's")
    parser.add_argument("--min-after", type=float, default=2)
    parser.add_argument("--max-after", type=float, default=15)
    parser.add_argument("--parallel", type=int, default=2, help="tests explored at once")
    parser.add_argument("--rng-seed", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=900, help="per branch")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir).resolve()
    work.mkdir(parents=True, exist_ok=True)
    ids = [line.strip() for line in pathlib.Path(args.ids_file).read_text().splitlines() if line.strip()]
    rng = random.Random(args.rng_seed)
    rng.shuffle(ids)
    jobs = [(t, work / f"t{k:04d}", args, rng.randrange(1, 1 << 20)) for k, t in enumerate(ids)]
    results = work / "results.jsonl"
    done = set()
    if args.resume and results.exists():
        done = {json.loads(line)["test"] for line in results.read_text().splitlines()}
    jobs = [j for j in jobs if j[0] not in done]
    print(f"{len(ids)} tests, {len(done)} done before", flush=True)
    with concurrent.futures.ThreadPoolExecutor(args.parallel) as pool:
        for n, rec in enumerate(pool.map(run_one, jobs), 1):
            with open(results, "a") as f:
                f.write(json.dumps(rec) + "\n")
            outcomes = [[c.get("outcome") for c in lvl] for lvl in rec.get("levels", [])]
            print(f"[{n}/{len(jobs)}] {rec['test']} seed={rec['seed']} {outcomes or rec.get('error', '')[:150]} "
                  f"edges={rec.get('edges')} findings={len(rec.get('findings', []))} {rec.get('seconds')}s", flush=True)
            write_report(work, results)
    return 0


def write_report(work, results):
    recs = [json.loads(line) for line in results.read_text().splitlines()]
    explored = [r for r in recs if r.get("levels")]
    lines = ["# Path exploration from snapshots", "",
             f"{len(recs)} tests; {len(explored)} explored; "
             f"{sum(len(lvl) for r in explored for lvl in r['levels'])} branches; "
             f"{sum(len(r['findings']) for r in recs if r.get('findings'))} failing branches.", "",
             "## Failing branches", ""]
    for r in recs:
        for f in r.get("findings", []):
            lines += [f"### {r['test']}", "",
                      f"- chaos {r['chaos']}; path: {' -> '.join(f['path'])}; {f['outcome']}",
                      f"- files: {f['files']}; checkpoint: {f.get('checkpoint', '-')}",
                      "", "```", (f.get("message") or "")[:800], "```", ""]
    lines += ["## Not explored", ""]
    for r in recs:
        if not r.get("levels"):
            lines.append(f"- {r['test']}: {(r.get('error') or '').splitlines()[-1:] }")
    (work / "report.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    sys.exit(main())
