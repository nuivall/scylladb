#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Hunt for Python tests that are not robust to timing: run them through
test.py in rounds where every node runs in seastar's chaos mode (--sim-mode
chaos: task order, extra preemptions, delayed cross-shard and I/O delivery,
timer jitter, reactor stalls and slow network windows of up to seconds,
decided from a seed, on real time and the real network; see
test/pylib/scylla_server.py sim_chaos_options()).  Each test that fails
under chaos is rerun under load, with its seed and without chaos: one that
fails only with chaos likely leans on timing (a missing wait, an assumed
order, a too-short timeout).  Everything goes into <work dir>/report.json
and report.md.

Example:

    scripts/determinism/flaky_hunt.py --mode release --work-dir /tmp/flaky \\
        --sample 20 --seeds 1,2,3,4 --chaos 0.5 test/cluster
"""

import argparse
import json
import os
import pathlib
import random
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

REPO = pathlib.Path(__file__).resolve().parents[2]


def list_test_files(mode, paths):
    out = subprocess.run([sys.executable, "test.py", "--mode", mode, "--list", *paths], cwd=REPO,
                         capture_output=True, text=True).stdout
    files = sorted({line.split("::")[0] for line in out.splitlines() if "::" in line})
    return [f if f.startswith("test/") else f"test/{f}" for f in files]


def run_round(args, name, tests, chaos_spec, repeat=1):
    """Runs the tests through test.py; returns {test id: (outcome, message)}.
    With --resume, a round whose report exists is read, not run again."""
    tmp = pathlib.Path(args.work_dir) / f"round-{name}"
    if args.resume and list(tmp.glob("report/*.xml")):
        results = parse_round(tmp)
        print(f"round {name}: {len(results)} cases (from an earlier run)", flush=True)
        return results
    env = dict(os.environ)
    env.pop("SCYLLA_TEST_SIM_CHAOS", None)
    if chaos_spec:
        env["SCYLLA_TEST_SIM_CHAOS"] = chaos_spec
    cmd = [sys.executable, "test.py", "--mode", args.mode, "-j", str(args.jobs), "--tmpdir", str(tmp),
           "--timeout", str(args.timeout), *(["--repeat", str(repeat)] if repeat > 1 else []), *tests]
    t0 = time.monotonic()
    with open(pathlib.Path(args.work_dir) / f"round-{name}.log", "w") as log:
        subprocess.run(cmd, cwd=REPO, env=env, stdout=log, stderr=subprocess.STDOUT)
    results = parse_round(tmp)
    print(f"round {name}: {len(results)} cases, "
          f"{sum(1 for o, _ in results.values() if o == 'failed')} failed, {time.monotonic() - t0:.0f}s", flush=True)
    return results


def parse_round(tmp):
    results = {}
    for xml in tmp.glob("report/*.xml"):
        for case in ET.parse(xml).getroot().iter("testcase"):
            test_id = f"{case.get('classname')}::{case.get('name')}"
            # Repeats of a case (test.py --repeat) are <name>.<mode>.<n>:
            # keep them apart.
            failure = case.find("failure")
            if failure is None:
                failure = case.find("error")
            if case.find("skipped") is not None:
                results[test_id] = ("skipped", "")
            elif failure is not None:
                msg = (failure.get("message") or failure.text or "").strip()
                results[test_id] = ("failed", msg[:2000])
            else:
                results[test_id] = ("passed", "")
    return results


def node_id(test_id, mode):
    """The pytest node id of a junit test id (classname::name): classname is
    the dotted module path (cluster.test_x), with the class last for a test
    in a class (cluster.dtest.auth_test.TestAuth); test.py names cases
    <name>.<mode>.<repeat>, pytest wants <name>."""
    classname, name = test_id.split("::", 1)
    name = re.sub(rf"\.{re.escape(mode)}\.\d+$", "", name)
    parts = classname.split(".")
    for k in range(len(parts), 0, -1):
        path = "test/" + "/".join(parts[:k]) + ".py"
        if (REPO / path).is_file():
            return "::".join([path, *parts[k:], name])
    return f"test/{'/'.join(parts)}.py::{name}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("paths", nargs="*", help="test files or directories (as test.py takes them)")
    parser.add_argument("--ids-file", help="run these test ids (file::name, one per line) instead of the paths")
    parser.add_argument("--mode", default="release")
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--sample", type=int, default=0, help="a random sample of this many test files (0: all)")
    parser.add_argument("--rng-seed", type=int, default=1)
    parser.add_argument("--seeds", default="1,2,3", help="chaos seeds, one round each")
    parser.add_argument("--chaos", default="0.5", help="chaos level of the rounds")
    parser.add_argument("--retries", type=int, default=4,
                        help="copies run at once (under load, as in the rounds) of each chaos-only failure, with its"
                             " seed and without chaos")
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--baseline", action="store_true",
                        help="also run every test once without chaos first, and count only the failures of tests that"
                             " passed it")
    parser.add_argument("--resume", action="store_true", help="reuse the rounds an earlier run finished")
    args = parser.parse_args()

    work = pathlib.Path(args.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    if args.ids_file:
        files = [line.strip() for line in pathlib.Path(args.ids_file).read_text().splitlines() if line.strip()]
    else:
        files = list_test_files(args.mode, args.paths)
    if args.sample and args.sample < len(files):
        files = sorted(random.Random(args.rng_seed).sample(files, args.sample))
    (work / "tests.txt").write_text("".join(f + "\n" for f in files))
    print(f"{len(files)} test files", flush=True)

    # Optional: the reruns without chaos tell chaos-only failures apart.
    baseline = run_round(args, "baseline", files, None) if args.baseline else {}
    chaos_rounds = {}
    for seed in args.seeds.split(","):
        chaos_rounds[seed] = run_round(args, f"seed{seed}", files, f"{seed}:{args.chaos}")

    # Failures under some seed (and, with --baseline, not without chaos).
    suspects = {}
    for seed, results in chaos_rounds.items():
        for test_id, (outcome, msg) in results.items():
            if outcome == "failed" and (not args.baseline or baseline.get(test_id, ("missing", ""))[0] == "passed"):
                suspects.setdefault(test_id, []).append({"seed": seed, "message": msg})

    # How often does each fail again with its (first) failing seed, and
    # without chaos?
    report = []
    for test_id, failures in sorted(suspects.items()):
        seed = failures[0]["seed"]
        node = node_id(test_id, args.mode)
        # Reruns under load, as the rounds ran: several copies at once.
        base = re.sub(r"\.\d+$", "", test_id)

        def outcomes(results):
            return [o for t, (o, _) in sorted(results.items()) if re.sub(r"\.\d+$", "", t) == base]
        again = outcomes(run_round(args, f"retry-{len(report)}", [node], f"{seed}:{args.chaos}", repeat=args.retries))
        plain = outcomes(run_round(args, f"plain-{len(report)}", [node], None, repeat=args.retries))
        report.append({"test": test_id, "failures": failures, "retry_with_seed": again, "retry_without_chaos": plain})
        (work / "report.json").write_text(json.dumps({"baseline_failed": sorted(
            t for t, (o, _) in baseline.items() if o == "failed"), "suspects": report}, indent=2))

    lines = [f"# Chaos flakiness hunt ({args.mode}, chaos {args.chaos}, seeds {args.seeds})", "",
             f"{len(files)} tests" + (f", {len(baseline)} test cases; "
             f"{sum(1 for o, _ in baseline.values() if o == 'failed')} failed without chaos (not counted)."
             if args.baseline else "."), ""]
    for r in report:
        lines += [f"## {r['test']}", "",
                  f"- failed under chaos seeds: {', '.join(f['seed'] for f in r['failures'])}",
                  f"- rerun with seed {r['failures'][0]['seed']}: {r['retry_with_seed']}",
                  f"- rerun without chaos: {r['retry_without_chaos']}",
                  "", "```", r["failures"][0]["message"][:1500], "```", ""]
    (work / "report.md").write_text("\n".join(lines))
    (work / "report.json").write_text(json.dumps({"baseline_failed": sorted(
        t for t, (o, _) in baseline.items() if o == "failed"), "suspects": report}, indent=2))
    print(f"{len(report)} chaos-only failures; report in {work / 'report.md'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
