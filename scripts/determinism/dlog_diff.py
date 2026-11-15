#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""First diverging decision between two runs' decision logs (conductor.py
--decision-log: <run dir>/dlog/node-<n>.<shard>, records of stream u8,
value u64, sequence u64, virtual time i64, free memory u64).  Compares
stream, value and virtual time per node and shard (the global sequence
shifts as soon as any node differs).

    scripts/determinism/dlog_diff.py RUN_A/dlog RUN_B/dlog
"""

import pathlib
import struct
import sys

STREAMS = ["tasks", "preempt", "smp", "io", "timers", "fault", "user", "schedule", "net", "disruption"]
REC = struct.Struct("<BQQqQ")


def records(path):
    data = path.read_bytes()
    n = len(data) // REC.size
    return [REC.unpack_from(data, i * REC.size) for i in range(n)]


def main():
    a, b = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
    names = sorted({p.name for p in a.iterdir()} | {p.name for p in b.iterdir()})
    first = []
    for name in names:
        ra = records(a / name) if (a / name).exists() else []
        rb = records(b / name) if (b / name).exists() else []
        n = min(len(ra), len(rb))
        k = next((i for i in range(n) if (ra[i][0], ra[i][1], ra[i][3]) != (rb[i][0], rb[i][1], rb[i][3])), None)
        if k is None:
            status = "same" if len(ra) == len(rb) else f"same for {n}, then lengths {len(ra)} vs {len(rb)}"
            print(f"{name}: {status}")
            continue
        print(f"{name}: first difference at decision {k} of {len(ra)}/{len(rb)}, virtual time {ra[k][3]} / {rb[k][3]}")
        for i in range(max(0, k - 3), min(n, k + 3)):
            fa, fb = ra[i], rb[i]
            mark = ">>" if i == k else "  "
            print(f"  {mark} {i}: A {STREAMS[fa[0]] if fa[0] < len(STREAMS) else fa[0]}={fa[1]:x} t={fa[3]} seq={fa[2]}"
                  f" | B {STREAMS[fb[0]] if fb[0] < len(STREAMS) else fb[0]}={fb[1]:x} t={fb[3]} seq={fb[2]}")
        first.append((ra[k][3], name))
    if first:
        t, name = min(first)
        print(f"earliest divergence (virtual time): {name} at {t}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
