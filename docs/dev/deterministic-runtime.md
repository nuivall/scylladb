# Deterministic runtime mode (experimental)

Goal: exploratory testing of Scylla in the style of FoundationDB simulation,
Redpanda R2 and Antithesis.  The space of timings and faults is searched
(at random or AFL style), and every run can be reproduced exactly.

## Status

Implemented: the seastar decision source and `--sim-mode deterministic`
(virtual time, `sim` reactor backend, shard pacer, ordered startup and
shutdown, chaos levels); simulated clusters of several processes with a
simulated network and a nemesis (partitions, connection resets, crashes
and restarts); repro files; seeded Scylla RNGs; probabilistic error
injections; the determinism checker and the fuzzer.

Verified reproducible: a release-mode Scylla cluster of 3 nodes and a
`perf-cql-raw` client (12 of 12 runs with identical decision hashes, and
replays), also under the nemesis (8 seeds with 3 to 7 crash-restarts each,
all replays exact); `randomized_nemesis_test`; seastar's `sim_workload`
(up to 4 shards), `sim_bugs` and `sim_net`.

## Decisions

Every choice the runtime makes for testing goes through a per-shard
decision source in seastar (`seastar::sim`).  Choice points draw from
named streams, each with its own generator derived from
`(seed, shard, stream, node, incarnation)`:

| stream     | what it decides                                           |
|------------|-----------------------------------------------------------|
| `tasks`    | position of a newly queued task                           |
| `preempt`  | number of preemption checks until the next preemption     |
| `smp`      | whether to deliver cross-shard messages on this poll      |
| `io`       | virtual latency of a storage I/O; reaping on this poll    |
| `timers`   | extra delay of an armed timer                             |
| `fault`    | whether a fault point (e.g. an error injection) fires     |
| `user`     | application randomness (`utils::random_seed()`), OS entropy |
| `schedule` | which shard of the simulation runs next                   |
| `net`      | simulated network: delivery latency                       |
| `nemesis`  | simulated cluster: which faults to inject, and when       |

Never add a perturbation that reads the real clock, `std::random_device`
or an unseeded RNG: it would make runs irreproducible.

## Deterministic mode

`--sim-mode deterministic --sim-seed N --sim-chaos C`:

* virtual time: `clock_gettime`, `gettimeofday` and `time` are overridden
  for the whole executable (`Seastar_SIM_CLOCK`, on in all build modes and
  with `--deterministic`; `configure.py --no-sim-clock` turns it off), so
  `std::chrono`,
  `lowres_clock`, `db_clock`, `gc_clock` all follow virtual time; an idle
  shard parks and time jumps to the earliest deadline once all shards are
  idle.  `SEASTAR_SIM_CLOCK=1` in the environment makes clocks virtual
  from the first read, before options are parsed;
* the other inputs that differ from run to run are virtualized too: OS
  entropy (`getrandom`, `getentropy`, `arc4random*`; libraries such as
  c-ares seed their generators from it), the free space of file systems
  (`statvfs`, `fstatfs`), file modification times (seastar stamps virtual
  time on every write, truncate, allocate and create), and direct I/O
  alignments (fixed, as XFS reports coarser ones for reflinked files);
* storage I/O and syscall-thread work run synchronously; completions are
  delivered after a decided virtual latency;
* shards run one at a time, the next one chosen by decision; startup and
  shutdown phases run in shard order;
* preemption: `need_preempt()` counts preemption checks and reports
  preemption after a decided number of them, sticky until the reactor
  resets the monitor, like the task quota timer does.

The chaos level `C` in [0, 1] scales the perturbations: at 0 tasks run in
FIFO order and preemption is rare; at 1 every new task is shuffled,
preemption comes within a few checks, and cross-shard delivery, I/O
reaping and timers are delayed often.  Every level is deterministic.

Events from outside the simulation (a real file descriptor becoming ready,
another thread waking a shard or freeing its memory, every shard waiting
for the outside world) make a run irreproducible; the runtime logs a
warning the first time each happens.

## Reproducing a run

A run is identified by its **repro file**: the build ids (of the
executable and its libraries), seed and parameters, optional overrides of
single decisions (`shard stream index value`, used by the fuzzer), and the
decision count and hash each shard ended with.  `--sim-repro-out FILE`
writes it; `--sim-repro FILE` (with the same command line otherwise)
replays the run, refuses a different build, and aborts if any shard ends
with a different hash, so a repro that does not reproduce fails loudly.
`SEASTAR_SIM_REPRO` and `SEASTAR_SIM_REPRO_OUT` in the environment do the
same as the options; a file without a build id and expectations just
starts a run with its seed and parameters.

Programs keep and log their command line and paths, and their lengths
change allocation sizes, which change free memory, which changes what
memory-sensitive code (e.g. LSA reclaim) does.  So a replay must run the
same command line in the same directory: the conductor passes the
simulation settings in the environment and replays in place.

## Simulated clusters

`scripts/determinism/conductor.py` runs several seastar processes (nodes)
in one simulation, through a file they all map: one virtual clock, one
pacer for all their shards, and `--network-stack sim`, a network of byte
rings in shared memory with decided delivery latency.  Nodes start one
after another.  `scripts/determinism/scylla_cluster.py` generates the
configuration of a Scylla cluster and a `perf-cql-raw` client and runs
them under the conductor:

    scripts/determinism/scylla_cluster.py --scylla build/release/scylla \
        --nodes 3 --seed 1 --run-dir /tmp/sc \
        --nemesis interval_ms=2000,partition=0.2,reset=0.2,crash=0.15
    scripts/determinism/conductor.py --replay /tmp/sc

The **nemesis** (`--nemesis`, see `nemesis()` in seastar/src/core/sim.cc)
runs the run's fault plan, the one place all faults are configured.  It
ticks at decided virtual times and may cut a node off from the others
(data and connects are held until the partition heals), reset a
connection, or crash a node: the node exits at its next turn (exit status
77), the conductor restarts it, and the simulation waits at the decided
restart time until it is back.  Each incarnation of a node has its own
seeds and repro file (`node-i.k.repro`), and a crashed incarnation's
hashes are recorded and checked too.  `targets=N` limits crashes and
partitions to nodes below N (the servers; `scylla_cluster.py` sets it).
When the client exits (`--ends-cluster`), the other nodes stop at their
next turns.  A node that exits on its own (`exit`, `_exit`) gives up its
place in the pacer.

The plan also lists **fault points**: places in the application that can
fail on purpose, i.e. Scylla's error injections (`utils/error_injection.hh`).
`faults=name[:p];...` arms them on every node at startup, and each time one
is reached `sim::fault()` decides, from the `fault` stream, whether it fires
(with chance `p`, default `fault_probability`).  `scylla_cluster.py`
expands `faults=default` to points on the write path, flushes, gossip and
topology (`DEFAULT_FAULT_POINTS`).  No fault of the plan strikes before
`start_ms` (`scylla_cluster.py` sets it to when the client starts, after
the cluster has formed), and every fault is logged as a `nemesis:` line,
which the explorer counts.

The plan's storage and clock faults need no fault points: `disk_error=p`
fails a storage I/O of a target node with EIO, `disk_full=p` a write with
ENOSPC (the sim backend does not execute it), and `clock_skew_ms=N` puts
each node's wall clock off by up to N ms (from the seed and the node;
monotonic time stays shared).  Under skew the register workload writes with
client timestamps, as coordinators' timestamps may then reorder a
register's writes legitimately.

Fault points are compiled in by `configure.py --deterministic`, which
builds every selected mode (release included) for simulation: virtual time
and fault points.  Without it only dev and debug builds have fault points,
and release builds compile them to nothing.

Topology changes run during the workload: `--joiners N --join-at S` start
servers that wait (in virtual time, `SEASTAR_SIM_START_DELAY_MS`) and join
S seconds into the workload; `--decommission-at S` makes the client
decommission the last server then (through the REST API).

The client checks what the cluster acknowledged (`--verify`, writes and
reads at quorum, RF 3).  `--client-workload write` overwrites random
partitions and at the end reads back every partition: a missing one is
DATA LOSS.  `--client-workload register` makes each partition a register
written by one writer at a time with increasing values, so a read must
return at least the last acknowledged value and at most the last
attempted one (a failed or timed-out write may or may not have been
applied); each writer reads back after its write, and every register is
read at the end.  Anything else is a STALE READ: lost or resurrected
writes, reads that miss a quorum write.  `--client-seconds S` runs the
workload for S virtual seconds rather than a number of operations, so that
the nemesis, which starts with the client, has time to strike.

`--lwt` runs the register workload through LWT (conditional writes,
SERIAL reads); `--strong` on strongly consistent tables (keyspace
`consistency = 'global'`).  The client reports how many writes were
acknowledged and reads checked; the explorer calls a run where faults left
next to nothing to check inconclusive.

## Exploring

* `scripts/determinism/explore.py` runs `scylla_cluster.py` with random
  seeds, chaos levels, cluster sizes, workloads, consistency levels,
  topology changes and fault plans, replays every failure to confirm it,
  keeps its run
  directory, and logs each run (with the faults the nemesis struck) to
  `results.jsonl`.
* The explorer is guided by edge coverage, as AFL is.  `configure.py
  --sim-coverage` (implies `--deterministic`) compiles Scylla's code with
  `-fsanitize-coverage=inline-8bit-counters`; each node writes, at exit,
  the edges it took with the AFL bucket of their hit counts
  (`node-i.k.cov`, see `write_coverage()` in seastar/src/core/sim.cc).  A
  run that reaches an edge or bucket no earlier run reached joins the
  corpus (`corpus.jsonl`, the virgin map in `virgin.bin`).  Most guided
  runs replay a corpus entry with a few decisions overridden
  (`conductor.py --override`, the repro files' `drawn` lines say how many
  decisions each stream took), so they follow it up to the first changed
  decision and then diverge; the others change one setting of the entry.
* `scripts/determinism/sweep.py` runs test binaries across seeds and chaos
  levels.
* `scripts/determinism/fuzz.py` runs a program over and over: fresh seeds
  at random chaos levels, and corpus entries with a few decisions
  overridden; runs reaching new coverage (or new `--signal` output) join
  the corpus; failures are saved with their repro file and a `replay.sh`.
* `seastar/tests/unit/sim_bugs.cc` has planted interleaving bugs.  Hits in
  600 rounds, 3 shards:

  | bug     | normal run | chaos 0 | 0.25 | 0.5 | 1   |
  |---------|------------|---------|------|-----|-----|
  | preempt | 7          | 99      | 281  | 600 | 600 |
  | smp     | 0          | 0       | 22   | 43  | 82  |
  | io      | 0          | 319     | 298  | 282 | 293 |
  | wakeup  | 0          | 0       | 0    | 0   | 0   |

## Proving determinism

`scripts/determinism/check.py` runs a command several times and compares
the per-shard decision hashes, output lines, LLVM coverage counters (the
binary needs `-fprofile-update=atomic`) and Intel PT branch traces
(reporting the first divergent branch).  It reports inconclusive when PT
loses trace data.

## Finding where runs diverge

* `--sim-decision-log PREFIX` logs every decision of a shard, with its
  number in the whole simulation, the virtual time and the shard's free
  memory, so the logs of all nodes merge into one sequence and the first
  divergent decision -- or the first difference in free memory, which
  usually comes first -- can be found.
* `SEASTAR_SIM_BACKTRACE_AT=a-b` logs backtraces at those decisions.
* `SEASTAR_SIM_ALLOC_LOG=PREFIX` logs the size of every allocation (and
  free pages) of each reactor thread; `SEASTAR_SIM_ALLOC_BACKTRACE_AT=n`
  logs a backtrace at allocation n.
* `SEASTAR_SIM_READ_LOG=PREFIX` logs every DMA read (path, range, file
  size, hash of the bytes); `SEASTAR_SIM_READ_BACKTRACE_AT=n` adds the
  backtrace and task trace of read n.
* Tracing the system calls of two runs (strace) and diffing them finds
  inputs from outside the simulation.
