# Deterministic runtime mode (experimental)

Goal: exploratory testing of Scylla in the style of FoundationDB simulation,
Redpanda R2 and Antithesis.  The space of timings and faults is searched
(at random or AFL style), and every run can be reproduced exactly.

## Status

Implemented: the seastar decision source and `--sim-mode deterministic`
for a single process (virtual time, `sim` reactor backend, shard pacer,
ordered startup and shutdown, chaos levels); repro files; seeded Scylla
RNGs; probabilistic error injections; the determinism checker and the
fuzzer.  Verified reproducible: `randomized_nemesis_test`, seastar's
`sim_workload` (up to 4 shards) and `sim_bugs`, with ASLR on or off.

Not built yet: network simulation and the multi-node conductor.  A
process in deterministic mode still talks to real network sockets through
epoll, so runs that use the network are not reproducible.

## Decisions

Every choice the runtime makes for testing goes through a per-shard
decision source in seastar (`seastar::sim`).  Choice points draw from
named streams, each with its own generator derived from
`(seed, shard, stream)`:

| stream     | what it decides                                           |
|------------|-----------------------------------------------------------|
| `tasks`    | position of a newly queued task                           |
| `preempt`  | number of preemption checks until the next preemption     |
| `smp`      | whether to deliver cross-shard messages on this poll      |
| `io`       | virtual latency of a storage I/O; reaping on this poll    |
| `timers`   | extra delay of an armed timer                             |
| `fault`    | whether a fault point (e.g. an error injection) fires     |
| `user`     | application randomness (`utils::random_seed()`)           |
| `schedule` | which shard runs next                                     |

Never add a perturbation that reads the real clock, `std::random_device`
or an unseeded RNG: it would make runs irreproducible.

## Deterministic mode

`--sim-mode deterministic --sim-seed N --sim-chaos C`:

* virtual time: `clock_gettime`, `gettimeofday` and `time` are overridden
  for the whole executable (`Seastar_SIM_CLOCK`, on in all build modes;
  `configure.py --no-sim-clock` turns it off), so `std::chrono`,
  `lowres_clock`, `db_clock`, `gc_clock` all follow virtual time; an idle
  shard parks and time jumps to the earliest deadline once all shards are
  idle;
* storage I/O and syscall-thread work run synchronously; completions are
  delivered after a decided virtual latency;
* shards run one at a time, the next one chosen by decision; startup and
  shutdown phases run in shard order;
* preemption: `need_preempt()` counts preemption checks and reports
  preemption after a decided number of them, sticky until the reactor
  resets the monitor, like the task quota timer does.

The chaos level `C` in [0, 1] scales the perturbations: at 0 tasks run in
FIFO order and preemption is rare (up to 2^16 checks); at 1 every new task
is shuffled, preemption comes within 2^5 checks, and cross-shard delivery,
I/O reaping and timers are delayed often.  Every level is deterministic.

## Reproducing a run

A run is identified by its **repro file**: the build ids (of the
executable and its libraries), seed and parameters, optional overrides of
single decisions (`shard stream index value`, used by the fuzzer), and the
decision count and hash each shard ended with.  `--sim-repro-out FILE`
writes it; `--sim-repro FILE` (with the same command line otherwise)
replays the run, refuses a different build, and aborts if any shard ends
with a different hash, so a repro that does not reproduce fails loudly.
`--sim-decision-log PREFIX` logs every decision per shard, for debugging.

## Exploring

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

## Multi-node (planned)

A conductor process will own global virtual time and the network: nodes
run in deterministic mode and step only when the conductor grants it;
they use a `sim` network stack whose sockets are channels through the
conductor, which decides delivery order, latency, drops and partitions,
and injects node crashes and disk faults.  Workload clients run inside the
simulation as paced participants.
