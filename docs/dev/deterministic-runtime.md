# Deterministic runtime mode (experimental)

Goal: exploratory testing of Scylla in the style of FoundationDB simulation,
Redpanda R2 and Antithesis. A failing run must be replayable, and the space
of timings and faults must be searched efficiently, AFL style.

## Status

Implemented: the decision source with seed and tape replay; chaos mode;
deterministic mode for a single process (virtual time, `sim` reactor
backend, shard pacer, ordered startup and shutdown); seeded Scylla RNGs;
probabilistic error injections; `--sim-seed` for cluster tests; the
checker.  Verified: `randomized_nemesis_test` and seastar's
`sim_workload` (up to 4 shards) are reproducible across runs.

Not built yet: fuzzer input as a decision source, coverage-guided
mutation, network simulation, the multi-node conductor.  Deterministic
mode passes real network sockets to epoll, so it is not deterministic for
programs that use the network.

## One decision source

Every nondeterministic choice the runtime makes goes through a single
per-shard *decision source* in Seastar (`seastar::sim`):

    unsigned decide(stream, n)   // value in [0, n)

Choice points ("streams"):

| stream        | what it decides                                          |
|---------------|----------------------------------------------------------|
| `tasks`       | position of a newly queued task in its task queue        |
| `preempt`     | whether to preempt after the current task                |
| `smp`         | whether to deliver cross-shard messages on this poll     |
| `io`          | whether to reap I/O completions on this poll; latency    |
| `timers`      | extra delay added to an expiring timer                   |
| `fault`       | whether a named fault point fires (error injection,      |
|               | disk error, network drop/delay/partition, node crash)    |

A source is fed in one of three ways:

* **seed** – each stream is an independent PRNG derived from
  `(seed, shard, stream)`, so adding draws to one stream does not shift the
  others;
* **tape** – decisions are recorded to a file and can be replayed exactly.
  Replay by tape survives code changes that alter the number of draws better
  than replay by seed;
* **fuzzer input** – decisions are consumed from a byte buffer supplied by a
  coverage-guided fuzzer (AFL++/libFuzzer style mutation); when the buffer is
  exhausted the source falls back to the seed.

## Modes

* **off** – production. A single predictable branch per choice point.
* **chaos** (track A) – decisions perturb a normal, real-time run. Works on
  any test including multi-process cluster tests; a failing seed is logged
  and replay is best effort.
* **deterministic** (tracks B and C) – in addition to the decisions:
  * virtual time: `clock_gettime`, `gettimeofday` and `time` are interposed,
    so `std::chrono`, `lowres_clock`, `db_clock`, `gc_clock` all follow a
    virtual clock; an idle reactor jumps to the next timer instead of
    sleeping; the task quota and stall detector timers are off and
    preemption comes from the `preempt` stream;
  * blocking work (syscall thread pool, file I/O) completes synchronously,
    and completions are released in decided order with decided latency;
  * shards of one process run one at a time, the next one chosen by
    decision (lock-step pacing);
  * all Scylla RNGs come from one per-shard engine seeded by the source.

## Multi-node (track C)

A *conductor* process owns global virtual time and the network:

* each node runs in deterministic mode and executes a step only when the
  conductor grants it; the conductor picks the next node by decision;
* nodes use a `sim` Seastar network stack whose sockets are message
  channels through the conductor, which decides delivery order, latency,
  drops and partitions;
* the conductor injects node crash/restart and disk faults from the `fault`
  stream;
* workload clients must be inside the simulation (a sim participant) to
  keep the run deterministic; a real-time external driver downgrades the run
  to chaos mode.

## Proving determinism

`scripts/determinism/check.py` runs a command twice with the same seed and
compares:

1. LLVM coverage counters (coverage build) – cheap, whole program;
2. a per-shard schedule hash printed by the runtime (sequence of task types
   and decisions) – localises the first divergent step;
3. Intel PT control-flow traces (`perf record -e intel_pt//u`, ASLR off,
   failing on lost trace data) – instruction-exact first divergence.

The checker must first be shown to report divergence on a nondeterministic
baseline.

## Exploration metric

Known historical races are reintroduced as canaries; time-to-find under
chaos/deterministic fuzzing is compared with plain debug-mode task shuffling.
Coverage (LLVM counters, later PT edges) is the fitness signal for
profile-guided mutation of decision tapes.
