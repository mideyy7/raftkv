# RaftKV

**A replicated, fault-tolerant key-value store built from scratch on the
[Raft](https://raft.github.io/raft.pdf) consensus algorithm.** A cluster of 3 to 5 nodes behaves as one
linearizable key-value store, and it keeps serving requests as long as a majority of nodes is alive,
even when individual nodes crash, restart or lose their network connection.

**Stack:** C++20 · TCP with a custom binary protocol · CMake · GoogleTest · ASan, UBSan and TSan

## Highlights

| | |
| --- | --- |
| Leader failover (25 `kill -9` trials) | **median 520 ms**, worst 601 ms |
| Durability (50 kill-and-recover cycles) | **zero committed writes lost** |
| Throughput (5 nodes, 200 clients, `fsync` on every commit) | ~1,900 writes/sec, ~1,760 linearizable reads/sec |
| Network partition (2 of 5 nodes cut off) | majority throughput unaffected, minority refuses writes |
| Randomised model checker | 500 seeds × {3, 5} nodes × 2,000 steps, with every safety invariant checked after each step |

## Features

- **Leader election** with randomised timeouts and **PreVote**, so a node that was partitioned can't
  disrupt a healthy leader when it rejoins.
- **Log replication** with fast conflict backup, and commit rules that respect Raft's current-term
  safety rule (§5.4.2, "Figure 8").
- **Durability**: the term, the vote and every log entry go to a write-ahead log and are `fsync`'d
  before anything is acknowledged. If a crash leaves a half-written record at the end of the log, a
  CRC check detects it and it's truncated on replay.
- **Exactly-once writes**: clients find the leader, retry across elections with exponential backoff and
  jitter, and tag every write with `(client_id, seq)`, so a retried write is applied only once.
- **Linearizable reads with ReadIndex**: before serving a read, the leader confirms it still has a
  quorum, so a leader that has been partitioned off can never return stale data.

## Architecture

```
             ┌──────────────────────────────────────────────┐
 tick()      │                  RaftCore                     │
 step(msg)   │   pure, single-threaded, no clock, no I/O     │
 propose()   │   follower / candidate / leader FSM           │
 request_read│   log[], currentTerm, votedFor, commitIndex   │
─────────────▶                                               │
             └───────────────────────┬──────────────────────┘
                                     │ ready()  → { hard state to persist,
                                     │            entries to persist,
                                     │            messages to send,
                                     │            committed entries to apply }
                                     ▼
            RaftNode driver: persist (WAL + fsync) → send (TCP) → apply (KV table) → advance()
```

`RaftCore` never reads a clock or touches a socket, and all timing randomness comes in through a seed.
That makes the consensus logic fully deterministic, so an entire cluster can run in one process over a
simulated network for testing. The real TCP transport and the in-process test transport sit behind the
same `Transport` interface.

## Testing

Correctness is checked at several levels:

- **Deterministic simulation**: `RaftCore` runs over a thread-free simulated cluster that can partition,
  drop and reorder messages using a seeded random-number generator, with no timing flakiness.
- **Randomised model checker** (`raftkv-fuzz`): random sequences of crashes, restarts, partitions,
  heals and proposals, checked against a `std::map` oracle. Five Raft safety invariants (election
  safety, log matching, state-machine safety, commit durability and commit bounds) are verified after
  every step, and a failing seed prints a schedule that can be replayed.
- **Threaded tests** run real nodes under ThreadSanitizer.
- **Process-level chaos scripts** start real node processes and `kill -9` them under load, then check
  that every acknowledged write survived.
- A **linearizability checker** validates client histories recorded during fault-injection runs.

Every test passes under the debug, ASan, UBSan and TSan builds.

## Build and run

```bash
cmake --preset debug && cmake --build build/debug -j   # presets: debug, asan, ubsan, tsan, release

scripts/run_cluster.sh                     # start a 5-node cluster
EP=1@127.0.0.1:9002,2@127.0.0.1:9004,3@127.0.0.1:9006,4@127.0.0.1:9008,5@127.0.0.1:9010
build/debug/raftkv-cli --endpoints=$EP put foo bar
build/debug/raftkv-cli --endpoints=$EP get foo

ctest --test-dir build/debug --output-on-failure
build/debug/raftkv-fuzz --seeds=500 --steps=2000
scripts/check_all.sh 5                     # every sanitizer build, the fuzzer and the chaos scripts
```

`bench/run_all.sh` regenerates every benchmark. Methodology and full tables are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Layout

```
src/raft/       RaftCore state machine and safety invariants
src/storage/    write-ahead log, log store, KV table, client session cache
src/transport/  Transport interface, TCP and in-process implementations
src/node/       threaded RaftNode driver
src/client/     client with leader discovery and retries
tests/          unit, integration, fuzz and linearizability tests
bench/          load generator and chaos scripts
```
