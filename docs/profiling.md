# Profiling pass: event-loop lag and hot spots

Phase 8 asks for a profiling pass on event-loop lag and allocation hot spots before any optimization. This records what was measured, how, and what it means for the code.

- Date: 2026-12-23
- Machine: Intel Xeon @ 2.10GHz (4 logical cores), 15.7 GB RAM, Linux, Node v22.24.0
- Setup: three brokers in one Node process with the clients (as in `npm run bench`), PostgreSQL and Redis in Docker, topic with 6 partitions and replication factor 3

## Event-loop lag

Measured with `monitorEventLoopDelay` (10 ms resolution, subtracted) across whole `bench/e2e-bench.ts` cases, with all three brokers, the producer and the consumer sharing the one event loop:

| Records | batch.size | Records/s | Lag p50 (ms) | Lag p99 (ms) | Lag max (ms) |
| ------- | ---------- | --------: | -----------: | -----------: | -----------: |
| 100 B   | 16 KiB     |    38,970 |          0.1 |          1.7 |          4.0 |
| 1 KiB   | 128 KiB    |    34,493 |          0.1 |          2.4 |          3.3 |
| 10 KiB  | 128 KiB    |     7,087 |          0.2 |          1.1 |          1.1 |

Nothing blocks the loop for long: the worst stall was 4 ms with four processes' worth of work on one thread. CRC-32 and gzip go through `node:zlib`, which is native and showed up at 0.7% of CPU. PLAN.md says to move CPU-heavy work to worker threads only when profiling asks for it, and it does not.

`trib_event_loop_lag_seconds` reports the same measurement per broker (the mean since the previous scrape), and Grafana graphs it.

## CPU

Recorded with `node --cpu-prof --heap-prof --conditions=source --import tsx bench/producer-bench.ts` (every case of the producer benchmark, about 8 s of samples). Self time, largest first:

|     Share | Where                                                                                               | What it is                                                       |
| --------: | --------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
|       29% | `FileHandle.write` from `Segment.append` (via `PartitionLog.write`)                                 | Queuing one async write per appended batch on every replica      |
|       13% | idle                                                                                                |                                                                  |
|        6% | `writev` from `ClientConnection.flush` and `BrokerConnection.request`                               | Socket writes, corked per frame                                  |
|        6% | `FileHandle.read` from `Segment.locate` → `headerAt`                                                | Reading batch headers from disk to find a fetch's start position |
|        5% | garbage collector                                                                                   |                                                                  |
|        3% | promise plumbing of `fs/promises`                                                                   |                                                                  |
| < 1% each | CRC-32 (`node:zlib`), Prometheus histogram `observe`, producer `admit`/`send`, record batch varints |                                                                  |

The broker's own JavaScript is small next to the system calls. The two that stand out:

1. **One file write per batch.** Most of the time goes to queuing writes, and most of those come from the unbatched baseline in the benchmark (40,000 single-record batches, each written on three replicas). With the batching producer the same records arrive in about 120 batches per case, which is why batching wins by 7x here. Coalescing the appends that queue up behind one another on a partition into one `writev` would help followers and small producers further; it is the first optimization to try, and the benchmark is the baseline to measure it against.
2. **Fetch position lookups read from disk.** `Segment.locate` reads batch headers from the file after the sparse index lookup. A follower or consumer that keeps fetching from the log end pays that read every time. Caching the position of the last appended batch per segment would make tail fetches skip the read.

Neither is a correctness problem, and neither shows up as event-loop lag, so both stay as recorded leads rather than changes in this pass.

## Allocations

The heap profile (sampling, kept at exit) is dominated by module loading under `tsx` (source text, source maps), so it shows no steady-state allocation hot spot. During the run the garbage collector took 5% of CPU. The record batch encoder's varint writes (`writeVarint` in `record-batch.ts`) and the connection reader's chunk handling were the largest project allocations, both small. The frame decoder (`FrameDecoder` in `packages/protocol/src/frame.ts`) already keeps a chunk list instead of concatenating on every chunk (PLAN.md, "Unbounded buffers").

## Throughput on this machine

`npm run bench` on this machine, for comparison with the baseline in [bench/results.md](../bench/results.md) (which was recorded on a 4-core laptop):

| Producer                   | acks | Records/s | p50 (ms) | p99 (ms) | Produce requests |
| -------------------------- | ---- | --------: | -------: | -------: | ---------------: |
| unbatched (before Phase 6) | 1    |     9,083 |     47.1 |    119.6 |           20,000 |
| batching (defaults)        | 1    |    67,964 |      7.2 |     10.4 |              120 |
| batching + gzip            | 1    |    61,839 |      8.0 |     11.0 |              120 |
| unbatched (before Phase 6) | all  |     7,363 |     71.4 |    107.0 |           20,000 |
| batching (defaults)        | all  |    54,382 |      9.0 |     14.8 |              120 |
| batching + gzip            | all  |    51,914 |      9.7 |     12.9 |              121 |

End-to-end latency and the record size and batch size sweep are in [bench/e2e-results.md](../bench/e2e-results.md). The sweep shows the one-batch-in-flight-per-partition rule (ADR 0005) at work: with 10 KiB records and the default 16 KiB `batch.size`, each batch holds one record, so throughput falls to 1,660 records/s; a 128 KiB `batch.size` brings it back to 6,941 records/s (68 MB/s). Producers of large records should raise `batch.size`.
