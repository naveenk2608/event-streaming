# Benchmark results

Recorded with `npm run bench` (`bench/producer-bench.ts`). Every optimization is compared against these numbers rather than a guess.

## Producer: batching against the unbatched producer

- Date: 2026-11-23
- Machine: 11th Gen Intel(R) Core(TM) i3-1115G4 @ 3.00GHz (4 logical cores), 7.7 GB RAM, Windows_NT 10.0.26300, Node v22.16.0
- Setup: three brokers started in-process (`tests/helpers/cluster.ts`, sharing one Node process and event loop with the producer), PostgreSQL and Redis from Docker Compose, topic with 6 partitions and replication factor 3 (min.insync.replicas 2)
- Workload: 20,000 records of 100 bytes per case over 1,000 keys, 500 sends in flight, after a 200-record warm-up. Latency is from send() to the acknowledgement.

| Producer                   | acks | Records/s | MB/s | p50 (ms) | p99 (ms) | Produce requests |
| -------------------------- | ---- | --------: | ---: | -------: | -------: | ---------------: |
| unbatched (before Phase 6) | 1    |     6,258 | 0.60 |     57.2 |    214.8 |           20,000 |
| batching (defaults)        | 1    |    61,545 | 5.87 |      7.5 |     15.3 |              120 |
| batching + gzip            | 1    |    61,885 | 5.90 |      8.0 |     11.5 |              121 |
| unbatched (before Phase 6) | all  |     5,698 | 0.54 |     80.7 |    192.4 |           20,000 |
| batching (defaults)        | all  |    30,672 | 2.93 |     15.7 |     32.0 |              121 |
| batching + gzip            | all  |    30,976 | 2.95 |     15.9 |     32.1 |              120 |

With acks=1, batching sends 9.8x the records per second with 167x fewer Produce requests.

With acks=all, batching sends 5.4x the records per second with 165x fewer Produce requests.
