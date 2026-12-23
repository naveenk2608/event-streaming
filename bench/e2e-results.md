# End-to-end latency, record sizes and batch sizes

Recorded with `npm run bench:e2e` (`bench/e2e-bench.ts`). The producer comparison against the unbatched baseline is in [results.md](./results.md).

- Date: 2026-12-23
- Machine: Intel(R) Xeon(R) Processor @ 2.10GHz (4 logical cores), 15.7 GB RAM, Linux 6.18.44-fc-v5705, Node v22.24.0
- Setup: three brokers started in-process (`tests/helpers/cluster.ts`, sharing one Node process and event loop with the producer and consumer), PostgreSQL and Redis in Docker, topic with 6 partitions and replication factor 3 (min.insync.replicas 2)
- Workload: the batching producer with acks=all and default linger (5 ms), 500 sends in flight, each case moving about 16 MiB (at most 20,000 records), while one consumer reads every partition. Ack latency is send() to acknowledgement; end-to-end latency is send() to the record coming out of the consumer's poll().

| Record size | batch.size | Records | Records/s |  MB/s | Ack p50 (ms) | Ack p99 (ms) | E2E p50 (ms) | E2E p99 (ms) |
| ----------- | ---------- | ------: | --------: | ----: | -----------: | -----------: | -----------: | -----------: |
| 100 B       | 16 KiB     |  20,000 |    43,009 |  4.10 |         10.5 |         40.5 |         19.1 |         43.6 |
| 100 B       | 128 KiB    |  20,000 |    47,882 |  4.57 |         10.1 |         17.0 |         14.0 |        110.1 |
| 1 KiB       | 16 KiB     |  16,384 |    17,101 | 16.70 |         15.4 |         81.9 |         19.7 |        233.3 |
| 1 KiB       | 128 KiB    |  16,384 |    42,592 | 41.59 |         11.3 |         17.5 |         16.7 |        115.0 |
| 10 KiB      | 16 KiB     |   1,638 |     1,660 | 16.21 |        256.5 |        380.2 |        258.3 |        510.0 |
| 10 KiB      | 128 KiB    |   1,638 |     6,941 | 67.78 |         63.3 |         95.8 |         69.0 |        272.0 |
