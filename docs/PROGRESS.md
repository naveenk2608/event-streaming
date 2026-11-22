# Progress

## Resume here

- **Current phase:** Phase 4: Replication and failover, in progress. Phases 0-3 are done and tagged `phase-0`..`phase-3`.
- **Done so far (Phase 4):** nothing committed yet.
- **Phase 3 recap (for context):**
  - `packages/controller` holds the lease, heartbeats, PG `MetadataStore` with epoch-fenced transactions, assignment and the `Controller`.
  - Brokers run in cluster mode (PG + Redis) and apply LeaderAndIsr/UpdateMetadata only from current controller epochs.
  - `tests/helpers/cluster.ts` is the in-process harness; `tests/chaos/` is the container harness (ADR 0003), run in CI with `gh workflow run CI --ref main`.
- **Next step:** Phase 4, step 1: protocol schemas for AlterPartition (14) and OffsetsForLeaderEpoch (15), plus `liveLeaders` in LeaderAndIsr. Then:
  1. Leader-side replica tracking in `Partition` (follower LEO from fetch offsets, Kafka-style lastCaughtUp time, HW = min LEO over the ISR, ISR shrink/expand proposals).
  2. An `acks=all` produce purgatory with `min.insync.replicas`.
  3. Controller AlterPartition and failover from the ISR.
  4. Replica fetchers with leader-epoch truncation (high-watermark truncation kept as a mode, to reproduce the double-failure case).
  5. Tests: an in-process verifier over 20 seeded leader kills, ISR shrink/expand, NOT_ENOUGH_REPLICAS, then the container versions.
- **Implementation notes:** Segment and index files are opened `O_RDWR|O_CREAT` with explicit write positions, because Windows cannot truncate a file opened in append mode. The dev laptop has 7.7 GB RAM: building the image and running the 3-broker chaos stack locally ran out of memory (Docker Desktop stopped once). Run chaos tests in GitHub Actions with `gh workflow run CI --ref main`, and restart the dev DBs with `docker compose -f docker/docker-compose.yml up -d --wait` after a Docker restart.

### Known issues

- None yet.
- Pause-based chaos tests (paused controller, paused follower) use `docker pause` on brokers running in containers and run in GitHub Actions on Linux. That was the user's instruction, because Windows has no SIGSTOP; it needs an ADR when the chaos harness is built.

## Phases

- [x] **Phase 0: Foundations**
  - [x] `npm test` passes locally
  - [x] `npm test` passes in CI (run 45074140211: check, integration and compose jobs green)
  - [x] `docker compose up` starts PostgreSQL and Redis
  - [x] The migration runner creates the schema from scratch
- [x] **Phase 1: Storage engine**
  - [x] A test appends 1,000,000 records across many segments, reopens the log, and reads back identical bytes (`packages/storage/test/million-records.test.ts`)
  - [x] Chopping random bytes off the tail makes recovery truncate to the last valid batch (`recovery.test.ts`, 25 seeded runs)
  - [x] Retention deletes only closed segments (`retention.test.ts`); CI run 45075616360 green
- [x] **Phase 2: Single broker over TCP**
  - [x] A CLI round trip works (`tests/integration/single-broker.test.ts`)
  - [x] A 3-partition topic keeps per-key order across 100,000 records
  - [x] An idle fetch returns after `maxWaitMs`
  - [x] A waiting fetch returns as soon as data arrives; CI run 45077108413 green
- [x] **Phase 3: Cluster and controller**
  - [x] Three brokers form a cluster and spread partitions evenly (`tests/integration/cluster.test.ts`)
  - [x] Killing the controller elects a new one within the lease period (in-process with the real 10 s lease, and in containers: 9.07 s in CI run 45080129598)
  - [x] A paused-then-resumed old controller has its requests rejected (in-process fault injection: broker and PostgreSQL fences; containers with `docker pause`: CI run 45080129598)
- [ ] **Phase 4: Replication and failover**
  - [ ] The chaos verifier kills the leader during an `acks=all` load in 20 seeded runs and finds no lost acknowledged record
  - [ ] The ISR shrinks while a follower is paused and grows when it resumes
  - [ ] With two of three brokers down, `acks=all` writes fail with `NOT_ENOUGH_REPLICAS`
- [ ] **Phase 5: Consumer groups**
  - [ ] Three consumers split six partitions two each
  - [ ] Killing one consumer hands its partitions to the others within one session timeout plus a rebalance
  - [ ] A stale-generation commit is rejected
  - [ ] Reported lag matches HW minus the committed offset
- [ ] **Phase 6: Producer upgrades (batching and idempotence)**
  - [ ] The benchmark shows batching beating the unbatched Phase 2 producer, recorded in `bench/results.md`
  - [ ] A test that drops produce responses through Toxiproxy to force retries finds no duplicates with idempotence on
- [ ] **Phase 7: Operations**
  - [ ] Stopping a broker shows up on the dashboard and in Grafana within seconds and clears after a restart
  - [ ] The under-replicated panels light up too (once Phase 4 exists)
  - [ ] Playwright tests pass for every dashboard page
- [ ] **Phase 8: Hardening and showcase**
  - [ ] CI is green
  - [ ] The chaos suite passes on repeated seeded runs
  - [ ] Someone new can start a 3-broker cluster from the README with one command
