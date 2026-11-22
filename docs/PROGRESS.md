# Progress

## Resume here

- **Current phase:** Phase 5: Consumer groups, in progress (uncommitted work in the tree at the time of this commit). Phases 0-4 are done and tagged `phase-0`..`phase-4`.
- **Done so far (Phase 4):** the replication core.
  - Protocol: AlterPartition (14) and OffsetsForLeaderEpoch (15) schemas; LeaderAndIsr now carries `liveLeaders`.
  - `Partition` (leader side):
    - Follower LEO comes from fetch offsets, with Kafka-style lastCaughtUp (caught up to the leader LEO now, or to the LEO at the follower's previous fetch).
    - HW = min LEO over the ISR (held while a member is unheard).
    - `maybeShrinkIsr` (replica.lag.time.max.ms) and `maybeExpandIsr` (LEO >= HW and >= the leader epoch start); one AlterPartition in flight at a time.
    - `effectiveMinInsyncReplicas` (ADR 0004).
  - `ReplicaManager`: `acks=all` fails fast with NOT_ENOUGH_REPLICAS when the ISR is too small; otherwise `DelayedProduce` waits in `producePurgatory` until HW covers the batch (REQUEST_TIMED_OUT on timeout, NOT_LEADER_OR_FOLLOWER if leadership moves). Also follower-fetch recording, `offsetsForLeaderEpoch`, and the ISR check timer.
  - `ReplicaFetcher`/`ReplicaFetcherManager`: one fetcher per leader; truncate first (leader-epoch via OffsetsForLeaderEpoch, or `highWatermark` mode), then fetch with replicaId + LEO and append as follower. OFFSET_OUT_OF_RANGE either truncates or restarts at the leader's log start. `pause()`/`resume()` are test hooks.
  - Controller:
    - `electLeaders()` on activation and liveness changes. Dead brokers leave ISRs; the first live ISR replica in preferred order becomes leader. With no live ISR replica the partition goes offline, keeping its last ISR (or unclean election if enabled). Writes are epoch-fenced.
    - `alterPartition()` checks the leader epoch and partition epoch.
    - Sends to brokers are ordered per broker and not awaited by the liveness loop or AlterPartition.
  - Broker: roles and fetchers from LeaderAndIsr, `proposeIsr` → AlterPartition, routes for AlterPartition/OffsetsForLeaderEpoch, `replication` config (lagTimeMaxMs, fetchMaxWaitMs, fetchMaxBytes, minInsyncReplicas, truncation).
  - `PartitionLog.truncateFullyAndStartAt`.
  - Tests in `tests/integration/replication.test.ts`: byte-identical replicas, ISR shrink/grow around a paused follower (Done-when 2), NOT_ENOUGH_REPLICAS with 2 of 3 down (Done-when 3), failover keeps acked records and the old leader rejoins, and a broker restarted within one heartbeat TTL is handled as failed then rejoined.
  - Bounce detection: the heartbeat value is a per-start incarnation, and the controller handles a changed incarnation as a failure followed by a startup.
  - `tests/helpers/verifier.ts` (`ChaosVerifier`, `seededRandom`) and `tests/integration/verifier.test.ts`: 20 seeded leader kills under `acks=all` load. No lost acked records, per-key order holds, and nothing a consumer saw vanished (Done-when 1; about 115 s locally).
  - `tests/integration/truncation.test.ts`: the double failure (leader dies, the new leader dies right after a follower truncated). High-watermark truncation loses acked records; leader-epoch truncation keeps them all. The fetcher test hooks are `holdAfterTruncation` and `needsTruncation(key)`.
  - `packages/broker/test/partition.test.ts`: HW, lag/caught-up rule, shrink/expand proposals, min ISR cap.
  - `tests/chaos/replication.test.ts` (containers): 20 seeded `docker kill` leader runs with the verifier, and a follower frozen with `docker pause` leaving and rejoining the ISR.
- **Phase 3 recap (for context):**
  - `packages/controller` holds the lease, heartbeats, PG `MetadataStore` with epoch-fenced transactions, assignment and the `Controller`.
  - Brokers run in cluster mode (PG + Redis) and apply LeaderAndIsr/UpdateMetadata only from current controller epochs.
  - `tests/helpers/cluster.ts` is the in-process harness; `tests/chaos/` is the container harness (ADR 0003), run in CI with `gh workflow run CI --ref main`.
- **Next step:** Phase 5. The group coordinator lives in `packages/controller/src/group-coordinator.ts` and the assignors in `assignors.ts`. The client has `group.ts` (GroupMembership) and `Consumer.subscribe`; `AdminClient.groupLag` and `trib groups lag` report lag. Tests are in `tests/integration/groups.test.ts`. Coordinator failover (the controller dies) is the last failing test: debug why the member does not resume after the coordinator moves.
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
- [x] **Phase 4: Replication and failover**
  - [x] The chaos verifier kills the leader during an `acks=all` load in 20 seeded runs and finds no lost acknowledged record (`tests/integration/verifier.test.ts` in-process, and `tests/chaos/replication.test.ts` with `docker kill`: 23/23 chaos tests green in CI run 45083452815)
  - [x] The ISR shrinks while a follower is paused and grows when it resumes (`replication.test.ts` in-process; `docker pause` in the chaos run)
  - [x] With two of three brokers down, `acks=all` writes fail with `NOT_ENOUGH_REPLICAS` (`replication.test.ts`)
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
