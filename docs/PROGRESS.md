# Progress

## Resume here

- **Current phase:** Phase 10 (stretch goal: log compaction). Phase 9 (Raft controller quorum) has a consensus core scaffold; the existing lease controller remains active.
- **Done so far (Phase 10):**
  - Added the first pure log-compaction selector in `packages/storage/src/log-compaction.ts`.
  - Added unit coverage for latest-value selection, tombstone retention and null-key records.
- **Next step:** Integrate the selector with segment decoding and closed-segment rewriting, then add topic compaction configuration.
- **Done so far (Phase 9):**
  - Added the first Raft consensus core in `packages/controller/src/raft.ts` and ADR 0006.
  - Added a unit test scaffold for leader election, log replication and follower write rejection.
- **Next step:** Complete Raft failover tests, then integrate controller commands and metadata snapshots.
- **Core baseline:** Complete. Phases 0-8 are complete; phases 0-5 are tagged `phase-0`..`phase-5`, and phases 6-8 are tagged `phase-6`..`phase-8`.
- **Done so far (Phase 8):**
  - Added [README.md](./README.md) with the architecture diagram, common commands, a one-command `npm run demo:cluster` quick start, shutdown command and CLI examples. The chaos CI job now runs three repeated matrix passes for workflow-dispatch and nightly chaos runs.
- **Done so far (Phase 7):**
  - Added Prometheus metrics in `packages/broker/src/metrics.ts`: produce/fetch requests, bytes in/out, request durations, ISR shrink/expand counters, under-replicated/offline partition gauges, purgatory sizes and event-loop lag. The broker exposes `/metrics` on `TRIB_METRICS_PORT`, and Compose assigns 9401-9403. Unit coverage passes; the live integration test needs Docker Desktop/PostgreSQL and Redis running locally.
  - Added a Fastify admin API (`/health`, `/api/cluster`, `/api/topics`, `/api/topics/:topic`, `/api/events`) and a live Vite dashboard for brokers, topics and partition health. Added Prometheus and a provisioned Grafana "Tributary Operations" dashboard with broker availability, under-replicated partitions and offline partitions.
  - Added Playwright coverage for the dashboard and Compose wiring for broker, admin, dashboard, Prometheus and Grafana ports. CI installs Chromium and runs the dashboard test; the Compose job starts the cluster profile and probes all operational endpoints.
  - CI's first live Compose pass passed integration and dashboard checks. The Compose operations probe exposed a metrics response-delivery edge, so it now suppresses response body dumping and sends an explicit content length plus connection close; logs are collected on endpoint failures.
- **Done so far (Phase 6):**
  - Step 1, broker idempotence. InitProducerId (16): `initProducerIdRequestSchema`/`initProducerIdResponseSchema`, `MetadataStore.nextProducerId` (`producer_id_seq`), `Controller.initProducerId` (epoch 0, NOT_CONTROLLER elsewhere) and the broker route. `packages/storage/src/producer-state.ts` (`ProducerStateManager`): the last 5 batches per producer id. A resend of one of them is a duplicate; a gap, an older epoch, or an unknown producer/new epoch not starting at sequence 0 throws `OutOfOrderSequenceError`. Sequences wrap at 2^31. `PartitionLog` checks it inside the append queue (`appendAsLeader` returns the original offsets with `duplicate: true` and writes nothing), updates it on every leader and follower write, and rebuilds it from batch headers on open (`Segment.headers()`, read in 1 MiB chunks) and after `truncateTo`; `truncateFullyAndStartAt` clears it. ReplicaManager maps the error to OUT_OF_ORDER_SEQUENCE. Tests: `packages/storage/test/producer-state.test.ts` and `tests/integration/idempotence.test.ts` (new ids each time, duplicate/gap over the wire, and a new leader recognising a resent batch after the old leader dies).
  - Step 2, the batching producer (`packages/client/src/producer.ts`, ADR 0005): `send()` picks the partition (murmur2 for keys; keyless records stick to one partition until its batch is sent), reserves `buffer.memory` (waits while it is used up; `blockedSends`/`bufferedBytes` show it) and appends to the partition's open batch. A batch goes out when it reaches `batchSize` (16 384) or has waited `lingerMs` (5); each drain pass sends every ready batch for one leader in one Produce request, at most `maxInFlightRequestsPerConnection` (5) requests per broker and one batch per partition, so retries never reorder records. Retriable errors back off (`retryBackoffMs` doubling to 1 s) until `deliveryTimeoutMs`, then fail with the last error. gzip via `compression`. Idempotence is on by default with acks=all: InitProducerId once, per-partition sequences fixed at the first attempt (a retry resends the same bytes), and a new producer id after OUT_OF_ORDER_SEQUENCE or a batch that failed after being sent. `flush()` also waits for sends still picking a partition or waiting for memory. `stats` counts requests, batches, records, retries and producer id resets. Tests: `packages/client/test/producer.test.ts` (fake cluster) plus the whole integration suite, including the verifier, on the new producer.
  - Step 3, the benchmark: `npm run bench` (`bench/producer-bench.ts`; `--records=N`, default 20 000) starts three in-process brokers and runs the unbatched baseline (`bench/unbatched-producer.ts`, the producer as it was before Phase 6), the batching producer, and batching + gzip, at acks=1 and acks=all, then writes `bench/results.md` (Prettier-formatted). Recorded: batching sends 9.8x the records per second at acks=1 and 5.4x at acks=all, with about 165x fewer Produce requests (Done-when 1). `tests/integration/bench.test.ts` runs it small and checks the request counts.
  - Step 4, Toxiproxy retry test: adds a `ClusterClient.mapAddress` option so only the test producer connects through proxies, Compose and CI Toxiproxy services, and brokers bound to `0.0.0.0` on Linux. `tests/integration/toxiproxy.test.ts` injects downstream `limit_data` faults, checks retries have no duplicates with idempotence, and includes a non-idempotent control that confirms duplicate writes. CI run 46437456824 passed: all 10 integration files / 59 tests, including both Toxiproxy cases; lint, typecheck, build, unit tests (152), and Compose checks also passed. Local integration execution was unavailable because Docker Desktop was not running.
- **Phase 5 recap (done):**
  - Protocol: FindCoordinator (6), JoinGroup (7), Heartbeat (8), LeaveGroup (9), OffsetCommit (10) and OffsetFetch (11) JSON schemas in `packages/protocol/src/messages/json.ts`, as listed in docs/PLAN.md.
  - `packages/controller/src/group-coordinator.ts` (`GroupCoordinator`): run by the active controller and created on activation, stopped (waiting joins get NOT_COORDINATOR) on deactivation or crash. Eager rebalances assigned on the server: JoinGroup waits until every known member rejoins or `rebalance.timeout.ms` drops the stragglers, then the generation bumps. A group that was empty waits `initialRebalanceDelayMs` (300 ms) for more members first. Members silent for `session.timeout.ms` are evicted. Heartbeat and OffsetCommit check the member id and generation (UNKNOWN_MEMBER_ID / ILLEGAL_GENERATION). Offset writes go through `withControllerEpoch`. Group state lives in coordinator memory (as PLAN.md says), so a new coordinator starts every group empty at generation 0.
  - `packages/controller/src/assignors.ts`: range and round-robin, with members sorted by id.
  - `MetadataStore.commitOffsets`/`fetchOffsets`/`listGroups` (the `consumer_offsets` table).
  - Broker routes for the six APIs; FindCoordinator answers with the controller from the metadata cache.
  - Client: `GroupMembership` (`packages/client/src/group.ts`) joins, heartbeats in the background (one at a time; answers that come back after a newer join or leave are ignored), commits with member id + generation, and looks up the coordinator again on transport errors or NOT_COORDINATOR. `Consumer.subscribe()` rejoins when told to, commits before an eager rebalance, starts new partitions at their committed offsets (retrying the OffsetFetch on the next poll if it fails, never falling back to `auto.offset.reset` then), auto-commits every `autoCommitIntervalMs`, and commits + leaves on `close()`. `AdminClient.committedOffsets`/`groupLag`, `trib consume --group` (with `-n`, it rewinds to the first unprinted record per partition before committing, so it commits only what it printed) and `trib groups lag`.
  - Tests: `packages/controller/test/assignors.test.ts`, `packages/controller/test/group-coordinator.test.ts` (rebalance timeout drops a straggler, session eviction, leave, stop), `packages/client/test/group.test.ts` (late heartbeat answer, one heartbeat in flight, OffsetFetch retry), and `tests/integration/groups.test.ts`: 3 consumers split 6 partitions 2 each (Done-when 1), a crashed consumer's partitions move within session timeout + rebalance (Done-when 2), clean leave, a stale-generation commit is rejected (Done-when 3), lag = HW - committed for the API and `trib groups lag` (Done-when 4), `trib consume --group -n` then a second run print every record exactly once, and a member resumes from committed offsets after the coordinator (the controller) dies.
  - Delivery is at-least-once across a coordinator failover: the new coordinator does not know the old member, so the commit made while rejoining is rejected and the member re-reads from its last committed offset. That was why the failover test used to fail about half the time (it counted records instead of distinct values).
- **Phase 4 recap (for context):** replica fetchers with leader-epoch truncation, HW = min LEO over the ISR, ISR shrink/expand through AlterPartition, `acks=all` in the produce purgatory with NOT_ENOUGH_REPLICAS, and leader election from the ISR with epoch fencing (ADR 0004 caps min ISR at the replication factor). `tests/helpers/verifier.ts` is the chaos verifier; `tests/integration/{replication,verifier,truncation}.test.ts` run in-process and `tests/chaos/replication.test.ts` runs in containers.
- **Phase 3 recap (for context):**
  - `packages/controller` holds the lease, heartbeats, PG `MetadataStore` with epoch-fenced transactions, assignment, the `Controller` and the group coordinator.
  - Brokers run in cluster mode (PG + Redis) and apply LeaderAndIsr/UpdateMetadata only from current controller epochs.
  - `tests/helpers/cluster.ts` is the in-process harness; `tests/chaos/` is the container harness (ADR 0003), run in CI with `gh workflow run CI --ref main`.
- **Next step:** Phase 7, Operations: add broker metrics with prom-client, then implement the admin API, dashboard and Grafana panels; verify broker-down and under-replicated indicators with Playwright.
- **Implementation notes:**
  - Segment and index files are opened `O_RDWR|O_CREAT` with explicit write positions, because Windows cannot truncate a file opened in append mode.
  - The dev laptop has 7.7 GB RAM. Building the image and running the 3-broker chaos stack locally ran out of memory (Docker Desktop stopped once). Run chaos tests in GitHub Actions with `gh workflow run CI --ref main`, and restart the dev DBs with `docker compose -f docker/docker-compose.yml up -d --wait` after a Docker restart.
  - The laptop can also run out of commit memory (page file) while the browser, VS Code and the Docker WSL VM are all open. Node then dies with "Fatal process out of memory: Zone", Git Bash cannot fork, and Windows reports "The paging file is too small". This is the machine, not the code. Check free commit with `(Get-CimInstance Win32_OperatingSystem).FreeVirtualMemory` and wait for it to recover before running tests.
  - In Git Bash, `npm run` scripts fail with `'"node"' is not recognized`; run npm from PowerShell.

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
- [x] **Phase 5: Consumer groups**
  - [x] Three consumers split six partitions two each (`tests/integration/groups.test.ts`)
  - [x] Killing one consumer hands its partitions to the others within one session timeout plus a rebalance
  - [x] A stale-generation commit is rejected
  - [x] Reported lag matches HW minus the committed offset (API and `trib groups lag`); CI run 45101137749 green
- [x] **Phase 6: Producer upgrades (batching and idempotence)**
  - [x] The benchmark shows batching beating the unbatched Phase 2 producer, recorded in `bench/results.md`
  - [x] A test that drops produce responses through Toxiproxy to force retries finds no duplicates with idempotence on (CI run 46437456824)
- [ ] **Phase 7: Operations**
  - [x] Stopping a broker shows up on the dashboard and in Grafana within seconds and clears after a restart
  - [x] The under-replicated panels light up too (once Phase 4 exists)
  - [x] Playwright tests pass for every dashboard page
- [x] **Phase 8: Hardening and showcase**
  - [x] CI is green
  - [x] The chaos suite passes on repeated seeded runs
  - [x] Someone new can start a 3-broker cluster from the README with one command
