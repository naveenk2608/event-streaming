# Progress

## Resume here

- **Current phase:** Phase 3: Cluster and controller, in progress. Phases 0-2 are done and tagged `phase-0`..`phase-2`.
- **Done so far (Phase 3):** the in-process cluster and controller work. Every Phase 3 check passes in `tests/integration/cluster.test.ts`.
  - `packages/controller`:
    - `ControllerLease`: `SET NX PX`, Lua compare-and-set renew/release, monotonic deadline with a safety margin.
    - `BrokerHeartbeat` + `liveBrokers`.
    - `MetadataStore`: brokers, controller epoch bump, `withControllerEpoch` (locks the cluster row FOR UPDATE and aborts on a stale epoch), topics/partitions, `updatePartition` guarded by partition epoch.
    - `assignReplicas` (random start, round robin) and `topic-config.ts` (validation).
    - `Controller`: election plus a timed retry right after the lease expires, activation (epoch bump, load state, full LeaderAndIsr + UpdateMetadata), liveness loop, CreateTopics/DeleteTopics behind the epoch fence, `testHooks.beforeAction` fault injection, `pushMetadata()`.
  - `packages/protocol`: LeaderAndIsr/UpdateMetadata JSON schemas.
  - `packages/broker`: cluster mode only; the Phase 2 local metadata store is gone.
    - `Broker.start` runs migrations, registers in PG, heartbeats, loads metadata from PG once, then follows UpdateMetadata.
    - `applyLeaderAndIsr`/`applyUpdateMetadata` reject older controller epochs (`STALE_CONTROLLER_EPOCH`).
    - CreateTopics/DeleteTopics go to the local controller or answer NOT_CONTROLLER.
    - `crash()` exists for tests; `ConnectionPoolTransport` carries controller requests.
  - The client `Producer` retries retriable errors with a metadata refresh until `delivery.timeout.ms`.
  - `tests/helpers/cluster.ts` provides `startCluster({ brokers })`, `killBroker`, `stopBroker`, `restartBroker`, `waitForController` and `waitForTopic`, with a throwaway DB and a private Redis prefix per cluster.
- **Next step:** Phase 3, step 2: the broker Docker image (`docker/Dockerfile`) and a 3-broker Compose stack (brokers on 9091-9093, metrics ports reserved 9401-9403). Then the container chaos harness (`tests/chaos/`) that uses `docker kill` and `docker pause`. First chaos test: pause the controller's container past its lease, unpause, and check that it is fenced. Run it through `workflow_dispatch` on GitHub Actions (Linux). Record ADR 0003 (chaos tests run brokers in containers and pause them with `docker pause`, per the user's instruction). Then tick Phase 3 and tag it.
- **Implementation notes:** Segment and index files are opened `O_RDWR|O_CREAT` with explicit write positions, because Windows cannot truncate a file opened in append mode.
- **Environment:** Windows 11 dev machine, Node 22.16, npm 10.9, Docker 29.8 with Docker Desktop running. Remote is `origin` = github.com/naveenk2608/event-streaming, branch `main`. Run npm and npx from PowerShell: from Git Bash, package scripts that call `node` through `cmd.exe` fail (`'node' is not recognized`). In Git Bash, call tools directly instead, e.g. `node node_modules/prettier/bin/prettier.cjs`.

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
- [ ] **Phase 3: Cluster and controller**
  - [ ] Three brokers form a cluster and spread partitions evenly
  - [ ] Killing the controller elects a new one within the lease period
  - [ ] A paused-then-resumed old controller has its requests rejected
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
