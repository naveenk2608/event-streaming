# Progress

## Resume here

- **Current phase:** Phase 2: Single broker over TCP, in progress. Phases 0 and 1 are done and tagged `phase-0` and `phase-1`.
- **Done so far (Phase 2):** all Phase 2 code is in. Waiting on CI before ticking Phase 2 and tagging `phase-2`.
  - `packages/protocol`: frames, API keys, error codes, binary Produce/Fetch bodies, JSON control bodies (zod).
  - `packages/broker`:
    - `ClientConnection`: pipelined, answers in order, pauses reading on `write()===false` or at `maxInflightRequestsPerConnection`.
    - `Purgatory`/`DelayedOperation`: watch before the first try; concurrent checks collapse.
    - `ReplicaManager`: produce/fetch. Fetch waits on keys `hw:` (consumers) and `leo:` (followers).
    - `Partition`: HW = LEO while each partition has one replica.
    - `LocalMetadataStore` (`__metadata.json`), `MetadataCache`, `handlers.ts` (Produce, Fetch, ListOffsets, Metadata, CreateTopics, DeleteTopics) and `Broker`, plus `src/bin/broker.ts` (`npm run broker`).
  - `packages/client`: `BrokerConnection`, `ClusterClient` (metadata, routing), `AdminClient`, Phase 2 `Producer` (one record per batch, murmur2 checked against Kafka's vectors), `Consumer` (manual `assign`, `seek`, `poll`, `auto.offset.reset`).
  - `packages/cli`: `run(argv, io)` with `topics create|describe|list|delete`, `produce` and `consume` (`npm run trib -- ...`).
  - Tests: `tests/integration/single-broker.test.ts` covers the CLI round trip, per-key order over 100k records on 3 partitions, and idle/waiting long-poll fetches, plus error paths and restart. `packages/broker/test/connection.test.ts` covers ordering and backpressure.
- **Next step:** Confirm CI is green, tick Phase 2, tag `phase-2`. Then Phase 3, step 1: write the paused-controller fencing test first (it will need brokers in containers + `docker pause` in CI; locally, an in-process "paused" controller can be simulated by stopping its lease renewal and event loop work). Then the Redis lease with compare-and-set renewal, broker registration + heartbeats, controller epoch in PostgreSQL, replica assignment, LeaderAndIsr / UpdateMetadata, the metadata cache on every broker, and clients that refresh on `NOT_LEADER_OR_FOLLOWER`.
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
- [ ] **Phase 2: Single broker over TCP**
  - [ ] A CLI round trip works
  - [ ] A 3-partition topic keeps per-key order across 100,000 records
  - [ ] An idle fetch returns after `maxWaitMs`
  - [ ] A waiting fetch returns as soon as data arrives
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
