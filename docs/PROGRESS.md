# Progress

## Resume here

- **Current phase:** Phase 1: Storage engine, in progress. Phase 0 is done and tagged `phase-0`.
- **Done so far (Phase 1):**
  - `packages/protocol` has zig-zag varints, `BufferWriter`/`BufferReader` and `crc32`.
  - `packages/protocol/src/record-batch.ts` has the record batch codec. It covers the 60-byte header with field offsets in `BatchField`, varint records, gzip (attributes bits 0-2), and CRC over attributes..end. It also has `validateBatch`, `stampBatch` (baseOffset/leaderEpoch, outside the CRC), `scanBatches` and `nextOffsetAfter`, plus async and sync encode/decode. Offsets, timestamps and producer ids are JS numbers (safe up to 2^53).
- **Next step:** Phase 1, step 3: `packages/storage`, starting with segment files plus the sparse offset index (`NNNNNNNNNNNNNNNNNNNN.log` / `.index`, 8-byte entries of relative offset int32 and position int32). Then the partition log (per-partition append queue, LEO, segment roll on `segment.bytes`/`segment.ms`, reads by offset with `maxBytes` that always return at least one batch), then flush policy, retention, crash recovery with the `.clean-shutdown` marker, and `leader-epoch-checkpoint`.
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
- [ ] **Phase 1: Storage engine**
  - [ ] A test appends 1,000,000 records across many segments, reopens the log, and reads back identical bytes
  - [ ] Chopping random bytes off the tail makes recovery truncate to the last valid batch
  - [ ] Retention deletes only closed segments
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
