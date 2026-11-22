# Progress

## Resume here

- **Current phase:** Phase 0: Foundations. Not started; only the setup commit exists (CLAUDE.md, docs/PLAN.md, this file, .gitignore).
- **Next step:** Phase 0, step 1: the npm-workspaces root (`package.json`, strict ESM `tsconfig.base.json`, ESLint + Prettier, Vitest) with one empty package per folder in the PLAN.md layout and a smoke test that `npm test` runs. Then the CI workflow, then Docker Compose with PostgreSQL and Redis, then the pino logger, zod config loader and SQL migration runner.
- **Environment:** Windows 11 dev machine, Node 22.16, npm 10.9, Docker 29.8 (Docker Desktop was not running at setup; start it before `docker compose up`). Remote is `origin` = github.com/naveenk2608/event-streaming, branch `main`.

### Known issues

- None yet.
- Heads-up for Phases 4 and 8: Windows has no SIGSTOP, so pause-based chaos tests (paused controller, paused follower) need a Linux runner such as Docker or GitHub Actions.

## Phases

- [ ] **Phase 0: Foundations**
  - [ ] `npm test` passes locally
  - [ ] `npm test` passes in CI
  - [ ] `docker compose up` starts PostgreSQL and Redis
  - [ ] The migration runner creates the schema from scratch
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
