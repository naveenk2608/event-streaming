# Progress

## Resume here

- **Current phase:** Phase 0: Foundations, in progress.
- **Done so far:** npm-workspaces monorepo with every package from the layout (plus `packages/common`), strict ESM TypeScript (`tsconfig.base.json`; root `tsconfig.json` typechecks from source via the `source` export condition; `tsconfig.build.json` builds with project references), ESLint flat config + Prettier, Vitest configs for unit / integration / chaos, and a smoke test per package. `npm run build`, `npm run typecheck`, `npm run lint` and `npm test` all pass.
- **Next step:** Phase 0, step 2: the GitHub Actions workflow (`.github/workflows/ci.yml`). Then Docker Compose with PostgreSQL and Redis, then the pino logger, zod config loader and `waitFor` in `packages/common`, then the SQL migration runner in `packages/controller`.
- **Environment:** Windows 11 dev machine, Node 22.16, npm 10.9, Docker 29.8 with Docker Desktop running. Remote is `origin` = github.com/naveenk2608/event-streaming, branch `main`. Run npm and npx from PowerShell: from Git Bash, package scripts that call `node` through `cmd.exe` fail (`'node' is not recognized`). In Git Bash, call tools directly instead, e.g. `node node_modules/prettier/bin/prettier.cjs`.

### Known issues

- None yet.
- Pause-based chaos tests (paused controller, paused follower) use `docker pause` on brokers running in containers and run in GitHub Actions on Linux. That was the user's instruction, because Windows has no SIGSTOP; it needs an ADR when the chaos harness is built.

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
