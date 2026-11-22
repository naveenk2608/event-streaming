# Progress

## Resume here

- **Current phase:** Phase 0: Foundations. All code is in; waiting on the first CI run before ticking it and tagging `phase-0`.
- **Done so far:**
  - npm-workspaces monorepo with every package from the layout, plus `packages/common` (ADR 0001).
  - Strict ESM TypeScript. `tsconfig.base.json` holds the shared options. The root `tsconfig.json` typechecks from source through the `source` export condition, and `tsconfig.build.json` builds with project references.
  - ESLint flat config and Prettier. `CLAUDE.md` and `docs/PLAN.md` are excluded from Prettier.
  - Vitest configs: `vitest.config.ts` runs unit tests (`packages/*/test/*.test.ts`). `vitest.integration.config.ts` runs `*.int.test.ts` and `tests/integration`. `vitest.chaos.config.ts` runs `tests/chaos`.
  - `packages/common` has `createLogger` (pino), `loadConfig` (zod; env `TRIB_*`, with `__` for nesting), `waitFor` and `delay`.
  - Docker Compose (`docker/docker-compose.yml`) with PostgreSQL 17 and Redis 7.
  - `packages/controller` has the migration runner (`runMigrations`, `npm run migrate`), with migrations in `packages/controller/migrations/`. `tests/helpers/pg.ts` creates throwaway databases.
  - The CI workflow (`.github/workflows/ci.yml`) has jobs check, integration, compose and chaos (ADR 0002).
- **Next step:** Confirm CI is green, tick Phase 0, tag `phase-0`. Then Phase 1, step 1: varint (zig-zag) and CRC-32 helpers in `packages/protocol`, with round-trip and fast-check tests.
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
