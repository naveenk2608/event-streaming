# Tributary

A Kafka-style distributed event streaming platform, written from scratch in TypeScript.
Design: docs/PLAN.md. Progress: docs/PROGRESS.md. Decisions: docs/decisions/.

## Stack
- Node.js LTS, TypeScript strict mode, ES modules, npm workspaces (packages/*)
- Brokers speak a custom binary protocol over TCP (node:net); the admin API is Fastify
- PostgreSQL holds cluster metadata and consumer offsets; Redis holds the controller lease and heartbeats
- Vitest and fast-check for tests, Playwright for the dashboard, Docker Compose for local clusters

## Commands
- npm run build / npm run typecheck / npm run lint
- npm test (unit) / npm run test:integration / npm run test:chaos
- docker compose -f docker/docker-compose.yml up -d

## Autonomous mode
- Never ask the user anything. Decide and keep going. If a decision changes PLAN.md, record it as a short ADR in docs/decisions/.
- Work through phases 0 to 8 in the order given in docs/PLAN.md. After Phase 3, if one track gets stuck, move to another: 4 then 6, 5, and 7 are independent of each other.
- For every step: write the tests, implement, run them until they pass, then commit and push straight away. Make small commits and push after every green step.
- Update the "Resume here" section of docs/PROGRESS.md in every commit, so a fresh session can continue from that file alone.
- When a phase's "Done when" checks pass, tick it in docs/PROGRESS.md, tag the commit phase-N, and push the tag.
- If a test still fails after five genuine fix attempts, write it up under Known issues in PROGRESS.md with what you tried, mark the test skipped with a comment pointing there, and move on. Never delete or weaken a test to make it pass.
- Never force-push, rewrite history or commit secrets.
- Use only free, local tools: no AWS, no paid services, no sign-ups.
- Stop only if something needs a credential, login, token or paid account you don't have, including a git push that fails on authentication. Before stopping, commit everything and write exactly what is needed under a BLOCKED heading at the top of docs/PROGRESS.md.
- Run long commands with timeouts, and shut down any containers or servers you started once you no longer need them.

## Rules
- Every change comes with tests; a phase is done only when its "Done when" checks pass.
- Never change the record batch format, frame layout, error codes or schema without updating docs/PLAN.md and adding an ADR.
- Every fenced request carries its epoch (controller, leader, partition, generation); never skip an epoch check.
- Never block the event loop: no sync fs calls in request paths, and chunk long loops.
- Use the shared pino logger and zod config loader; no console.log in packages.
- Tests use random ports and temp directories, clean up after themselves, and never use fixed sleeps (use waitFor).
