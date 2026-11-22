# 0002: Integration tests also run on every push to `main`

- Date: 2026-11-23
- Status: Accepted

## Context

PLAN.md's CI section runs lint, typecheck and unit tests on every push, and integration tests only on pull requests. Development here is autonomous and pushes small commits straight to `main`, with no pull requests, so integration tests would never run in CI.

## Decision

- The `integration` job runs on every push to `main` and on every pull request, with PostgreSQL and Redis as GitHub Actions service containers, as the plan says.
- A small `compose` job also runs on push and pull request. It starts `docker/docker-compose.yml`, runs `npm run migrate` against the fresh databases, and checks that the schema exists. This proves the Phase 0 checks on a clean Linux machine.
- The chaos suite stays nightly and on demand through `workflow_dispatch`.

## Consequences

- Each push uses a few more free Actions minutes; the integration and compose jobs run in parallel with `check`.
