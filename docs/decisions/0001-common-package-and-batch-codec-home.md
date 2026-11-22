# 0001: A shared `common` package, and the record batch codec lives in `protocol`

- Date: 2026-11-23
- Status: Accepted

## Context

Phase 0 asks for a shared pino logger and a zod config loader, but the repository layout in PLAN.md has no package for code that every other package uses.

The layout also puts "record batch encoding" in `packages/protocol`, while the Phase 1 text says the record batch codec is built "in `packages/storage`". The producer in `packages/client` must build record batches too, and the client should not depend on the storage engine.

## Decision

- Add `packages/common` at the very bottom of the dependency graph. It holds the pino logger, the zod config loader, `waitFor` and other small helpers with no Tributary dependencies.
- The record batch codec (varints, CRC-32, batch and record encoding) lives in `packages/protocol`, as the layout says. `protocol` is pure encoding with no networking. `storage` depends on `protocol` for the codec, and Phase 1 still builds the codec first.

## Consequences

- Dependencies point one way: `common` → `protocol` → `storage` / `controller` / `client` → `broker` / `admin-api` / `cli`.
- PLAN.md's layout, dependency note and Phase 1 text are updated to match.
