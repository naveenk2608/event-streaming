# 0006: Phase 9 starts with an embedded Raft controller quorum

- Date: 2026-11-30
- Status: Accepted

## Context

Phases 0-8 are complete. PostgreSQL and Redis currently provide controller durability and liveness, but the roadmap lists a Raft quorum as the deepest stretch goal: a controller that replicates metadata decisions through a consensus log instead of leasing one process in Redis.

## Decision

- Begin Phase 9 with a small Raft implementation in `@tributary/controller`.
- The consensus core owns elections, terms, vote requests, AppendEntries, log replication and commit advancement.
- The existing PostgreSQL/Redis controller remains active until the Raft state machine is integrated and has enough failover coverage.
- Phase 9 does not change the record batch format, frame layout, error codes or existing client protocol.

## Consequences

- Phase 9 can be delivered in testable slices: consensus core, controller command log, broker integration, then cutover.
- The old controller implementation stays available until its replacement passes leader failover and stale-controller fencing tests.
