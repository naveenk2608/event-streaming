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

## Update (2026-12-23): the consensus core

The first version of the core could stall and could commit entries it had not verified. The core now:

- re-arms the election timer when an election starts, so a split vote leads to another election in a new term instead of a candidate that waits forever;
- ignores replies to requests from an earlier term, and never moves a follower's match index backwards;
- commits on a follower only up to the last entry the leader's request proved matches (`min(leaderCommit, prevLogIndex + entries)`), not to the end of its own log;
- truncates a follower's log from a conflicting entry, and backs the leader's next index up using the follower's hint;
- persists term, vote and log through `RaftStorage` (in memory for tests, `FileRaftStorage` with an atomic rename for brokers) before it answers an RPC or acknowledges a command;
- runs every state change on one serial queue, so storage waits never interleave two updates.

Tests cover one leader per term over many seeds, ordered commit on every node, follower and stale-term rejection, failover, a partitioned old leader in a five-node quorum stepping down and discarding its uncommitted entry, split votes, and restarts.
