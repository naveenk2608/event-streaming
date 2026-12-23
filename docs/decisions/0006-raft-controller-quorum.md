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

## Update (2026-12-23): the controller runs on the quorum

The controller can now run on the quorum instead of the lease. A broker chooses with `controllerMode` (`TRIB_CONTROLLER_MODE`): `lease` keeps the core plan, and `raft` needs no PostgreSQL or Redis.

- **Voters.** `controllerQuorumVoters` lists the voters as `id@host:port` (Kafka's `controller.quorum.voters`), and every broker gets the same list. A broker in the list runs a `RaftNode` beside its partitions (combined mode) and keeps its term, vote, log and snapshot in `controller-quorum.json` in its data directory. Raft RPCs travel over the broker port as RaftVote (18), RaftAppend (19) and RaftInstallSnapshot (20).
- **State machine.** `MetadataImage` applies the committed commands: RegisterBroker, a Batch of topic and partition changes (all or nothing, each partition change checked against its expected partition epoch), CommitOffsets, GroupGeneration and AllocateProducerIds. Every voter holds the same image, so the next controller starts from it rather than from PostgreSQL.
- **Controller and fencing.** The quorum leader is the controller, and its controller epoch is its Raft term. It starts by committing a LeaderChange entry, which applies everything earlier terms committed. It acts only while it leads in that term and has heard from a majority within the minimum election timeout. Proposals carry the expected term and are refused under any other, and the image refuses commands from an epoch older than its newest LeaderChange. Brokers still reject controller requests from an older epoch.
- **Liveness.** Brokers send BrokerHeartbeat (21) to every voter instead of refreshing a Redis key. The heartbeat carries the broker's address and incarnation, and a clean shutdown sends a final one that marks the broker gone. Every voter tracks sessions, so a new leader knows at once which brokers are alive. The leader registers new or moved brokers through the log.
- **Raft core additions.** Pre-votes, so a voter cut off from the others cannot raise its term and depose a healthy leader on return. Check-quorum, so a leader that cannot reach a majority steps down. Snapshots every `raft.snapshotThreshold` applied entries (default 1 000), with InstallSnapshot for a voter that fell behind. `propose()` resolves with the apply result once the entry commits, and rejects when leadership is lost.
- **Limits.** A three-voter quorum survives one voter failure, so the integration runs that kill two of three brokers use five voters in Raft mode. A broker cannot switch modes with existing data, because the two modes keep metadata in different places. Groups still rebalance after a coordinator failover, as before, but generations continue from the last one recorded. The admin API reads only through the brokers in Raft mode (`TRIB_ADMIN_USE_STORES=false`), so it cannot list a stopped broker as down.

Lease mode stays the default until Raft mode has run in the container chaos suite. CI runs the whole integration suite in both modes.

Tests: `packages/controller/test/raft.test.ts` (pre-vote, check-quorum, proposals, snapshots), `packages/controller/test/metadata-image.test.ts`, and `tests/integration/controller-quorum.test.ts`. The quorum tests check each Done-when item: one leader that is the only active controller; commands committed with identical images on every voter; a replacement after the controller dies, with every acknowledged record kept; follower and stale-term writes refused; a cut-off controller's resumed action failing; offsets and producer ids surviving failover; a full restart from the quorum files alone; and snapshot catch-up. With `TRIB_TEST_CONTROLLER_MODE=raft`, the cluster, replication, consumer-group, idempotence, truncation, compaction, metrics and Toxiproxy suites pass on the quorum controller. The two admin-API tests and the PostgreSQL-fence test are lease-only and are skipped.
