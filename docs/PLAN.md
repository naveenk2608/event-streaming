# Distributed Event Streaming Platform: Design Plan

Plan as of 2026-11-22. Exported from the design doc on 2026-11-23, with its three diagrams redrawn in Mermaid. Changes after that are recorded as ADRs in `docs/decisions/` and folded back into this file.

## Overview

Tributary is a Kafka-style event streaming platform you build from scratch in TypeScript and run for free on your laptop. Producers append events to partitioned, replicated logs, and consumer groups read them back in order with committed offsets. The name is a working title, so rename it freely.

The goal is a resume-grade systems project that proves you understand distributed logs, not a Kafka replacement. The finished demo kills a broker mid-load and shows zero acknowledged events lost, per-partition order intact, and consumers rebalancing on their own.

Everything runs locally in Docker Compose, so there is no AWS or other paid hosting anywhere in the plan. The stack stays inside what you already use (TypeScript, PostgreSQL, Redis, Fastify, Vite, Vitest, Playwright, GitHub Actions), plus free Prometheus and Grafana for metrics.

The core plan leaves out Kafka wire compatibility, exactly-once transactions, multi-datacenter replication and security (TLS, authentication). Transactions and security come back as stretch goals once the core works.

## Guarantees

The platform makes three promises, and every later section exists to keep them: order within a partition, no loss of `acks=all` writes when one broker dies, and consumers never reading an event that could later disappear.

Order holds within a partition, not across a whole topic. Producers that need related events in order give them the same key, and the key's hash sends them all to one partition's log.

Durability follows the producer's `acks` setting. `acks=0` sends and forgets, `acks=1` waits for the leader's own write, and `acks=all` waits until every in-sync replica has the batch. With replication factor 3 and `min.insync.replicas=2`, an `acks=all` write fails fast with `NOT_ENOUGH_REPLICAS` instead of being accepted unsafely.

Visibility stops at the high watermark (HW), the point up to which every in-sync replica has copied the log. Consumers cannot fetch past it, so a leader crash never takes back an event someone already processed.

Delivery is at-least-once by default: consumers commit offsets after processing, so a crash in between replays a few events. Committing before processing gives at-most-once instead. The idempotent producer (Phase 6) removes duplicates caused by producer retries, while full exactly-once needs transactions and stays a stretch goal.

## Architecture

A cluster is three brokers that store partition logs, one of which also acts as controller, with PostgreSQL as the durable record of who leads what and Redis as the heartbeat and lease service.

**Brokers hold the logs; PostgreSQL and Redis decide who leads what.** Arrows point from the caller to the component it calls.

```mermaid
flowchart LR
  subgraph clients [Clients]
    P["Producers<br/>Batch records per partition; send each batch to its leader with acks 0, 1 or all"]
    C["Consumer group<br/>Members split the partitions, fetch from leaders, commit offsets"]
    CLI["trib CLI<br/>Create topics, produce, consume, check lag"]
  end
  subgraph cluster ["Broker cluster · 3 nodes"]
    B1["Broker 1 · controller<br/>Also stores partitions; holds the Redis lease, assigns leaders, applies ISR changes, runs groups"]
    B2["Broker 2<br/>Leads some partitions, follows others by fetching from leaders; logs on local disk"]
    B3["Broker 3<br/>Same job as broker 2; takes over as controller if broker 1 goes away"]
  end
  PG[("PostgreSQL<br/>Durable metadata: topics, replicas, leaders, ISR, epochs, committed offsets")]
  R[("Redis<br/>Controller lease and broker heartbeats, both as TTL keys")]
  PROM["Prometheus<br/>Scrapes /metrics from every broker; Grafana graphs it"]
  A["Admin API · Fastify<br/>Creates topics through AdminClient; reads lag and offsets from PostgreSQL"]
  D["Dashboard · Vite<br/>Brokers, ISR and lag, live over SSE"]
  P --> cluster
  C --> cluster
  CLI --> cluster
  cluster --> PG
  cluster --> R
  PROM --> cluster
  A --> cluster
  D --> A
```

Writes go from a producer straight to the partition's leader, and followers copy them by fetching. Reads go from consumers to the same leader and stop at the high watermark. The controller never touches event data: it decides leaders, records ISR changes and runs consumer groups.

Losing the controller pauses leader changes and group coordination for at most one lease period, while produce and fetch traffic keeps flowing. The admin API is a separate small service, so the dashboard never talks to brokers directly.

In Docker Compose, broker N listens for clients on TCP port 909N and serves metrics on 940N. The admin API uses port 8080, the dashboard 5173, Prometheus 9090 and Grafana 3000.

## Tech stack and repository layout

Everything is TypeScript in one npm-workspaces monorepo, with PostgreSQL and Redis handling coordination and only free tools around it.

| Concern | Choice | Why |
| --- | --- | --- |
| Runtime | Node.js (current LTS), TypeScript strict mode, ES modules | `node:net`, `node:fs` and `node:zlib` cover sockets, files, CRC-32 and gzip with no native add-ons |
| Broker transport | Raw TCP with length-prefixed binary frames | Teaches protocol design and keeps HTTP overhead off the hot path |
| Metadata store | PostgreSQL | Durable source of truth for topics, replicas, leaders, ISR, epochs and committed offsets |
| Liveness and election | Redis | Keys with a TTL give broker heartbeats and the controller lease |
| Admin API | Fastify with zod validation | HTTP plus server-sent events for the dashboard |
| CLI | commander | The `trib` command for topics, produce, consume and lag |
| Dashboard | Vite + TypeScript | Live view of brokers, partitions and consumer lag |
| Logging | pino | Structured JSON logs; Fastify already uses it |
| Metrics | prom-client, Prometheus, Grafana | Free and standard, all inside Docker Compose |
| Tests | Vitest, fast-check, Playwright, Toxiproxy | Unit, property-based, browser and network-fault tests |
| CI | GitHub Actions | Lint, typecheck and tests on every push |

```
tributary/
├── CLAUDE.md              # conventions Claude Code reads every session
├── docs/
│   ├── PLAN.md            # this document, exported as Markdown
│   ├── PROGRESS.md        # phase checklist, updated at the end of each session
│   └── decisions/         # short ADRs, one per change to this plan
├── packages/
│   ├── common/            # pino logger, zod config loader, waitFor (ADR 0001)
│   ├── protocol/          # frame codec, API keys, error codes, record batch encoding
│   ├── storage/           # segments, indexes, retention, crash recovery
│   ├── controller/        # metadata store, election, replica assignment, group coordinator
│   ├── broker/            # TCP server, partition manager, replication, purgatory
│   ├── client/            # Producer, Consumer, AdminClient
│   ├── admin-api/         # Fastify HTTP + SSE service for the dashboard
│   ├── cli/               # the trib command
│   └── dashboard/         # Vite + TypeScript UI
├── tests/
│   ├── integration/       # multi-broker clusters started in-process
│   └── chaos/             # kill, pause and partition brokers under load
├── bench/                 # load generator and recorded results
├── docker/                # Dockerfile, docker-compose.yml, Prometheus and Grafana config
└── .github/workflows/ci.yml
```

Dependencies point one way: `common` at the very bottom, `protocol` and `storage` above it (storage uses the record batch codec from protocol, ADR 0001), `controller`, `broker` and `client` above them, and `admin-api`, `cli` and `dashboard` on top. The controller code lives in its own package but runs inside whichever broker process holds the lease.

## Storage engine

Each partition is an append-only log split into segment files, and the broker never rewrites a byte once it is written. Build and test this first, because every other feature trusts it.

### On-disk layout

A partition is a directory such as `data/orders-2/`. Each segment is a pair of files named by the first offset it holds, zero-padded to 20 digits: `00000000000000000000.log` holds record batches and `00000000000000000000.index` maps offsets to byte positions. The newest segment is the active one; when it passes `segment.bytes` or `segment.ms` it is fsynced, closed, and a new one starts.

Each partition directory also holds `leader-epoch-checkpoint`, a small file of (leader epoch, start offset) pairs that replication uses to truncate safely after a failover. A `.clean-shutdown` marker in the data directory, written on graceful stop, lets startup skip the recovery scan.

### Record batch format

The leader stores each batch exactly as the producer sent it, after validating it and stamping its offset and epoch. Fetch responses then copy raw bytes from file to socket without decoding them, which is where most of a log's speed comes from. All integers are big-endian, and the fixed header is 60 bytes.

| Field | Type | Notes |
| --- | --- | --- |
| baseOffset | int64 | Stamped by the leader on append |
| batchLength | int32 | Bytes that follow this field |
| leaderEpoch | int32 | Stamped by the leader; outside the CRC so stamping stays cheap |
| crc | uint32 | CRC-32 of every byte after this field |
| attributes | int16 | Bits 0–2 hold compression (0 none, 1 gzip); bit 3 marks a batch rewritten by log compaction (ADR 0007); other bits reserved |
| lastOffsetDelta | int32 | recordCount − 1; in a compacted batch it keeps the original value, so it can be larger |
| firstTimestamp | int64 | Unix milliseconds of the first record |
| maxTimestamp | int64 | Largest record timestamp in the batch |
| producerId | int64 | −1 unless the producer is idempotent |
| producerEpoch | int16 | −1 unless the producer is idempotent |
| baseSequence | int32 | −1 unless the producer is idempotent |
| recordCount | int32 | Records in the batch; at least 1, or 0 in a compacted batch |
| records | bytes | The records, compressed as one block when compression is on |

Each record is: length, attributes (int8, unused), timestampDelta, offsetDelta, keyLength (−1 means null), key, valueLength, value, headerCount, then each header as key length, key, value length, value. Every length and delta is a zig-zag varint, as in Protocol Buffers. A record's offsetDelta equals its position in the batch, except in a compacted batch, where deltas only have to rise and stay within lastOffsetDelta. Producers may not send compacted batches; the leader rejects them as `CORRUPT_MESSAGE`.

### Append and read paths

Appends to one partition run one at a time through a per-partition queue. The leader checks the CRC, stamps `baseOffset` with the log end offset (LEO) and `leaderEpoch` with its current epoch, writes the batch to the active segment, adds an index entry every `index.interval.bytes`, and advances the LEO.

The index is sparse: each 8-byte entry holds the offset relative to the segment base (int32) and the file position (int32). It stays in memory as a Buffer and is appended to its file as it grows, so lookups never touch disk.

To read from an offset, binary-search the segment base offsets, binary-search that segment's index for the last entry at or below the target, then scan forward batch by batch. Return whole batches up to `maxBytes`, but always at least one, so one large batch cannot stall a reader. Consumers read only below the HW, while followers may read up to the LEO.

On a single machine, durability comes from `flush.ms`: fsync the active segment on that interval, or after every append when it is 0. Replication, not fsync, is the main durability story, so the benchmarks measure both settings instead of assuming the cost.

### Retention and recovery

A background task deletes closed segments whose newest timestamp is older than `retention.ms`, or the oldest ones while the partition is over `retention.bytes`. It never deletes the active segment. Deleting moves the log start offset forward, and fetches below it get `OFFSET_OUT_OF_RANGE`.

On a topic with `cleanup.policy=compact`, the same task compacts instead (Phase 10, ADR 0007). Each replica compacts its own log, and only closed segments wholly below the partition's HW, so nothing uncommitted decides what survives. It keeps the newest record per key, every null-key record, and tombstones until `delete.retention.ms` has passed. Offsets never change: a batch that loses records is rewritten with its offset range intact, and a run of batches that lose everything becomes one empty batch covering their range, so a follower's copy of a compacted log continues offset for offset. A producer's newest batch keeps a batch of its own, possibly empty, so the idempotent producer still recognises a resend. The rewrite goes to a temporary file that replaces the segment in one rename.

Without a clean-shutdown marker, startup scans each partition's active segment batch by batch, checking lengths and CRCs; closed segments were fsynced when they rolled, so they are skipped. The broker truncates the file at the first torn or corrupt batch, rebuilds the index from the scan, and sets the LEO from the last valid batch.

| Setting | Default | Meaning |
| --- | --- | --- |
| segment.bytes | 16 MiB | Roll the active segment at this size |
| segment.ms | 24 hours | Roll the active segment at this age |
| index.interval.bytes | 4096 | Log bytes between index entries |
| flush.ms | 1000 | fsync interval for the active segment; 0 means every append |
| retention.ms | 7 days | Delete closed segments older than this |
| retention.bytes | −1 (off) | Size cap per partition |
| retention.check.interval.ms | 300000 (5 minutes) | How often the retention and compaction task runs |
| cleanup.policy | delete | `delete` (retention as above), `compact` (log compaction only) or `compact,delete` (both) |
| delete.retention.ms | 86400000 (1 day) | How long compaction keeps a tombstone, measured from its record timestamp |

## Wire protocol

Clients and brokers talk over long-lived TCP connections using length-prefixed binary frames, so one connection carries many pipelined requests and a correlation id matches each response to its request.

```
Request:  int32 size | int16 apiKey | int16 apiVersion | int32 correlationId | int16 clientIdLength | clientId | body
Response: int32 size | int32 correlationId | body
```

The `size` field counts the bytes after itself, and responses on a connection come back in request order. Each body carries its own error codes, top-level and per partition, because one Produce can succeed on one partition and fail on another.

Produce, Fetch and replica fetches use a hand-written binary body, and record batches pass through as raw bytes. Control-plane APIs (metadata, topic admin, group and controller calls) carry a JSON body validated with zod, which keeps them easy to debug. Switch those to binary later only if profiling asks for it.

The connection reader collects incoming chunks in a list and cuts complete frames off the front, rejecting any frame over `socket.request.max.bytes` (100 MiB). When `socket.write()` returns false, the broker stops reading new requests from that connection until `drain`, so a slow client cannot exhaust memory.

| Key | API | From → to | Purpose |
| --- | --- | --- | --- |
| 0 | Produce | Producer → partition leader | Append batches with acks 0, 1 or all |
| 1 | Fetch | Consumer or follower → leader | Read from an offset; long-polls up to maxWaitMs |
| 2 | ListOffsets | Client → leader | Earliest offset, or latest (the HW) |
| 3 | Metadata | Client → any broker | Live brokers, controller, partition leaders and ISR |
| 4 | CreateTopics | AdminClient → controller | Create topics with partitions and replication factor |
| 5 | DeleteTopics | AdminClient → controller | Delete topics and their data |
| 6 | FindCoordinator | Consumer → any broker | Which broker coordinates a group |
| 7 | JoinGroup | Consumer → coordinator | Join; returns generation and assignment once the group settles |
| 8 | Heartbeat | Consumer → coordinator | Stay in the group and learn about rebalances |
| 9 | LeaveGroup | Consumer → coordinator | Leave cleanly so partitions move at once |
| 10 | OffsetCommit | Consumer → coordinator | Save processed offsets |
| 11 | OffsetFetch | Consumer → coordinator | Load committed offsets |
| 12 | LeaderAndIsr | Controller → brokers | Lead or follow these partitions at this leader epoch |
| 13 | UpdateMetadata | Controller → brokers | Refresh each broker's metadata cache |
| 14 | AlterPartition | Leader → controller | Propose an ISR shrink or expand |
| 15 | OffsetsForLeaderEpoch | Follower → leader | Where an epoch's offsets end, for safe truncation |
| 16 | InitProducerId | Producer → controller | Get a producer id and epoch for idempotent writes |
| 17 | DescribeGroups | AdminClient → coordinator | Groups with state, generation and members (ADR 0008) |

| Code | Name | Retriable | Client does |
| --- | --- | --- | --- |
| 0 | NONE | — | — |
| 1 | UNKNOWN_TOPIC_OR_PARTITION | Yes | Refresh metadata and retry |
| 2 | NOT_LEADER_OR_FOLLOWER | Yes | Refresh metadata, retry on the new leader |
| 3 | OFFSET_OUT_OF_RANGE | No | Reset using `auto.offset.reset` |
| 4 | CORRUPT_MESSAGE | No | Report it: a bug or damaged bytes |
| 5 | NOT_ENOUGH_REPLICAS | Yes | Back off and retry |
| 6 | REQUEST_TIMED_OUT | Yes | Retry |
| 7 | NOT_CONTROLLER | Yes | Find the controller through Metadata and retry |
| 8 | STALE_CONTROLLER_EPOCH | No | Broker side only: drop the request |
| 9 | FENCED_LEADER_EPOCH | Yes | Refresh metadata and retry |
| 10 | NOT_COORDINATOR | Yes | Call FindCoordinator again |
| 11 | ILLEGAL_GENERATION | No | Rejoin the group |
| 12 | UNKNOWN_MEMBER_ID | No | Rejoin without a member id |
| 13 | REBALANCE_IN_PROGRESS | No | Commit what it can, then rejoin |
| 14 | TOPIC_ALREADY_EXISTS | No | Report it |
| 15 | INVALID_REQUEST | No | Report it: a client bug |
| 16 | OUT_OF_ORDER_SEQUENCE | No | Idempotent producer resets its producer id |

A Fetch that cannot meet its `minBytes` right away waits in a purgatory keyed by partition. An append wakes waiting follower fetches, an HW advance wakes waiting consumer fetches, and a timer answers each one with whatever exists at `maxWaitMs`. The same purgatory parks `acks=all` produce requests until the HW passes their last offset or `timeoutMs` expires.

## Cluster metadata and controller

One broker at a time is the controller: it holds a lease in Redis, makes every metadata write to PostgreSQL, and tells the other brokers which partitions they lead or follow. If it dies, another broker takes over within one 10-second lease period.

Kafka solves this with its own built-in Raft quorum, and building one is a project in itself. The core plan borrows PostgreSQL for durable state and Redis for liveness instead, and keeps a Raft controller as the biggest stretch goal.

### Liveness and election

Each broker registers in the `brokers` table on start, then refreshes `trib:broker:<id>` in Redis every 2 seconds with a 6-second TTL. The controller checks those keys every second and treats a missing key as a dead broker.

Every broker tries `SET trib:controller <id> NX PX 10000` every 2 seconds. The winner renews every 3 seconds with a Lua script that extends the TTL only while the value is still its own id. On winning, it bumps `cluster.controller_epoch` in PostgreSQL and stamps that epoch on every request it sends.

A controller that cannot renew must stop acting at once, so it checks its lease against a monotonic clock before each action. As a second line of defense, brokers reject requests with an older controller epoch. Every controller transaction also locks the `cluster` row first and aborts unless `controller_epoch` still equals its own, so a paused old controller that wakes up cannot change anything.

### Topic creation and assignment

CreateTopics goes to the controller, which spreads replicas round-robin across live brokers. The broker list is rotated by a random start per topic, partition p takes the next replication-factor brokers from position p, and the first of them is the preferred leader. The controller inserts the topic and partition rows in one transaction, sends LeaderAndIsr to the affected brokers, and sends UpdateMetadata to all of them.

Every broker keeps the full metadata (brokers, topics, leaders, ISR) in memory, so any broker can answer a Metadata request. A starting broker loads it from PostgreSQL once, then follows the controller's UpdateMetadata requests.

### Schema

```sql
CREATE TABLE cluster (
  id               smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  controller_epoch bigint   NOT NULL DEFAULT 0
);

CREATE TABLE brokers (
  broker_id     int  PRIMARY KEY,
  host          text NOT NULL,
  port          int  NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE topics (
  name               text  PRIMARY KEY,
  topic_id           uuid  NOT NULL UNIQUE,
  partition_count    int   NOT NULL CHECK (partition_count > 0),
  replication_factor int   NOT NULL CHECK (replication_factor > 0),
  config             jsonb NOT NULL DEFAULT '{}',
  created_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE partitions (
  topic           text  NOT NULL REFERENCES topics(name) ON DELETE CASCADE,
  partition       int   NOT NULL,
  replicas        int[] NOT NULL,           -- preferred leader first
  leader          int,                      -- NULL while offline
  leader_epoch    int   NOT NULL DEFAULT 0,
  isr             int[] NOT NULL,
  partition_epoch int   NOT NULL DEFAULT 0, -- bumps on every leader or ISR change
  PRIMARY KEY (topic, partition)
);

CREATE TABLE consumer_offsets (
  group_id     text   NOT NULL,
  topic        text   NOT NULL,
  partition    int    NOT NULL,
  committed    bigint NOT NULL,              -- next offset to read
  metadata     text,
  committed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (group_id, topic, partition)
);

CREATE SEQUENCE producer_id_seq;            -- InitProducerId hands these out
```

### Redis keys

| Key | TTL | Written by | Purpose |
| --- | --- | --- | --- |
| `trib:controller` | 10 s | Any broker with SET NX, renewed by the holder | Controller lease; the value is the holder's broker id |
| `trib:broker:<id>` | 6 s | Each broker every 2 s | Liveness heartbeat |
| `trib:events` | none (pub/sub channel) | Controller | Tells the admin API to push a dashboard refresh |

### Epochs and fencing

Four counters stop stale actors from doing damage, and every request one of them guards must carry it.

| Counter | Stored in | Bumped when | Rejects |
| --- | --- | --- | --- |
| Controller epoch | `cluster.controller_epoch` | A broker wins the controller lease | Requests and PostgreSQL writes from an old controller |
| Leader epoch | `partitions.leader_epoch`, stamped on every batch | A partition gets a new leader | Produce and fetch aimed at a deposed leader; guides follower truncation |
| Partition epoch | `partitions.partition_epoch` | Any change to leader or ISR | AlterPartition proposals built on stale state |
| Group generation | Coordinator memory | A rebalance completes | Commits and heartbeats from zombie consumers |

## Replication and failover

Every partition has one leader and a set of followers that pull from it exactly as consumers do, and a write counts as committed only once every in-sync replica has it.

**The ack waits until every in-sync replica has the batch.** Followers pull from the leader; nothing is pushed to them.

```mermaid
sequenceDiagram
  participant P as Producer
  participant L as Leader
  participant F as Followers in the ISR
  F->>L: Fetch from own LEO#59; waits for data
  P->>L: Produce, acks=all
  Note over L: Append to log#59; LEO moves and wakes the parked fetch
  L->>F: Records plus current HW
  Note over F: Append#59; LEO catches up
  F->>L: Next fetch reports new LEO
  Note over L: Every ISR replica has it, so the HW moves past it
  L->>P: Ack with the offset
  Note over L: Consumers can now read it
```

The leader never pushes data. Each follower's next fetch doubles as its acknowledgement, because it reports how far that follower has written.

### In-sync replicas and the high watermark

Each follower runs one replica fetcher per source broker, sending Fetch requests that carry its replica id and its own LEO. The leader learns each follower's position from those fetches. A follower stays in the in-sync replica set (ISR) while it has caught up to the leader's LEO within the last `replica.lag.time.max.ms`.

The high watermark is the smallest LEO across the ISR, and the leader includes it in every fetch response so followers know it too. Consumers fetch only below it, and parked `acks=all` produce requests complete once it passes their last offset.

The leader never edits the ISR itself. It sends AlterPartition with the proposed ISR and its partition epoch to the controller, which writes it to PostgreSQL only if the epoch still matches and then sends the change out. A lagging follower is dropped, and once its LEO reaches the HW again the leader proposes adding it back.

If the ISR shrinks below `min.insync.replicas`, `acks=all` writes fail with `NOT_ENOUGH_REPLICAS` while reads keep working.

### Leader failover

When a broker's heartbeat key expires, the controller walks every partition that broker led or followed and drops it from each ISR. Where it was the leader, the controller picks the first live ISR replica as the new leader and bumps the leader epoch. Every change also bumps the partition epoch. It writes the result to PostgreSQL, then sends LeaderAndIsr to the replicas and UpdateMetadata to every broker.

Clients still talking to the old leader get `NOT_LEADER_OR_FOLLOWER` or `FENCED_LEADER_EPOCH`, refresh their metadata, and retry against the new leader.

Followers of the new leader must first drop any records the new leader never had. Phase 4 starts with the simple rule of truncating to their own HW, then upgrades to leader-epoch truncation: the follower asks OffsetsForLeaderEpoch where its last epoch ends on the new leader and truncates there. The upgrade closes a known double-failure case where HW truncation loses or diverges data, so write a chaos test that reproduces that case first.

If no ISR replica is alive, the partition goes offline rather than electing an out-of-date replica. Setting `unclean.leader.election.enable=true` on a topic trades that safety for availability, and it defaults to false.

A broker that comes back loads its logs, re-registers, and receives LeaderAndIsr as a follower. It truncates where needed, catches up, and rejoins the ISR through the leader's AlterPartition.

| Setting | Default | Meaning |
| --- | --- | --- |
| replica.lag.time.max.ms | 10000 | How long a follower may go without catching up before it leaves the ISR |
| replica.fetch.max.wait.ms | 500 | Long-poll wait for follower fetches |
| min.insync.replicas | 2 | ISR size needed to accept `acks=all` writes; capped at the replication factor (ADR 0004) |
| default.replication.factor | 3 | Replicas per partition when CreateTopics omits it |
| unclean.leader.election.enable | false | Let an out-of-sync replica become leader |

## Producer and consumer clients

The clients carry more logic than they look: the producer partitions, batches and retries, and the consumer works with its group to split partitions and track progress.

### Producer

`send(topic, key, value, headers)` picks a partition, appends the record to that partition's open batch, and returns a promise that resolves with the offset once the broker acknowledges it. Keyed records use a murmur2 hash of the key modulo the partition count. Keyless records stick to one partition until its batch is sent, which keeps batches full.

A batch is sent when it reaches `batch.size` or has waited `linger.ms`, whichever comes first. One Produce request carries every ready batch for partitions led by the same broker. When buffered data reaches `buffer.memory`, `send()` waits, so a fast producer cannot outrun the cluster.

On a retriable error the producer refreshes metadata and resends until `delivery.timeout.ms` runs out. Plain retries can duplicate records, and with several batches per partition in flight they could reorder them too. The producer therefore keeps one batch in flight per partition (ADR 0005), and the idempotent producer (Phase 6, on by default with `acks=all`) gets a producer id from InitProducerId and numbers each partition's batches.

The leader remembers the last five batch sequences per producer and partition: a duplicate gets its original offset back, and a gap gets `OUT_OF_ORDER_SEQUENCE`. That state is rebuilt from batch headers on startup and failover, because every batch carries its producer fields.

### Consumer

A consumer either takes partitions by hand with `assign()` or joins a group with `subscribe()`. Its poll loop fetches from each assigned partition's leader, starting at the committed offset, or at `auto.offset.reset` (earliest or latest) when there is none. Records reach the handler in order per partition, and offsets are committed afterwards, every `auto.commit.interval.ms` or by hand.

### Consumer groups

In the core plan the active controller is also the coordinator for every group, and FindCoordinator simply returns it. Clients still call FindCoordinator, so spreading groups across brokers later needs no client change.

A consumer sends JoinGroup, and the coordinator waits up to `rebalance.timeout.ms` for every known member to join. It then bumps the generation, computes the assignment itself with the range or round-robin assignor, and answers each waiting JoinGroup with the generation, member id and that member's partitions. Assigning on the server keeps joining to one round trip.

Members heartbeat every `heartbeat.interval.ms`, and a member silent for `session.timeout.ms` is evicted, which starts a rebalance. When anyone joins or leaves, heartbeat responses return `REBALANCE_IN_PROGRESS`, telling members to commit and rejoin.

This is an eager rebalance: every member gives up all its partitions until the group settles. Cooperative rebalancing, which moves only the partitions that must move, is a stretch goal.

OffsetCommit and Heartbeat carry the generation and member id, and the coordinator rejects stale ones with `ILLEGAL_GENERATION`. That stops a consumer that stalled through a rebalance from committing over its replacement. Commits are upserts into `consumer_offsets`, and lag is the partition's HW minus the committed offset.

| Setting | Default | Used by |
| --- | --- | --- |
| acks | all | Producer |
| batch.size | 16384 bytes | Producer |
| linger.ms | 5 | Producer |
| buffer.memory | 32 MiB | Producer |
| delivery.timeout.ms | 120000 | Producer |
| max.in.flight.requests.per.connection | 5 Produce requests per broker; each partition has at most one batch in flight, so order always holds (ADR 0005) | Producer |
| enable.idempotence | true with acks=all (ADR 0005) | Producer |
| fetch.min.bytes / fetch.max.wait.ms | 1 / 500 | Consumer |
| auto.offset.reset | latest | Consumer |
| auto.commit.interval.ms | 5000 | Consumer |
| heartbeat.interval.ms | 3000 | Consumer |
| session.timeout.ms | 10000 | Consumer and coordinator |
| rebalance.timeout.ms | 30000 | Coordinator |

## Operations: CLI, admin API, dashboard and metrics

You run and watch the cluster through a `trib` CLI, a Fastify admin API with a dashboard on top, and Prometheus with Grafana, all free and local.

### CLI

The CLI uses the client package directly, so it talks to brokers over TCP like any producer or consumer.

```bash
trib topics create orders --partitions 6 --replication-factor 3
trib topics describe orders
trib produce orders --key user-42 --value '{"total":1299}'
trib consume orders --group billing --from earliest
trib groups lag billing
trib bench produce --topic orders --records 1000000 --size 1024 --acks all
```

### Admin API

The admin API is its own small Fastify service. It sends topic changes to the controller through AdminClient, reads live metadata through Metadata, committed offsets through OffsetFetch and groups through DescribeGroups, and gets each partition's log start offset and HW with ListOffsets. From PostgreSQL it reads topic config and the registered brokers, so a broker that stopped shows as down rather than vanishing. It subscribes to `trib:events`, which the controller publishes after every metadata push, and sends each `/events` client a fresh snapshot on every event and every two seconds.

| Method | Path | Returns |
| --- | --- | --- |
| GET | /brokers | Registered brokers with whether each is live, the controller and its epoch |
| GET | /topics | Topics with partition count, replication factor and config |
| POST | /topics | Creates a topic from `{name, partitions, replicationFactor, config}` |
| DELETE | /topics/:name | Deletes a topic |
| GET | /topics/:name/partitions | Leader, replicas, ISR, log start offset and HW per partition |
| GET | /topics/:name/messages | Records from `?partition=&offset=&limit=`, decoded as JSON or UTF-8 when possible |
| GET | /groups | Groups with state, generation and members |
| GET | /groups/:id/lag | Committed offset, HW and lag per partition |
| GET | /events | Server-sent events stream of cluster changes |
| GET | /metrics | Prometheus text with `trib_consumer_group_lag` |

### Dashboard

The dashboard has four pages: cluster overview (brokers, controller, under-replicated and offline partitions), topic detail (partitions with leader, ISR, log start offset and HW, and records in per second from how fast each HW moves), consumer groups (members, assignment, lag over time) and a message browser. Bytes in and out per topic are graphed in Grafana, which already scrapes the brokers. It updates live from `/events`, and Playwright tests cover each page. It calls the admin API under `/api`, which the Vite dev server and the nginx image proxy with the prefix removed.

### Metrics

Each broker serves `/metrics` through prom-client, Prometheus scrapes them, and a Grafana dashboard committed under `docker/grafana/` graphs them. The admin API exports consumer lag the same way.

| Metric | Type | Why watch it |
| --- | --- | --- |
| trib_produce_requests_total{acks} | counter | Write rate by durability level |
| trib_fetch_requests_total{kind} | counter | Consumer reads and follower replication load |
| trib_bytes_in_total, trib_bytes_out_total | counter | Throughput |
| trib_request_duration_seconds{api} | histogram | p50 and p99 latency per API |
| trib_under_replicated_partitions | gauge | Partitions whose ISR is smaller than their replica list; should be 0 |
| trib_offline_partitions | gauge | Partitions with no leader |
| trib_isr_shrinks_total, trib_isr_expands_total | counter | Followers flapping in and out of the ISR |
| trib_purgatory_size{op} | gauge | Parked fetches and `acks=all` produces |
| trib_event_loop_lag_seconds | gauge | A blocked event loop shows up as latency on every connection |
| trib_consumer_group_lag{group,topic,partition} | gauge | Exported by the admin API |

## Testing and benchmarks

The test suite is the proof that the guarantees hold, so a phase is finished only when its tests pass in CI.

### Unit tests

Vitest covers every codec (frames, record batches, varints) with round-trip tests, plus fast-check property tests that feed in random and truncated bytes. Storage tests cover append, read, segment roll, index lookup, retention, and recovery from torn or corrupted tails. Pure logic such as the partitioner, the assignors, HW calculation and ISR rules gets table-driven tests.

### Integration tests

Integration tests start real brokers inside the test process, each on a random port with a temporary data directory, against PostgreSQL and Redis from Docker Compose. In CI, GitHub Actions service containers provide those two databases. Shared helpers keep tests short: `startCluster({ brokers: 3 })`, `killBroker(id)`, `restartBroker(id)` and `waitFor(condition, timeoutMs)`.

### Chaos tests

Chaos tests run brokers as separate processes in Docker containers (ADR 0003), so a script can kill them with `docker kill` (SIGKILL), freeze them with `docker pause` to mimic a long GC pause, restart the controller, or cut links between brokers through Toxiproxy. They run on Linux in GitHub Actions. Meanwhile a verifier produces numbered records per key with `acks=all`.

Afterwards the verifier consumes everything and asserts three things: every acknowledged record is present, per-key order holds, and no consumer saw a record that later vanished. Each chaos test takes a seed, so a failing run can be replayed exactly.

### Benchmarks

The `bench/` load generator measures produce throughput (records and MB per second) and latency percentiles across `acks` settings, batch sizes and record sizes, plus end-to-end latency from produce to consume. Results go into `bench/results.md` with the machine's specs, so every optimization is compared against a recorded baseline rather than a guess.

### CI

GitHub Actions runs lint, typecheck and unit tests on every push, and integration tests on every push to `main` and every pull request (ADR 0002). The slower chaos suite runs nightly and on demand through `workflow_dispatch`.

## Build roadmap

Nine phases take the platform from an empty repo to a fault-tolerant cluster, and each ends with something you can demo plus tests that pass in CI. Phases 0 to 3 run in order; after that, replication, consumer groups and operations are separate tracks that Phase 8 pulls together.

**Three tracks branch off the Phase 3 cluster and rejoin for hardening.** The second line in each box is the gate to pass before moving on.

```mermaid
flowchart TD
  P0["Phase 0 · Foundations<br/>CI green, DBs up"] --> P1["Phase 1 · Storage engine<br/>Recovers after crash"]
  P1 --> P2["Phase 2 · Single broker<br/>CLI produce/consume"]
  P2 --> P3["Phase 3 · Cluster<br/>Controller failover"]
  P3 --> P4["Phase 4 · Replication<br/>Zero acked loss"]
  P4 --> P6["Phase 6 · Producer upgrades<br/>No dupes on retry"]
  P3 --> P5["Phase 5 · Consumer groups<br/>Rebalance on crash"]
  P3 --> P7["Phase 7 · Operations<br/>Faults show live"]
  P6 --> P8["Phase 8 · Hardening and showcase<br/>Chaos suite passes repeatedly; one-command demo"]
  P5 --> P8
  P7 --> P8
```

If one track stalls, switch to another: Phases 4, 5 and 7 do not wait on each other.

### Phase 0: Foundations

**Build.** The npm-workspaces monorepo with the packages from the layout above, strict TypeScript, ESLint and Prettier, Vitest, the GitHub Actions workflow, and Docker Compose with PostgreSQL and Redis. Add the shared pino logger, the zod config loader, plain SQL migration files with a small runner script, `CLAUDE.md`, `docs/PLAN.md` and `docs/PROGRESS.md`.

**Done when.** `npm test` passes locally and in CI, `docker compose up` starts both databases, and the migration runner creates the schema from scratch.

### Phase 1: Storage engine

**Build.** The record batch codec with varints and CRC-32 (in `packages/protocol`, ADR 0001), then segment files, the sparse index, segment roll, reads by offset, retention, crash recovery and the flush policy in `packages/storage`, all with no networking.

**Done when.** A test appends 1,000,000 records across many segments, reopens the log, and reads back identical bytes. Chopping random bytes off the tail makes recovery truncate to the last valid batch, and retention deletes only closed segments.

### Phase 2: Single broker over TCP

**Build.** The frame codec, connection handling with backpressure, the fetch purgatory, and Produce, Fetch, ListOffsets, Metadata and CreateTopics on one broker with local metadata. Add a simple producer without batching, a consumer with manual assignment, and `trib` commands for topics, produce and consume.

**Done when.** A CLI round trip works, and a 3-partition topic keeps per-key order across 100,000 records. An idle fetch returns after `maxWaitMs`, while a waiting fetch returns as soon as data arrives.

### Phase 3: Cluster and controller

**Build.** Broker registration and Redis heartbeats, the controller lease and controller epoch, metadata in PostgreSQL, replica assignment, LeaderAndIsr, UpdateMetadata, a metadata cache on every broker, and clients that route to leaders and refresh on `NOT_LEADER_OR_FOLLOWER`. The replication factor is stored, but followers do not copy data yet.

**Done when.** Three brokers form a cluster and spread partitions evenly. Killing the controller elects a new one within the lease period, and a paused-then-resumed old controller has its requests rejected.

### Phase 4: Replication and failover

**Build.** Replica fetchers, LEO and HW tracking, `acks` 0, 1 and all with the produce purgatory, `min.insync.replicas`, ISR changes through AlterPartition, leader election from the ISR, and follower truncation (HW first, then leader-epoch based).

**Done when.** The chaos verifier kills the leader during an `acks=all` load in 20 seeded runs and finds no lost acknowledged record. The ISR shrinks while a follower is paused and grows when it resumes, and with two of three brokers down, `acks=all` writes fail with `NOT_ENOUGH_REPLICAS`.

### Phase 5: Consumer groups

**Build.** FindCoordinator, JoinGroup, Heartbeat and LeaveGroup with server-side range and round-robin assignors, generations and session timeouts, OffsetCommit and OffsetFetch in PostgreSQL, auto-commit and `auto.offset.reset`.

**Done when.** Three consumers split six partitions two each, and killing one hands its partitions to the others within one session timeout plus a rebalance. A stale-generation commit is rejected, and reported lag matches HW minus the committed offset.

### Phase 6: Producer upgrades (batching and idempotence)

**Build.** Batching with `linger.ms` and `batch.size`, one request per broker, `buffer.memory` backpressure, gzip compression, retries within `delivery.timeout.ms`, and the idempotent producer with InitProducerId and per-partition sequence checks.

**Done when.** The benchmark shows batching beating the unbatched Phase 2 producer, recorded in `bench/results.md`. A test that drops produce responses through Toxiproxy to force retries finds no duplicates with idempotence on.

### Phase 7: Operations

**Build.** prom-client metrics on every broker, the admin API with server-sent events, the dashboard, the Grafana dashboard, `trib groups lag` and the message browser.

**Done when.** Stopping a broker shows up on the dashboard and in Grafana within seconds and clears after a restart; the under-replicated panels light up too once Phase 4 exists. Playwright tests pass for every dashboard page.

### Phase 8: Hardening and showcase

**Build.** The full chaos suite with Toxiproxy, recorded benchmark baselines, a profiling pass on event-loop lag and allocation hot spots, a README with the architecture diagram and a one-command quick start, and a short demo recording that kills a broker during a live load.

**Done when.** CI is green, the chaos suite passes on repeated seeded runs, and someone new can start a 3-broker cluster from the README with one command.

### Phases 9 and 10: stretch goals

After Phase 8 the core plan is done. The next two phases take the first two stretch goals from the table under "Stretch goals and known pitfalls", in this order.

#### Phase 9: Raft controller quorum

**Build.** Replace the PostgreSQL/Redis controller lease and metadata coordination with an embedded Raft controller quorum. Replicate controller commands, metadata snapshots and group metadata through the Raft log, then fence stale controllers and brokers by Raft term and log epoch.

**Done when.** A three-node controller quorum elects a leader, replicates and commits controller commands, elects a replacement after leader loss, rejects writes from followers and stale terms, and retains the existing cluster, replication and consumer-group guarantees.

#### Phase 10: Log compaction

**Build.** Keep the latest value per keyed record in closed segments, remove older copies and tombstones after the delete-retention period, preserve offsets and null-key records, and turn it on per topic through the existing topic configuration (`cleanup.policy=compact`, `delete.retention.ms`).

**Done when.** Compaction tests prove that only the latest value per key survives, old tombstones expire, null-key records remain readable, and active segments are never rewritten.

## Developing it with Claude Code

Work one phase at a time in a few focused sessions, and let each phase's "Done when" checks decide when it is finished. Claude Code reads `CLAUDE.md` at the start of every session, so the file below keeps sessions consistent without re-explaining the project.

### Setup

Create the repository, export this doc as Markdown into `docs/PLAN.md`, and add the `CLAUDE.md` below at the root. Create `docs/PROGRESS.md` as a checklist with one line per phase, then commit all three before the first session.

### Session rhythm

Open each session by pointing Claude Code at the current phase in `docs/PLAN.md` and asking for a plan before any code. Review the plan, then have it write the tests first and implement until they pass. Close the session by running the full suite, ticking off `docs/PROGRESS.md`, and committing on the phase branch.

Keep each session to one component, such as "segment append and roll" rather than "the storage engine". When you change a design decision, ask Claude Code to record it as a short ADR in `docs/decisions/` and update `docs/PLAN.md`, so later sessions follow the new choice. Read every diff to the record batch format, frame layout and schema closely, because those are the hardest things to change later.

When a test fails only some of the time, ask for a reproduction with a fixed seed before any fix. Distributed bugs fixed without a reproduction usually come back.

### CLAUDE.md

```markdown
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

## Rules
- Work only on the current phase in docs/PROGRESS.md; do not start later phases.
- Every change comes with tests; a phase is done only when its "Done when" checks pass.
- Never change the record batch format, frame layout, error codes or schema without updating docs/PLAN.md and adding an ADR.
- Every fenced request carries its epoch (controller, leader, partition, generation); never skip an epoch check.
- Never block the event loop: no sync fs calls in request paths, and chunk long loops.
- Use the shared pino logger and zod config loader; no console.log in packages.
- Tests use random ports and temp directories, clean up after themselves, and never use fixed sleeps (use waitFor).
```

### Opening prompts per phase

| Phase | First prompt for the phase |
| --- | --- |
| 0 | Read docs/PLAN.md. Plan Phase 0: the npm-workspaces monorepo with the packages in the layout, strict TypeScript, ESLint, Prettier, Vitest, the CI workflow, Docker Compose with PostgreSQL and Redis, and the migration runner. Show me the plan before writing code. |
| 1 | Start Phase 1 with the record batch codec in packages/protocol, following the format table in docs/PLAN.md exactly. Write round-trip and fast-check tests first. |
| 2 | Build the frame codec in packages/protocol, then a single-broker TCP server for Produce, Fetch, ListOffsets, Metadata and CreateTopics, including the fetch purgatory and socket backpressure. |
| 3 | Add the controller: Redis lease with compare-and-set renewal, controller epoch in PostgreSQL, replica assignment, LeaderAndIsr and UpdateMetadata. Write the paused-controller fencing test first. |
| 4 | Build the chaos verifier first, then replication: replica fetchers, ISR and HW, the acks=all purgatory, AlterPartition, leader election and HW truncation. Leader-epoch truncation comes last. |
| 5 | Implement consumer groups with server-side range and round-robin assignors, generations, session timeouts and offsets in PostgreSQL, following the Consumer groups section. |
| 6 | Record a produce benchmark baseline, then add batching, gzip, retries and the idempotent producer, and compare against the baseline. |
| 7 | Add prom-client metrics to the brokers, then the Fastify admin API with SSE, the Vite dashboard and the Grafana dashboard. |
| 8 | Run the full chaos suite with Toxiproxy, profile the hot paths, record benchmark baselines and write the README quick start. |

## Stretch goals and known pitfalls

Once Phase 8 is done, pick stretch goals by what you want to learn next; the first three add the most depth.

| Stretch goal | What it adds |
| --- | --- |
| Raft controller quorum | Replaces the PostgreSQL and Redis coordination with a built-in consensus log, the way Kafka itself works today |
| Log compaction | Keeps the latest value per key, with tombstones for deletes, and lets offsets move into an internal compacted topic |
| Transactions and exactly-once | A transaction coordinator, control batches and read-committed consumers |
| Cooperative rebalancing | Only the partitions that must move stop during a rebalance |
| Distributed group coordination | Spreads groups across brokers instead of the controller |
| Time index | ListOffsets by timestamp, so consumers can rewind to a point in time |
| Tiered storage on MinIO | Moves old segments to free, local, S3-compatible object storage |
| Stream processing library | Map, filter and windowed counts, with state kept in compacted topics |
| Schema registry | JSON Schema per topic with compatibility checks on produce |
| TLS, authentication and ACLs | Encrypted connections and per-topic permissions |
| Smarter placement | Rack-aware replicas, preferred-leader rebalancing and controlled shutdown |

**Split brain from leases.** A controller that pauses past its lease (a GC pause, a sleeping laptop) can wake up still believing it leads. The monotonic-clock check stops most of that and the epochs reject what slips through, so prove it with a pause test (`docker pause`, ADR 0003) rather than trusting it.

**Torn and unsynced writes.** A crash can leave half a batch at the end of a segment, which is why recovery checks lengths and CRCs before trusting anything. Data written but not yet fsynced can vanish on power loss, and replication with `acks=all` is what covers that.

**Truncating to the high watermark.** It is simple, but it loses or diverges data in a rare double-failure case. That is why Phase 4 ends with leader-epoch truncation and a test that reproduces the bad case.

**A blocked event loop.** Large batches, CRCs over big buffers or slow JSON parsing stall every connection on that broker. Watch `trib_event_loop_lag_seconds`, and move CPU-heavy work to worker threads only when profiling shows the need.

**Unbounded buffers.** Ignoring a `false` from `socket.write()`, or growing one Buffer with `Buffer.concat` on every chunk, makes memory and CPU climb under load. Keep chunk lists and respect `drain`.

**Flaky distributed tests.** Fixed sleeps, shared ports and leftover data directories make tests pass and fail at random. Use `waitFor` with deadlines, random ports, temporary directories and seeded randomness from day one.
