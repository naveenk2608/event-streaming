# 0005: The producer keeps one batch in flight per partition, and is idempotent by default with `acks=all`

- Date: 2026-11-23
- Status: Accepted

## Context

PLAN.md gives `max.in.flight.requests.per.connection` a default of 5 and says to "use 1 to keep order without idempotence". That follows Kafka, where several batches for one partition can be in flight at once. If an earlier batch fails and is retried after a later one has landed, records are reordered. Kafka's idempotent producer avoids that with broker-side sequence checks plus client logic that rewinds and resends the in-flight batches in order. That client logic is intricate, and reordering is exactly the kind of bug the chaos verifier catches late.

PLAN.md also does not say whether idempotence is on by default.

## Decision

- The producer sends at most one batch per partition at a time. Batches for other partitions on the same broker still share requests, and `max.in.flight.requests.per.connection` (default 5) caps the Produce requests outstanding per broker. A retried batch is always the oldest one for its partition, so retries never reorder records, with or without idempotence.
- Idempotence is on by default when `acks=all` (the default), as in current Kafka. It needs `acks=all`: asking for it with `acks` 0 or 1 is a configuration error, and leaving it unset with `acks` 0 or 1 turns it off.
- When the idempotent producer cannot know whether a batch landed (the batch failed for good after it was sent), or the leader answers `OUT_OF_ORDER_SEQUENCE`, it takes a new producer id from InitProducerId, and every partition's sequence restarts at 0.

## Consequences

- Per-partition order holds through retries, failovers and connection loss, for every producer setting.
- Latency-bound producers sending to one partition get at most one request round trip of pipelining per partition. Batching makes up for it: records that arrive while a batch is in flight collect into the next, larger batch.
- PLAN.md's settings table describes `max.in.flight.requests.per.connection` as a per-broker cap and points here.
