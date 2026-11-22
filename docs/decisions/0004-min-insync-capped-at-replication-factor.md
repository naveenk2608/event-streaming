# 0004: `min.insync.replicas` is capped at the replication factor

- Date: 2026-11-23
- Status: Accepted

## Context

PLAN.md sets `min.insync.replicas` to 2 by default, and the producer defaults to `acks=all`. Topics with replication factor 1 (single-broker development, many tests) would then refuse every default write with `NOT_ENOUGH_REPLICAS`, because their ISR can never hold two replicas. Kafka has the same trap and ships with `min.insync.replicas=1` to avoid it.

## Decision

The effective minimum is `min(min.insync.replicas, replication factor)`, and never less than 1. With replication factor 3 and the default of 2, behaviour is exactly as in the plan: an `acks=all` write fails fast with `NOT_ENOUGH_REPLICAS` once the ISR drops below two. A topic can still set its own `min.insync.replicas`.

## Consequences

- Replication-factor-1 and -2 topics accept `acks=all` writes while every replica is in sync.
- `Partition.effectiveMinInsyncReplicas` applies the cap; the plan's settings table notes it.
