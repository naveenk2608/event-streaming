# 0007: Start log compaction with latest-key selection

- Date: 2026-11-30
- Status: Accepted

## Context

The stretch roadmap adds log compaction after the Raft controller quorum. Compaction must preserve record offsets and never rewrite active segments.

## Decision

- Add a storage-level record selector that keeps the latest record for each keyed record.
- Null-key records remain unchanged because compaction only removes duplicate keyed values.
- Tombstones remain until the delete-retention period expires.
- Segment rewriting and topic configuration will be added in later slices.

## Consequences

- The first slice is independently testable and does not change the record batch format or wire protocol.
