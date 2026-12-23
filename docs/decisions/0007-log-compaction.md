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

## Update (2026-12-23): compaction in the log

The selector is now used by `PartitionLog.compact`, which the retention task runs on topics with `cleanup.policy=compact` (or `compact,delete`).

- **Record batch format.** A rewritten batch keeps its baseOffset, lastOffsetDelta, leaderEpoch, producer fields and timestamps, and sets attribute bit 3. Only such a batch may have fewer records than lastOffsetDelta + 1 (down to 0), with record offsetDeltas that rise but skip removed records. Producers may not send it. Producer sequences are derived from lastOffsetDelta instead of recordCount, which gives the same answer for every ordinary batch.
- **Contiguous offsets.** A run of batches that lose every record becomes one empty batch covering their range (split where the leader epoch changes). Batch ranges therefore stay back to back, so followers copying a compacted leader, and crash recovery, keep their strict continuity checks. The cost is about 60 bytes per emptied run.
- **What is cleanable.** Only closed segments that end at or below the partition's high watermark, so a value that a later truncation removes can never cause an older one to be dropped. Each replica compacts its own log.
- **Tombstones** go once `delete.retention.ms` has passed since the tombstone's record timestamp. Kafka measures from when the tombstone's segment was first cleaned; using the record's own timestamp is simpler and needs no extra state.
- **Producer state.** A producer's newest batch in the log is kept as its own batch, empty if need be, so a resend of it is still a duplicate after compaction and a restart.
- **Swapping files.** The new segment is written to `<base>.log.tmp` and fsynced. Under the partition's append queue the old segment is closed once in-flight reads finish, its index removed, the temporary file renamed over it, and the segment reopened with a rebuilt index. Reads wait for the swap. A crash leaves either file plus a `.tmp`, which opening the log already deletes.
- **Limits.** One pass holds the closed segments' records in memory to find each key's newest offset, which is fine at the default 16 MiB segment size but would need an offset map for very large logs.
