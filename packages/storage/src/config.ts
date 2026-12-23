import { z } from 'zod';
import { envInt } from '@tributary/common';

const MiB = 1024 * 1024;
const HOUR = 60 * 60 * 1000;

/** Defaults from the storage settings table in docs/PLAN.md. */
export const DEFAULT_LOG_CONFIG = {
  /** segment.bytes: roll the active segment at this size. */
  segmentBytes: 16 * MiB,
  /** segment.ms: roll the active segment at this age. */
  segmentMs: 24 * HOUR,
  /** index.interval.bytes: log bytes between index entries. */
  indexIntervalBytes: 4096,
  /** flush.ms: fsync interval for the active segment; 0 means every append. */
  flushMs: 1000,
  /** retention.ms: delete closed segments older than this. */
  retentionMs: 7 * 24 * HOUR,
  /** retention.bytes: size cap per partition; -1 is off. */
  retentionBytes: -1,
  /** retention.check.interval.ms: how often the retention and compaction task runs. */
  retentionCheckIntervalMs: 5 * 60 * 1000,
  /** cleanup.policy: delete old segments, compact them to the latest value per key, or both. */
  cleanupPolicy: 'delete',
  /** delete.retention.ms: how long compaction keeps a tombstone (a null value) after it was written. */
  deleteRetentionMs: 24 * HOUR,
} as const;

export const cleanupPolicySchema = z.enum(['delete', 'compact', 'compact,delete']);
export type CleanupPolicy = z.output<typeof cleanupPolicySchema>;

export const logConfigSchema = z.object({
  segmentBytes: envInt.positive().default(DEFAULT_LOG_CONFIG.segmentBytes),
  segmentMs: envInt.positive().default(DEFAULT_LOG_CONFIG.segmentMs),
  indexIntervalBytes: envInt.nonnegative().default(DEFAULT_LOG_CONFIG.indexIntervalBytes),
  flushMs: envInt.nonnegative().default(DEFAULT_LOG_CONFIG.flushMs),
  retentionMs: envInt.min(-1).default(DEFAULT_LOG_CONFIG.retentionMs),
  retentionBytes: envInt.min(-1).default(DEFAULT_LOG_CONFIG.retentionBytes),
  retentionCheckIntervalMs: envInt.positive().default(DEFAULT_LOG_CONFIG.retentionCheckIntervalMs),
  cleanupPolicy: cleanupPolicySchema.default(DEFAULT_LOG_CONFIG.cleanupPolicy),
  deleteRetentionMs: envInt.min(0).default(DEFAULT_LOG_CONFIG.deleteRetentionMs),
});

export type LogConfig = z.output<typeof logConfigSchema>;

/** Fills in defaults for any setting not given. */
export function resolveLogConfig(partial: Partial<LogConfig> = {}): LogConfig {
  return logConfigSchema.parse(partial);
}
