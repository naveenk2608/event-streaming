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
  /** retention.check.interval.ms: how often the retention task runs. */
  retentionCheckIntervalMs: 5 * 60 * 1000,
} as const;

export const logConfigSchema = z.object({
  segmentBytes: envInt.positive().default(DEFAULT_LOG_CONFIG.segmentBytes),
  segmentMs: envInt.positive().default(DEFAULT_LOG_CONFIG.segmentMs),
  indexIntervalBytes: envInt.nonnegative().default(DEFAULT_LOG_CONFIG.indexIntervalBytes),
  flushMs: envInt.nonnegative().default(DEFAULT_LOG_CONFIG.flushMs),
  retentionMs: envInt.min(-1).default(DEFAULT_LOG_CONFIG.retentionMs),
  retentionBytes: envInt.min(-1).default(DEFAULT_LOG_CONFIG.retentionBytes),
  retentionCheckIntervalMs: envInt.positive().default(DEFAULT_LOG_CONFIG.retentionCheckIntervalMs),
});

export type LogConfig = z.output<typeof logConfigSchema>;

/** Fills in defaults for any setting not given. */
export function resolveLogConfig(partial: Partial<LogConfig> = {}): LogConfig {
  return logConfigSchema.parse(partial);
}
