import type { LogConfig } from '@tributary/storage';
import type { TopicConfig } from '@tributary/controller';

/** The storage settings a topic overrides. */
export function toLogConfig(config: TopicConfig): Partial<LogConfig> {
  const out: Partial<LogConfig> = {};
  if (config['segment.bytes'] !== undefined) out.segmentBytes = config['segment.bytes'];
  if (config['segment.ms'] !== undefined) out.segmentMs = config['segment.ms'];
  if (config['index.interval.bytes'] !== undefined) out.indexIntervalBytes = config['index.interval.bytes'];
  if (config['flush.ms'] !== undefined) out.flushMs = config['flush.ms'];
  if (config['retention.ms'] !== undefined) out.retentionMs = config['retention.ms'];
  if (config['retention.bytes'] !== undefined) out.retentionBytes = config['retention.bytes'];
  if (config['cleanup.policy'] !== undefined) out.cleanupPolicy = config['cleanup.policy'];
  if (config['delete.retention.ms'] !== undefined) out.deleteRetentionMs = config['delete.retention.ms'];
  return out;
}
