import { z } from 'zod';
import type { LogConfig } from '@tributary/storage';

/**
 * Per-topic settings, stored with dotted names as in docs/PLAN.md (for example `retention.ms`). Values
 * arrive as strings from the CLI or as numbers and booleans from JSON.
 */
const num = z
  .union([
    z.number(),
    z
      .string()
      .regex(/^-?\d+$/)
      .transform(Number),
  ])
  .pipe(z.number().int());
const bool = z.union([z.boolean(), z.enum(['true', 'false']).transform((v) => v === 'true')]);

export const topicConfigSchema = z
  .object({
    'segment.bytes': num.pipe(z.number().positive()),
    'segment.ms': num.pipe(z.number().positive()),
    'index.interval.bytes': num.pipe(z.number().nonnegative()),
    'flush.ms': num.pipe(z.number().nonnegative()),
    'retention.ms': num.pipe(z.number().min(-1)),
    'retention.bytes': num.pipe(z.number().min(-1)),
    'min.insync.replicas': num.pipe(z.number().min(1)),
    'unclean.leader.election.enable': bool,
  })
  .partial()
  .strict();

export type TopicConfig = z.output<typeof topicConfigSchema>;

/** Validates topic config; throws with a readable message for unknown keys or bad values. */
export function parseTopicConfig(raw: Record<string, unknown>): TopicConfig {
  const result = topicConfigSchema.safeParse(raw);
  if (!result.success) {
    throw new Error(
      result.error.issues.map((i) => `${i.path.join('.') || 'config'}: ${i.message}`).join('; '),
    );
  }
  return result.data;
}

/** The storage settings a topic overrides. */
export function toLogConfig(config: TopicConfig): Partial<LogConfig> {
  const out: Partial<LogConfig> = {};
  if (config['segment.bytes'] !== undefined) out.segmentBytes = config['segment.bytes'];
  if (config['segment.ms'] !== undefined) out.segmentMs = config['segment.ms'];
  if (config['index.interval.bytes'] !== undefined) out.indexIntervalBytes = config['index.interval.bytes'];
  if (config['flush.ms'] !== undefined) out.flushMs = config['flush.ms'];
  if (config['retention.ms'] !== undefined) out.retentionMs = config['retention.ms'];
  if (config['retention.bytes'] !== undefined) out.retentionBytes = config['retention.bytes'];
  return out;
}
