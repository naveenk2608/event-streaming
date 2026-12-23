import { z } from 'zod';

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
    'cleanup.policy': z.enum(['delete', 'compact', 'compact,delete']),
    'delete.retention.ms': num.pipe(z.number().nonnegative()),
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
