import { z } from 'zod';

/** Thrown when configuration fails validation; the message lists every bad key. */
export class ConfigError extends Error {
  constructor(
    message: string,
    readonly issues: readonly z.core.$ZodIssue[],
  ) {
    super(message);
    this.name = 'ConfigError';
  }
}

/** An integer that may arrive as a string from an environment variable. */
export const envInt = z.coerce.number().int();

/** A boolean parsed strictly: true/false/1/0. `z.coerce.boolean()` would treat "false" as true. */
export const envBoolean = z.union([
  z.boolean(),
  z.enum(['true', 'false', '1', '0']).transform((v) => v === 'true' || v === '1'),
]);

type Tree = { [key: string]: string | Tree };

const camel = (part: string): string =>
  part.toLowerCase().replace(/_([a-z0-9])/g, (_m, c: string) => c.toUpperCase());

/**
 * Turns `PREFIX_SOME_KEY=v` into `{ someKey: 'v' }`; a double underscore nests:
 * `PREFIX_STORAGE__SEGMENT_BYTES` becomes `{ storage: { segmentBytes } }`.
 */
export function envToObject(env: NodeJS.ProcessEnv, prefix: string): Tree {
  const out: Tree = {};
  for (const [name, value] of Object.entries(env)) {
    if (value === undefined || !name.startsWith(prefix) || name.length === prefix.length) continue;
    const path = name.slice(prefix.length).split('__').map(camel);
    let node = out;
    for (const key of path.slice(0, -1)) {
      const next = node[key];
      if (typeof next === 'object') {
        node = next;
      } else {
        const created: Tree = {};
        node[key] = created;
        node = created;
      }
    }
    node[path[path.length - 1] as string] = value;
  }
  return out;
}

const isPlainObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v) && !(v instanceof Date);

function deepMerge(base: Record<string, unknown>, top: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = { ...base };
  for (const [key, value] of Object.entries(top)) {
    if (value === undefined) continue;
    const current = out[key];
    out[key] = isPlainObject(current) && isPlainObject(value) ? deepMerge(current, value) : value;
  }
  return out;
}

export interface LoadConfigOptions {
  /** Defaults to process.env. */
  env?: NodeJS.ProcessEnv;
  /** Defaults to `TRIB_`. */
  prefix?: string;
  /** Highest precedence; used by tests and by code that starts brokers in-process. */
  overrides?: Record<string, unknown>;
}

/**
 * Loads configuration with precedence schema defaults < environment < overrides, validated by zod.
 * Throws ConfigError listing every invalid or missing key.
 */
export function loadConfig<S extends z.ZodType>(schema: S, options: LoadConfigOptions = {}): z.output<S> {
  const fromEnv = envToObject(options.env ?? process.env, options.prefix ?? 'TRIB_');
  const input = deepMerge(fromEnv, options.overrides ?? {});
  const result = schema.safeParse(input);
  if (!result.success) {
    const lines = result.error.issues.map((i) => `  ${i.path.join('.') || '(root)'}: ${i.message}`);
    throw new ConfigError(`Invalid configuration:\n${lines.join('\n')}`, result.error.issues);
  }
  return result.data;
}
