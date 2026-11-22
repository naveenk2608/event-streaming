import { pino, type DestinationStream, type Logger as PinoLogger } from 'pino';

export type Logger = PinoLogger;

const LEVELS = new Set(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']);

export interface CreateLoggerOptions {
  /** Component name, such as `broker` or `storage`; appears on every line. */
  name: string;
  /** Overrides TRIB_LOG_LEVEL. */
  level?: string;
  /** Extra fields added to every line, such as `{ brokerId: 1 }`. */
  bindings?: Record<string, unknown>;
  /** Where lines go; defaults to stdout. Tests pass a stream to capture output. */
  destination?: DestinationStream;
}

/**
 * Picks the log level: an explicit level, then TRIB_LOG_LEVEL, then `silent` under Vitest so test output
 * stays readable, then `info`.
 */
export function resolveLogLevel(explicit: string | undefined, env: NodeJS.ProcessEnv = process.env): string {
  const level = explicit ?? env.TRIB_LOG_LEVEL ?? (env.VITEST ? 'silent' : 'info');
  if (!LEVELS.has(level)) {
    throw new Error(`Invalid log level "${level}" (TRIB_LOG_LEVEL); use one of ${[...LEVELS].join(', ')}`);
  }
  return level;
}

/** Creates the shared structured JSON logger. Packages never use console.log. */
export function createLogger(options: CreateLoggerOptions): Logger {
  const logger = pino(
    {
      name: options.name,
      level: resolveLogLevel(options.level),
      base: { pid: process.pid, ...options.bindings },
    },
    options.destination,
  );
  return logger;
}
