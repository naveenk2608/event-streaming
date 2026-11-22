import { Writable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { createLogger, resolveLogLevel } from '@tributary/common';

function capture(): { stream: Writable; lines: () => Record<string, unknown>[] } {
  const chunks: string[] = [];
  const stream = new Writable({
    write(chunk: Buffer, _enc, cb) {
      chunks.push(chunk.toString('utf8'));
      cb();
    },
  });
  return {
    stream,
    lines: () =>
      chunks
        .join('')
        .split('\n')
        .filter((l) => l.length > 0)
        .map((l) => JSON.parse(l) as Record<string, unknown>),
  };
}

describe('createLogger', () => {
  it('writes structured JSON lines with the component name', () => {
    const out = capture();
    const log = createLogger({ name: 'broker', level: 'info', destination: out.stream });
    log.info({ brokerId: 1 }, 'started');
    const [line] = out.lines();
    expect(line).toMatchObject({ name: 'broker', brokerId: 1, msg: 'started', level: 30 });
    expect(typeof line?.time).toBe('number');
  });

  it('respects the level and carries bindings into child loggers', () => {
    const out = capture();
    const log = createLogger({ name: 'storage', level: 'warn', destination: out.stream });
    log.info('hidden');
    log.child({ partition: 'orders-2' }).warn('torn tail');
    const lines = out.lines();
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({ name: 'storage', partition: 'orders-2', msg: 'torn tail' });
  });
});

describe('resolveLogLevel', () => {
  it('prefers an explicit level, then TRIB_LOG_LEVEL, then silent under Vitest, then info', () => {
    expect(resolveLogLevel('debug', { TRIB_LOG_LEVEL: 'warn' })).toBe('debug');
    expect(resolveLogLevel(undefined, { TRIB_LOG_LEVEL: 'warn', VITEST: 'true' })).toBe('warn');
    expect(resolveLogLevel(undefined, { VITEST: 'true' })).toBe('silent');
    expect(resolveLogLevel(undefined, {})).toBe('info');
  });

  it('rejects unknown levels', () => {
    expect(() => resolveLogLevel(undefined, { TRIB_LOG_LEVEL: 'loud' })).toThrow(/TRIB_LOG_LEVEL/);
  });
});
