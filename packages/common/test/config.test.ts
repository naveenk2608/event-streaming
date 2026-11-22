import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import { ConfigError, envBoolean, envInt, envToObject, loadConfig } from '@tributary/common';

const schema = z.object({
  brokerId: envInt,
  host: z.string().default('127.0.0.1'),
  port: envInt.default(9091),
  cleanShutdown: envBoolean.default(true),
  storage: z
    .object({
      segmentBytes: envInt.default(16 * 1024 * 1024),
      flushMs: envInt.default(1000),
    })
    .default({ segmentBytes: 16 * 1024 * 1024, flushMs: 1000 }),
});

describe('envToObject', () => {
  it('maps prefixed variables to camelCase keys, with __ for nesting', () => {
    expect(
      envToObject(
        { TRIB_BROKER_ID: '2', TRIB_STORAGE__SEGMENT_BYTES: '1024', PATH: '/bin', TRIBX: 'no' },
        'TRIB_',
      ),
    ).toEqual({ brokerId: '2', storage: { segmentBytes: '1024' } });
  });
});

describe('loadConfig', () => {
  it('applies defaults, then environment variables, then overrides', () => {
    const cfg = loadConfig(schema, {
      env: { TRIB_BROKER_ID: '3', TRIB_PORT: '9093', TRIB_STORAGE__FLUSH_MS: '0' },
      overrides: { host: '0.0.0.0' },
    });
    expect(cfg).toEqual({
      brokerId: 3,
      host: '0.0.0.0',
      port: 9093,
      cleanShutdown: true,
      storage: { segmentBytes: 16 * 1024 * 1024, flushMs: 0 },
    });
  });

  it('lets overrides win over the environment, including nested keys', () => {
    const cfg = loadConfig(schema, {
      env: { TRIB_BROKER_ID: '3', TRIB_STORAGE__FLUSH_MS: '0' },
      overrides: { brokerId: 7, storage: { flushMs: 50 } },
    });
    expect(cfg.brokerId).toBe(7);
    expect(cfg.storage).toEqual({ segmentBytes: 16 * 1024 * 1024, flushMs: 50 });
  });

  it('parses booleans strictly instead of treating "false" as truthy', () => {
    expect(
      loadConfig(schema, { env: { TRIB_BROKER_ID: '1', TRIB_CLEAN_SHUTDOWN: 'false' } }).cleanShutdown,
    ).toBe(false);
    expect(loadConfig(schema, { env: { TRIB_BROKER_ID: '1', TRIB_CLEAN_SHUTDOWN: '1' } }).cleanShutdown).toBe(
      true,
    );
    expect(() => loadConfig(schema, { env: { TRIB_BROKER_ID: '1', TRIB_CLEAN_SHUTDOWN: 'yes' } })).toThrow(
      ConfigError,
    );
  });

  it('reports every invalid or missing key in one error', () => {
    try {
      loadConfig(schema, { env: { TRIB_PORT: 'abc' } });
      expect.unreachable();
    } catch (err) {
      expect(err).toBeInstanceOf(ConfigError);
      const message = (err as Error).message;
      expect(message).toMatch(/brokerId/);
      expect(message).toMatch(/port/);
    }
  });
});
