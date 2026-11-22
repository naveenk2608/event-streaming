import { randomBytes } from 'node:crypto';
import type { Redis } from 'ioredis';
import type { Logger } from '@tributary/common';
import type { RedisKeys } from './redis-keys.js';

/**
 * Refreshes `trib:broker:<id>` every intervalMs with a ttlMs TTL; a missing key means a dead broker. The
 * value is this process's incarnation, new on every start, so the controller can tell a broker that
 * restarted within one TTL (its state is gone) from one that kept running.
 */
export class BrokerHeartbeat {
  private timer: NodeJS.Timeout | undefined;
  readonly incarnation = `${Date.now().toString(36)}-${randomBytes(4).toString('hex')}`;

  constructor(
    private readonly redis: Redis,
    private readonly keys: RedisKeys,
    readonly brokerId: number,
    private readonly intervalMs: number,
    private readonly ttlMs: number,
    private readonly logger?: Logger,
  ) {}

  async beat(): Promise<void> {
    await this.redis.set(this.keys.broker(this.brokerId), this.incarnation, 'PX', this.ttlMs);
  }

  async start(): Promise<void> {
    await this.beat();
    this.timer = setInterval(() => {
      this.beat().catch((err: unknown) => this.logger?.warn({ err }, 'heartbeat failed'));
    }, this.intervalMs);
    this.timer.unref();
  }

  /** Stops beating. With `remove`, deletes the key so the controller sees the broker leave at once. */
  async stop(remove: boolean): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
    if (remove) await this.redis.del(this.keys.broker(this.brokerId));
  }
}

/** The incarnation of each of `brokerIds` that currently has a heartbeat key. */
export async function liveBrokers(
  redis: Redis,
  keys: RedisKeys,
  brokerIds: readonly number[],
): Promise<Map<number, string>> {
  if (brokerIds.length === 0) return new Map();
  const values = await redis.mget(...brokerIds.map((id) => keys.broker(id)));
  const live = new Map<number, string>();
  brokerIds.forEach((id, i) => {
    const v = values[i];
    if (v !== null && v !== undefined) live.set(id, v);
  });
  return live;
}
