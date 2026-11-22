import type { Redis } from 'ioredis';
import type { Logger } from '@tributary/common';
import type { RedisKeys } from './redis-keys.js';

/** Refreshes `trib:broker:<id>` every intervalMs with a ttlMs TTL; a missing key means a dead broker. */
export class BrokerHeartbeat {
  private timer: NodeJS.Timeout | undefined;

  constructor(
    private readonly redis: Redis,
    private readonly keys: RedisKeys,
    readonly brokerId: number,
    private readonly intervalMs: number,
    private readonly ttlMs: number,
    private readonly logger?: Logger,
  ) {}

  async beat(): Promise<void> {
    await this.redis.set(this.keys.broker(this.brokerId), String(Date.now()), 'PX', this.ttlMs);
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

/** Which of `brokerIds` currently have a heartbeat key. */
export async function liveBrokers(
  redis: Redis,
  keys: RedisKeys,
  brokerIds: readonly number[],
): Promise<Set<number>> {
  if (brokerIds.length === 0) return new Set();
  const values = await redis.mget(...brokerIds.map((id) => keys.broker(id)));
  return new Set(brokerIds.filter((_, i) => values[i] !== null));
}
