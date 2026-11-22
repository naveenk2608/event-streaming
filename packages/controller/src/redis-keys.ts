/**
 * Redis key names from docs/PLAN.md ("Redis keys"). The prefix defaults to `trib`, giving exactly the
 * plan's names; tests use their own prefix so parallel clusters never share keys.
 */
export interface RedisKeys {
  /** Controller lease; the value is the holder's broker id. */
  controller: string;
  /** Liveness heartbeat of one broker. */
  broker(brokerId: number): string;
  /** Pub/sub channel telling the admin API to push a dashboard refresh. */
  events: string;
}

export function redisKeys(prefix = 'trib'): RedisKeys {
  return {
    controller: `${prefix}:controller`,
    broker: (brokerId: number) => `${prefix}:broker:${brokerId}`,
    events: `${prefix}:events`,
  };
}
