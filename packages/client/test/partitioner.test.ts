import { describe, expect, it } from 'vitest';
import { murmur2, partitionForKey } from '@tributary/client';

describe('murmur2', () => {
  it("matches Kafka's reference values", () => {
    const cases: Array<[string, number]> = [
      ['21', -973932308],
      ['foobar', -790332482],
      ['a-little-bit-long-string', -985981536],
      ['a-little-bit-longer-string', -1486304829],
      ['lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8', -58897971],
      ['abc', 479470107],
    ];
    for (const [input, expected] of cases) expect(murmur2(Buffer.from(input))).toBe(expected);
  });

  it('maps keys to a stable partition in range', () => {
    for (let i = 0; i < 1000; i++) {
      const key = Buffer.from(`user-${i}`);
      const p = partitionForKey(key, 6);
      expect(p).toBeGreaterThanOrEqual(0);
      expect(p).toBeLessThan(6);
      expect(partitionForKey(key, 6)).toBe(p);
    }
  });
});
