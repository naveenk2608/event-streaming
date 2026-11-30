import { createServer, type AddressInfo, type Socket } from 'node:net';
import { describe, expect, it } from 'vitest';
import { createLogger } from '@tributary/common';
import { ClusterClient } from '@tributary/client';

describe('ClusterClient', () => {
  it('connects through mapAddress, so brokers can be reached by another address (a proxy)', async () => {
    const sockets: Socket[] = [];
    const server = createServer((s) => sockets.push(s));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as AddressInfo;
    const seen: string[] = [];
    const client = new ClusterClient({
      bootstrap: 'broker.invalid:9092',
      logger: createLogger({ name: 'test', level: 'silent' }),
      mapAddress: (host, p) => {
        seen.push(`${host}:${p}`);
        return { host: '127.0.0.1', port };
      },
    });
    try {
      await client.anyConnection();
      expect(seen).toEqual(['broker.invalid:9092']);
      expect(sockets).toHaveLength(1);
      // The connection is cached under the original address.
      await client.connectionToAddress('broker.invalid', 9092);
      expect(sockets).toHaveLength(1);
    } finally {
      await client.close();
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
