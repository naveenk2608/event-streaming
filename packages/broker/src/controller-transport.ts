import { BrokerConnection } from '@tributary/client';
import type { BrokerTransport } from '@tributary/controller';
import type { BrokerInfo } from '@tributary/protocol';

/** Controller-to-broker requests over the brokers' own client port, one connection per broker. */
export class ConnectionPoolTransport implements BrokerTransport {
  private readonly conns = new Map<number, { address: string; conn: Promise<BrokerConnection> }>();
  private closed = false;

  constructor(private readonly clientId: string) {}

  private connection(broker: BrokerInfo): Promise<BrokerConnection> {
    const address = `${broker.host}:${broker.port}`;
    const existing = this.conns.get(broker.brokerId);
    if (existing && existing.address === address) return existing.conn;
    const conn = BrokerConnection.connect({
      host: broker.host,
      port: broker.port,
      clientId: this.clientId,
      connectTimeoutMs: 3_000,
    });
    const entry = { address, conn };
    this.conns.set(broker.brokerId, entry);
    conn.then(
      (c) =>
        c.onClose(() => {
          if (this.conns.get(broker.brokerId) === entry) this.conns.delete(broker.brokerId);
        }),
      () => {
        if (this.conns.get(broker.brokerId) === entry) this.conns.delete(broker.brokerId);
      },
    );
    return conn;
  }

  async send(broker: BrokerInfo, apiKey: number, body: Buffer, timeoutMs: number): Promise<Buffer> {
    if (this.closed) throw new Error('transport closed');
    const conn = await this.connection(broker);
    return conn.request(apiKey, body, { timeoutMs });
  }

  async close(): Promise<void> {
    this.closed = true;
    const all = [...this.conns.values()];
    this.conns.clear();
    for (const e of all) {
      try {
        (await e.conn).close();
      } catch {
        // never connected
      }
    }
  }
}
