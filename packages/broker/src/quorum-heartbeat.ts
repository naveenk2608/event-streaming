import { randomBytes } from 'node:crypto';
import type { Logger } from '@tributary/common';
import type { BrokerTransport, RaftCoordination } from '@tributary/controller';
import { ApiKey, encodeJson, type BrokerHeartbeatRequest, type BrokerInfo } from '@tributary/protocol';

/**
 * In Raft mode a broker proves it is alive by sending BrokerHeartbeat to every controller voter (itself
 * included, without the network) instead of refreshing a Redis key. Every voter records it, so the voter
 * that wins the next election already knows which brokers are up.
 */
export class QuorumHeartbeat {
  private timer: NodeJS.Timeout | undefined;
  readonly incarnation = `${Date.now().toString(36)}-${randomBytes(4).toString('hex')}`;

  constructor(
    private readonly options: {
      brokerId: number;
      address: () => { host: string; port: number };
      voters: readonly BrokerInfo[];
      coordination: RaftCoordination;
      transport: BrokerTransport;
      intervalMs: number;
      requestTimeoutMs: number;
      logger: Logger;
    },
  ) {}

  private request(leaving: boolean): BrokerHeartbeatRequest {
    const { host, port } = this.options.address();
    return { brokerId: this.options.brokerId, host, port, incarnation: this.incarnation, leaving };
  }

  /** Sends one round; unreachable voters are skipped and tried again next round. */
  async beat(leaving = false): Promise<void> {
    const req = this.request(leaving);
    const body = encodeJson(req);
    await Promise.all(
      this.options.voters.map(async (voter) => {
        if (voter.brokerId === this.options.brokerId) {
          this.options.coordination.recordHeartbeat({ ...req, leaving });
          return;
        }
        try {
          await this.options.transport.send(
            voter,
            ApiKey.BrokerHeartbeat,
            body,
            this.options.requestTimeoutMs,
          );
        } catch (err) {
          this.options.logger.debug({ err, voter: voter.brokerId }, 'heartbeat to a controller voter failed');
        }
      }),
    );
  }

  async start(): Promise<void> {
    await this.beat();
    this.timer = setInterval(() => void this.beat(), this.options.intervalMs);
    this.timer.unref();
  }

  /** Stops beating. With `remove`, tells the voters this broker is leaving so it is seen gone at once. */
  async stop(remove: boolean): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
    if (remove) await this.beat(true);
  }
}
