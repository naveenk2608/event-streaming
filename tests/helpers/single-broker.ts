import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Broker, type BrokerConfigInput } from '@tributary/broker';

export interface RunningBroker {
  broker: Broker;
  bootstrap: string;
  dataDir: string;
  stop: () => Promise<void>;
}

/** Starts one broker in-process on a random port with a temporary data directory. */
export async function startSingleBroker(config: BrokerConfigInput = {}): Promise<RunningBroker> {
  const dataDir = await mkdtemp(join(tmpdir(), 'trib-broker-'));
  const broker = await Broker.start({ brokerId: 1, port: 0, dataDir, ...config });
  return {
    broker,
    bootstrap: `127.0.0.1:${broker.port}`,
    dataDir,
    stop: async () => {
      await broker.stop();
      await rm(dataDir, { recursive: true, force: true });
    },
  };
}
