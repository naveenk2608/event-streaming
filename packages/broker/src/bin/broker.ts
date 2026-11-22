import { createLogger, loadConfig } from '@tributary/common';
import { Broker } from '../broker.js';
import { brokerConfigSchema } from '../config.js';

/** Starts a broker from TRIB_* environment variables and stops it cleanly on SIGINT or SIGTERM. */
async function main(): Promise<void> {
  const config = loadConfig(brokerConfigSchema);
  const logger = createLogger({ name: 'broker', bindings: { brokerId: config.brokerId } });
  const broker = await Broker.start(config, { logger });
  let stopping = false;
  const stop = (signal: string): void => {
    if (stopping) return;
    stopping = true;
    logger.info({ signal }, 'shutting down');
    broker
      .stop()
      .then(() => process.exit(0))
      .catch((err: unknown) => {
        logger.fatal({ err }, 'shutdown failed');
        process.exit(1);
      });
  };
  process.on('SIGINT', () => stop('SIGINT'));
  process.on('SIGTERM', () => stop('SIGTERM'));
}

main().catch((err: unknown) => {
  createLogger({ name: 'broker' }).fatal({ err }, 'broker failed to start');
  process.exitCode = 1;
});
