import { startAdminApi } from '../index.js';

const bootstrap = process.env.TRIB_BOOTSTRAP ?? '127.0.0.1:9091';
const port = Number.parseInt(process.env.TRIB_ADMIN_PORT ?? '8080', 10);
const api = await startAdminApi({ bootstrap, port });

const shutdown = async () => {
  await api.close();
  process.exit(0);
};
process.once('SIGINT', () => void shutdown());
process.once('SIGTERM', () => void shutdown());
