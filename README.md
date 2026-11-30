# Tributary

Tributary is a Kafka-style distributed event streaming platform written in TypeScript. It provides partitioned logs, a broker controller, leader/follower replication, consumer groups, batching and idempotent producers, and local operations tooling.

## Quick start

Prerequisites: Docker Desktop or Docker Engine, Node.js 22, and npm.

```bash
npm ci
npm run demo:cluster
```

That command starts the three-broker cluster, PostgreSQL, Redis, Prometheus and Grafana, waits for services, and applies database migrations.

Open:

- Dashboard: http://127.0.0.1:5173
- Grafana: http://127.0.0.1:3000
- Prometheus: http://127.0.0.1:9090
- Admin API: http://127.0.0.1:8080/health
- Broker metrics: http://127.0.0.1:9401/metrics, http://127.0.0.1:9402/metrics, http://127.0.0.1:9403/metrics

Stop and remove the demo stack:

```bash
npm run demo:cluster:down
```

## Architecture

```mermaid
flowchart LR
  Producers --> Brokers
  Consumers --> Brokers
  Brokers --> PostgreSQL
  Brokers --> Redis
  Prometheus --> Brokers
  Grafana --> Prometheus
  AdminAPI --> Brokers
  Dashboard --> AdminAPI
```

The brokers hold partition logs and perform replication. PostgreSQL stores durable cluster metadata and committed consumer offsets. Redis provides controller leases and broker heartbeats. Prometheus scrapes broker metrics; Grafana renders availability and replication health. The dashboard reads cluster/topic state from the Fastify admin API.

## Common commands

```bash
npm run build
npm run typecheck
npm run lint
npm test
npm run test:integration
npm run test:chaos
npm run test:dashboard
npm run bench
```

Create or inspect cluster state with the CLI:

```bash
npm run trib -- topics
npm run trib -- topics create orders --partitions 3 --replication-factor 3
npm run trib -- produce orders --partition 0 --value hello
npm run trib -- consume orders --partition 0 --from earliest --max-messages 10
```
