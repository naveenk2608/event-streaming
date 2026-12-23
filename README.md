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

The dashboard has four pages: the cluster overview, topic detail, consumer groups with lag, and a message browser. Stop a broker (`docker stop tributary-broker-2-1`) and it shows as down on the dashboard and in Grafana within seconds, with its partitions under-replicated; start it again and both clear.

Stop and remove the demo stack:

```bash
npm run demo:cluster:down
```

## Failover demo

`npm run demo:failover` kills a broker during a live `acks=all` load, restarts it, and has the chaos verifier check that nothing acknowledged was lost. It needs only PostgreSQL and Redis (`docker compose -f docker/docker-compose.yml up -d --wait postgres redis`). A recorded run is in [docs/demo/failover.md](./docs/demo/failover.md).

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
npm run bench:e2e
npm run demo:failover
```

Benchmark baselines are in [bench/results.md](./bench/results.md) and [bench/e2e-results.md](./bench/e2e-results.md), and the profiling pass is in [docs/profiling.md](./docs/profiling.md).

Create or inspect cluster state with the CLI:

```bash
npm run trib -- topics
npm run trib -- topics create orders --partitions 3 --replication-factor 3
npm run trib -- produce orders --partition 0 --value hello
npm run trib -- consume orders --partition 0 --from earliest --max-messages 10
```
