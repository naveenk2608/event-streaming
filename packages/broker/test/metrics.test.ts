import { afterEach, describe, expect, it } from 'vitest';
import { ApiKey } from '@tributary/protocol';
import { BrokerMetrics } from '../src/metrics.js';

describe('BrokerMetrics', () => {
  let metrics: BrokerMetrics | undefined;

  afterEach(async () => {
    await metrics?.close();
    metrics = undefined;
  });

  it('serves request counters, byte totals, live gauges and durations as Prometheus text', async () => {
    metrics = new BrokerMetrics(() => ({
      underReplicatedPartitions: 2,
      offlinePartitions: 1,
      fetchPurgatorySize: 3,
      producePurgatorySize: 4,
    }));
    await metrics.listen('127.0.0.1', 0);

    metrics.recordProduceRequest(-1);
    metrics.recordFetchRequest('consumer');
    metrics.recordIsrChange([1, 2, 3], [1, 2]);
    metrics.recordIsrChange([1, 2], [1, 2, 3]);
    metrics.recordBytesIn(128);
    metrics.recordBytesOut(256);
    metrics.recordTopicBytesIn('orders', 100);
    metrics.recordTopicBytesOut('orders', 'replica', 60);
    metrics.startRequest(ApiKey.Produce)();

    const response = await fetch(`http://127.0.0.1:${metrics.port}/metrics`);
    const body = await response.text();

    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toContain('text/plain');
    expect(body).toContain('trib_produce_requests_total{acks="all"} 1');
    expect(body).toContain('trib_fetch_requests_total{kind="consumer"} 1');
    expect(body).toContain('trib_bytes_in_total 128');
    expect(body).toContain('trib_bytes_out_total 256');
    expect(body).toContain('trib_topic_bytes_in_total{topic="orders"} 100');
    expect(body).toContain('trib_topic_bytes_out_total{topic="orders",kind="replica"} 60');
    expect(body).toContain('trib_under_replicated_partitions 2');
    expect(body).toContain('trib_offline_partitions 1');
    expect(body).toContain('trib_purgatory_size{op="fetch"} 3');
    expect(body).toContain('trib_purgatory_size{op="produce"} 4');
    expect(body).toContain('trib_isr_shrinks_total 1');
    expect(body).toContain('trib_isr_expands_total 1');
    expect(body).toMatch(/trib_request_duration_seconds_count\{api="Produce"\} 1/);
    expect(body).toMatch(/trib_event_loop_lag_seconds [\d.e+-]+/);

    const missing = await fetch(`http://127.0.0.1:${metrics.port}/unknown`);
    expect(missing.status).toBe(404);
  });
});
