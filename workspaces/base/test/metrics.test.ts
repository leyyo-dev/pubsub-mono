import { afterEach, describe, expect, it } from 'vitest';
import { config } from '@leyyo/core';
import { MetricsService } from '@leyyo/app-infra';
import { pubsubMetrics, pubsubs } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(() => {
  pubsubMetrics.$testReset();
  pubsubs.$testReset();
  config.$testReset();
});

describe('[9.1] metrics', () => {
  it('[9.1.1] published and received messages are counted by how their handling ended', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const service = new MetricsService();
    pubsubMetrics.attach(service);
    pubsubMetrics.attach(service);
    const pubsub = PubsubMemory.create('main').configure({}).attach();
    await pubsub.connect();
    let calls = 0;
    await pubsub.subscribe({
      channels: 'orders.*',
      handler: () => {
        calls++;
        return calls === 1 ? Promise.reject(new Error('once')) : Promise.resolve();
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    await pubsub.drain();
    const text = await service.render();
    expect(text).toContain(
      'pubsub_messages_published_total{connection="main",channel="orders.order-created"} 2',
    );
    expect(text).toContain(
      'pubsub_messages_received_total{connection="main",channel="orders.order-created",result="failed"} 1',
    );
    expect(text).toContain(
      'pubsub_messages_received_total{connection="main",channel="orders.order-created",result="ok"} 1',
    );
    expect(text).toContain(
      'pubsub_message_duration_seconds_count{connection="main",channel="orders.order-created"} 2',
    );
    await pubsub.close();
  });
});
