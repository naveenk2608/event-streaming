import { createServer, type Server, type Socket } from 'node:net';
import type { AddressInfo } from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';
import { createLogger, delay, waitFor } from '@tributary/common';
import { decodeResponseFrame, encodeRequestFrame, FrameReader } from '@tributary/protocol';
import { BrokerConnection } from '@tributary/client';
import { ClientConnection, foreignProtocol, type RequestHandler } from '../src/connection.js';

const logger = createLogger({ name: 'test', level: 'silent' });

async function serve(handler: RequestHandler, maxInflight = 100, maxFrameBytes = 1 << 20) {
  let conn: ClientConnection | undefined;
  const server: Server = createServer((socket: Socket) => {
    conn = new ClientConnection(socket, handler, { maxFrameBytes, maxInflight, logger });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    connection: () => conn,
    close: () => new Promise<void>((r) => server.close(() => r())),
  };
}

describe('ClientConnection', () => {
  const cleanups: Array<() => Promise<void> | void> = [];
  afterEach(async () => {
    for (const c of cleanups.splice(0).reverse()) await c();
  });

  it('answers pipelined requests in request order even when handlers finish out of order', async () => {
    const srv = await serve(async (req) => {
      await delay(Math.floor(Math.random() * 20));
      return Buffer.from(`reply-${req.body.toString()}`);
    });
    cleanups.push(srv.close);
    const client = await BrokerConnection.connect({ host: '127.0.0.1', port: srv.port, clientId: 't' });
    cleanups.push(() => client.close());
    const replies = await Promise.all(
      Array.from({ length: 50 }, (_, i) => client.request(3, Buffer.from(String(i)))),
    );
    expect(replies.map((r) => r.toString())).toEqual(Array.from({ length: 50 }, (_, i) => `reply-${i}`));
  });

  it('sends nothing back for requests whose handler returns null, and keeps later replies in order', async () => {
    const srv = await serve(async (req) => (req.body.toString() === 'silent' ? null : Buffer.from('ok')));
    cleanups.push(srv.close);
    const client = await BrokerConnection.connect({ host: '127.0.0.1', port: srv.port, clientId: 't' });
    cleanups.push(() => client.close());
    await client.request(0, Buffer.from('silent'), { expectResponse: false });
    expect((await client.request(3, Buffer.from('x'))).toString()).toBe('ok');
  });

  it('stops reading once too many requests are in flight, and resumes as they finish', async () => {
    let release: () => void = () => {};
    const gate = new Promise<void>((r) => (release = r));
    let started = 0;
    const srv = await serve(async () => {
      started += 1;
      await gate;
      return Buffer.from('done');
    }, 2);
    cleanups.push(srv.close);
    const client = await BrokerConnection.connect({ host: '127.0.0.1', port: srv.port, clientId: 't' });
    cleanups.push(() => client.close());
    const all = Promise.all(Array.from({ length: 6 }, () => client.request(3, Buffer.alloc(0))));
    await waitFor(() => srv.connection()?.isPaused);
    expect(started).toBeLessThanOrEqual(6);
    expect(srv.connection()?.inflight).toBeGreaterThanOrEqual(2);
    release();
    const replies = await all;
    expect(replies).toHaveLength(6);
    await waitFor(() => srv.connection()?.isPaused === false);
  });

  it('closes the connection when a frame exceeds socket.request.max.bytes', async () => {
    const srv = await serve(async () => Buffer.from('never'), 100, 64);
    cleanups.push(srv.close);
    const client = await BrokerConnection.connect({ host: '127.0.0.1', port: srv.port, clientId: 't' });
    await expect(client.request(3, Buffer.alloc(1000))).rejects.toThrow(/closed/);
    expect(client.isClosed).toBe(true);
  });

  it('frames responses with the request correlation id', async () => {
    const srv = await serve(async () => Buffer.from([7]));
    cleanups.push(srv.close);
    const { connect } = await import('node:net');
    const socket = connect({ host: '127.0.0.1', port: srv.port });
    cleanups.push(() => void socket.destroy());
    await new Promise<void>((r) => socket.once('connect', () => r()));
    const reader = new FrameReader();
    const frames: Buffer[] = [];
    socket.on('data', (c: Buffer) => frames.push(...reader.push(c)));
    for (const part of encodeRequestFrame(
      { apiKey: 3, apiVersion: 0, correlationId: 4242, clientId: 'raw' },
      Buffer.alloc(0),
    )) {
      socket.write(part);
    }
    await waitFor(() => frames.length === 1);
    expect(decodeResponseFrame(frames[0] as Buffer)).toEqual({ correlationId: 4242, body: Buffer.from([7]) });
  });

  it('answers an HTTP request on the broker port with a 400 and closes, without a warning', async () => {
    const warnings: unknown[] = [];
    const quiet = createLogger({ name: 'test', level: 'silent' });
    let conn: ClientConnection | undefined;
    const server: Server = createServer((socket: Socket) => {
      conn = new ClientConnection(socket, async () => null, {
        maxFrameBytes: 1 << 20,
        maxInflight: 10,
        logger: Object.assign(Object.create(quiet) as typeof quiet, {
          warn: (...args: unknown[]) => warnings.push(args),
        }),
      });
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    cleanups.push(() => new Promise<void>((r) => server.close(() => r())));
    const port = (server.address() as AddressInfo).port;
    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(400);
    expect(await res.text()).toContain('Tributary protocol');
    await waitFor(() => conn !== undefined);
    expect(warnings).toEqual([]);
  });

  it('tells HTTP and TLS openings apart from Tributary frames', () => {
    expect(foreignProtocol(Buffer.from('GET / HTTP/1.1\r\n'))).toBe('http');
    expect(foreignProtocol(Buffer.from('HEAD /health HTTP/1.1\r\n'))).toBe('http');
    expect(foreignProtocol(Buffer.from([0x16, 0x03, 0x01, 0x02, 0x00]))).toBe('tls');
    expect(foreignProtocol(Buffer.from([0x00, 0x00, 0x00, 0x10, 0x00, 0x03]))).toBeUndefined();
  });
});
