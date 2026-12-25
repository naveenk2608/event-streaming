import type { Socket } from 'node:net';
import type { Logger } from '@tributary/common';
import {
  decodeRequestFrame,
  encodeResponseFrame,
  FrameReader,
  type DecodedRequest,
  type FrameBody,
} from '@tributary/protocol';

const HTTP_BODY = 'This port speaks the Tributary protocol, not HTTP\n';
const HTTP_REPLY =
  'HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain\r\n' +
  `Content-Length: ${Buffer.byteLength(HTTP_BODY)}\r\nConnection: close\r\n\r\n${HTTP_BODY}`;

/** Recognises the first bytes of an HTTP request or a TLS handshake sent to the broker port. */
export function foreignProtocol(chunk: Buffer): 'http' | 'tls' | undefined {
  if (chunk.length >= 3 && chunk[0] === 0x16 && chunk[1] === 0x03) return 'tls';
  const start = chunk.subarray(0, 8).toString('latin1');
  return /^(GET|HEAD|POST|PUT|DELETE|OPTIONS|PATCH|CONNECT) /.test(start) ? 'http' : undefined;
}

/** Handles one request; resolves to the response body, or null when no response is sent (acks=0). */
export type RequestHandler = (
  request: DecodedRequest,
  connection: ClientConnection,
) => Promise<FrameBody | null>;

interface Slot {
  correlationId: number;
  done: boolean;
  body: FrameBody | null;
}

export interface ConnectionOptions {
  maxFrameBytes: number;
  maxInflight: number;
  logger: Logger;
  onRequestBytes?: (bytes: number) => void;
  onResponseBytes?: (bytes: number) => void;
}

/**
 * One client connection. Requests are pipelined: each is dispatched as soon as its frame is complete, and
 * responses go back strictly in request order. Reading pauses while too many requests are in flight or
 * while `socket.write()` reports a full buffer, so a slow client cannot exhaust broker memory.
 */
export class ClientConnection {
  private readonly reader: FrameReader;
  private readonly slots: Slot[] = [];
  private writeBlocked = false;
  private paused = false;
  private closed = false;
  private sawData = false;
  readonly remote: string;

  constructor(
    readonly socket: Socket,
    private readonly handler: RequestHandler,
    private readonly options: ConnectionOptions,
  ) {
    this.reader = new FrameReader(options.maxFrameBytes);
    this.remote = `${socket.remoteAddress}:${socket.remotePort}`;
    socket.setNoDelay(true);
    socket.on('data', (chunk: Buffer) => this.onData(chunk));
    socket.on('drain', () => {
      this.writeBlocked = false;
      this.updateFlow();
    });
    socket.on('error', (err) => {
      options.logger.debug({ err, remote: this.remote }, 'connection error');
    });
    socket.on('close', () => {
      this.closed = true;
    });
  }

  get inflight(): number {
    return this.slots.length;
  }

  private onData(chunk: Buffer): void {
    const first = !this.sawData;
    this.sawData = true;
    let frames: Buffer[];
    try {
      frames = this.reader.push(chunk);
    } catch (err) {
      const foreign = first ? foreignProtocol(chunk) : undefined;
      if (foreign) {
        // Health checks and port scanners speak HTTP or TLS to every open port. They are not clients, so
        // they get a short answer (an HTTP one where possible) and no warning.
        this.options.logger.debug(
          { remote: this.remote, protocol: foreign },
          'closing a non-Tributary connection',
        );
        if (foreign === 'http' && !this.socket.destroyed) {
          this.socket.end(HTTP_REPLY);
          this.closed = true;
          return;
        }
      } else {
        this.options.logger.warn({ err, remote: this.remote }, 'closing connection after a bad frame');
      }
      this.close();
      return;
    }
    for (const frame of frames) this.dispatch(frame);
    this.updateFlow();
  }

  private dispatch(frame: Buffer): void {
    this.options.onRequestBytes?.(frame.length);
    let request: DecodedRequest;
    try {
      request = decodeRequestFrame(frame);
    } catch (err) {
      this.options.logger.warn({ err, remote: this.remote }, 'closing connection after a malformed request');
      this.close();
      return;
    }
    const slot: Slot = { correlationId: request.correlationId, done: false, body: null };
    this.slots.push(slot);
    let pending: Promise<FrameBody | null>;
    try {
      pending = this.handler(request, this);
    } catch (err) {
      pending = Promise.reject(err);
    }
    pending.then(
      (body) => {
        slot.body = body;
        slot.done = true;
        this.flush();
      },
      (err: unknown) => {
        this.options.logger.error(
          { err, remote: this.remote, apiKey: request.apiKey, correlationId: request.correlationId },
          'request failed; closing connection',
        );
        this.close();
      },
    );
  }

  private flush(): void {
    while (this.slots.length > 0 && (this.slots[0] as Slot).done) {
      const slot = this.slots.shift() as Slot;
      if (slot.body === null || this.closed) continue;
      const parts = encodeResponseFrame(slot.correlationId, slot.body);
      this.options.onResponseBytes?.(parts.reduce((bytes, part) => bytes + part.length, 0));
      this.socket.cork();
      let ok = true;
      for (const part of parts) ok = this.socket.write(part);
      this.socket.uncork();
      if (!ok) this.writeBlocked = true;
    }
    this.updateFlow();
  }

  private updateFlow(): void {
    if (this.closed) return;
    const shouldPause = this.writeBlocked || this.slots.length >= this.options.maxInflight;
    if (shouldPause && !this.paused) {
      this.paused = true;
      this.socket.pause();
    } else if (!shouldPause && this.paused) {
      this.paused = false;
      this.socket.resume();
    }
  }

  get isPaused(): boolean {
    return this.paused;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.socket.destroy();
  }
}
