import { connect, type Socket } from 'node:net';
import {
  decodeResponseFrame,
  DEFAULT_MAX_FRAME_BYTES,
  encodeRequestFrame,
  ErrorCode,
  FrameReader,
  ProtocolError,
  type FrameBody,
} from '@tributary/protocol';

export interface BrokerConnectionOptions {
  host: string;
  port: number;
  clientId: string;
  /** Default 30 000 ms. */
  requestTimeoutMs?: number;
  /** Default 10 000 ms. */
  connectTimeoutMs?: number;
  maxFrameBytes?: number;
}

export interface RequestOptions {
  timeoutMs?: number;
  /** False for acks=0 produces: the broker sends nothing back. */
  expectResponse?: boolean;
}

interface Pending {
  resolve: (body: Buffer) => void;
  reject: (err: Error) => void;
  timer: NodeJS.Timeout;
}

export class ConnectionClosedError extends Error {
  constructor(where: string, cause?: unknown) {
    super(`Connection to ${where} closed`, { cause });
    this.name = 'ConnectionClosedError';
  }
}

/**
 * One TCP connection to a broker. Requests are pipelined; a correlation id matches each response to its
 * request, and the broker answers in request order.
 */
export class BrokerConnection {
  private readonly pending = new Map<number, Pending>();
  private readonly reader: FrameReader;
  private nextCorrelationId = 1;
  private closedFlag = false;
  private readonly closeListeners: Array<() => void> = [];

  private constructor(
    private readonly socket: Socket,
    readonly options: BrokerConnectionOptions,
  ) {
    this.reader = new FrameReader(options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES);
    socket.setNoDelay(true);
    socket.on('data', (chunk: Buffer) => this.onData(chunk));
    socket.on('error', (err) => this.shutdown(err));
    socket.on('close', () => this.shutdown());
  }

  get address(): string {
    return `${this.options.host}:${this.options.port}`;
  }

  static connect(options: BrokerConnectionOptions): Promise<BrokerConnection> {
    return new Promise((resolve, reject) => {
      const socket = connect({ host: options.host, port: options.port });
      const timer = setTimeout(() => {
        socket.destroy();
        reject(new ConnectionClosedError(`${options.host}:${options.port} (connect timed out)`));
      }, options.connectTimeoutMs ?? 10_000);
      socket.once('connect', () => {
        clearTimeout(timer);
        socket.removeAllListeners('error');
        resolve(new BrokerConnection(socket, options));
      });
      socket.once('error', (err) => {
        clearTimeout(timer);
        reject(new ConnectionClosedError(`${options.host}:${options.port}`, err));
      });
    });
  }

  get isClosed(): boolean {
    return this.closedFlag;
  }

  /** True while the socket's write buffer is full; callers that send in bulk should wait for drain. */
  get needsDrain(): boolean {
    return this.socket.writableNeedDrain;
  }

  waitForDrain(): Promise<void> {
    if (!this.socket.writableNeedDrain || this.closedFlag) return Promise.resolve();
    return new Promise((resolve) => {
      const done = (): void => {
        this.socket.off('drain', done);
        this.socket.off('close', done);
        resolve();
      };
      this.socket.on('drain', done);
      this.socket.on('close', done);
    });
  }

  onClose(listener: () => void): void {
    this.closeListeners.push(listener);
  }

  /** Sends a request and resolves with the response body (or an empty buffer when none is expected). */
  request(apiKey: number, body: FrameBody, options: RequestOptions = {}): Promise<Buffer> {
    if (this.closedFlag) return Promise.reject(new ConnectionClosedError(this.address));
    const correlationId = this.nextCorrelationId;
    this.nextCorrelationId = this.nextCorrelationId >= 0x7fffffff ? 1 : this.nextCorrelationId + 1;
    const parts = encodeRequestFrame(
      { apiKey, apiVersion: 0, correlationId, clientId: this.options.clientId },
      body,
    );
    const expectResponse = options.expectResponse ?? true;
    const result = expectResponse
      ? new Promise<Buffer>((resolve, reject) => {
          const timeoutMs = options.timeoutMs ?? this.options.requestTimeoutMs ?? 30_000;
          const timer = setTimeout(() => {
            this.pending.delete(correlationId);
            reject(
              new ProtocolError(
                ErrorCode.REQUEST_TIMED_OUT,
                `no response from ${this.address} in ${timeoutMs} ms`,
              ),
            );
          }, timeoutMs);
          this.pending.set(correlationId, { resolve, reject, timer });
        })
      : Promise.resolve(Buffer.alloc(0));
    this.socket.cork();
    for (const part of parts) this.socket.write(part);
    this.socket.uncork();
    return result;
  }

  private onData(chunk: Buffer): void {
    let frames: Buffer[];
    try {
      frames = this.reader.push(chunk);
    } catch (err) {
      this.shutdown(err as Error);
      return;
    }
    for (const frame of frames) {
      const { correlationId, body } = decodeResponseFrame(frame);
      const p = this.pending.get(correlationId);
      if (!p) continue; // timed out already
      this.pending.delete(correlationId);
      clearTimeout(p.timer);
      p.resolve(body);
    }
  }

  private shutdown(err?: Error): void {
    if (this.closedFlag) return;
    this.closedFlag = true;
    const error = new ConnectionClosedError(this.address, err);
    for (const p of this.pending.values()) {
      clearTimeout(p.timer);
      p.reject(error);
    }
    this.pending.clear();
    this.socket.destroy();
    for (const l of this.closeListeners) l();
  }

  close(): void {
    this.shutdown();
  }
}
