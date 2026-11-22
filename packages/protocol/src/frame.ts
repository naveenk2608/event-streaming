/**
 * Length-prefixed frames (docs/PLAN.md, "Wire protocol"):
 *
 *   Request:  int32 size | int16 apiKey | int16 apiVersion | int32 correlationId | int16 clientIdLength | clientId | body
 *   Response: int32 size | int32 correlationId | body
 *
 * `size` counts the bytes after itself.
 */

/** socket.request.max.bytes default: 100 MiB. */
export const DEFAULT_MAX_FRAME_BYTES = 100 * 1024 * 1024;

export interface RequestHeader {
  apiKey: number;
  apiVersion: number;
  correlationId: number;
  clientId: string;
}

export interface DecodedRequest extends RequestHeader {
  body: Buffer;
}

export interface DecodedResponse {
  correlationId: number;
  body: Buffer;
}

/** A body that may arrive in several buffers, so large record data is never copied. */
export type FrameBody = Buffer | readonly Buffer[];

const bodyLength = (body: FrameBody): number =>
  Buffer.isBuffer(body) ? body.length : body.reduce((n, b) => n + b.length, 0);

/** The request frame as a list of buffers (prefix + header, then the body parts). */
export function encodeRequestFrame(header: RequestHeader, body: FrameBody): Buffer[] {
  const clientId = Buffer.from(header.clientId, 'utf8');
  if (clientId.length > 0x7fff) throw new RangeError('clientId is too long');
  const head = Buffer.allocUnsafe(4 + 2 + 2 + 4 + 2 + clientId.length);
  const size = head.length - 4 + bodyLength(body);
  head.writeInt32BE(size, 0);
  head.writeInt16BE(header.apiKey, 4);
  head.writeInt16BE(header.apiVersion, 6);
  head.writeInt32BE(header.correlationId, 8);
  head.writeInt16BE(clientId.length, 12);
  clientId.copy(head, 14);
  return Buffer.isBuffer(body) ? [head, body] : [head, ...body];
}

/** The response frame as a list of buffers. */
export function encodeResponseFrame(correlationId: number, body: FrameBody): Buffer[] {
  const head = Buffer.allocUnsafe(8);
  head.writeInt32BE(4 + bodyLength(body), 0);
  head.writeInt32BE(correlationId, 4);
  return Buffer.isBuffer(body) ? [head, body] : [head, ...body];
}

export class MalformedFrameError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'MalformedFrameError';
  }
}

/** Parses a request frame without its size prefix (as FrameReader yields it). */
export function decodeRequestFrame(frame: Buffer): DecodedRequest {
  if (frame.length < 10) throw new MalformedFrameError(`Request frame of ${frame.length} bytes is too short`);
  const clientIdLength = frame.readInt16BE(8);
  if (clientIdLength < 0 || 10 + clientIdLength > frame.length) {
    throw new MalformedFrameError(`Bad clientId length ${clientIdLength}`);
  }
  return {
    apiKey: frame.readInt16BE(0),
    apiVersion: frame.readInt16BE(2),
    correlationId: frame.readInt32BE(4),
    clientId: frame.toString('utf8', 10, 10 + clientIdLength),
    body: frame.subarray(10 + clientIdLength),
  };
}

/** Parses a response frame without its size prefix. */
export function decodeResponseFrame(frame: Buffer): DecodedResponse {
  if (frame.length < 4) throw new MalformedFrameError(`Response frame of ${frame.length} bytes is too short`);
  return { correlationId: frame.readInt32BE(0), body: frame.subarray(4) };
}

export class FrameTooLargeError extends Error {
  constructor(
    readonly size: number,
    readonly max: number,
  ) {
    super(`Frame of ${size} bytes exceeds the ${max}-byte limit`);
    this.name = 'FrameTooLargeError';
  }
}

/**
 * Cuts complete frames off a byte stream. Incoming chunks go into a list and are joined only when a
 * frame is complete, so a large frame arriving in many chunks costs one copy, not one per chunk.
 */
export class FrameReader {
  private chunks: Buffer[] = [];
  private buffered = 0;
  private pendingSize = -1;

  constructor(private readonly maxFrameBytes = DEFAULT_MAX_FRAME_BYTES) {}

  /** Bytes received but not yet returned as part of a frame. */
  get bufferedBytes(): number {
    return this.buffered;
  }

  /** Adds a chunk and returns every frame (without its size prefix) now complete. */
  push(chunk: Buffer): Buffer[] {
    if (chunk.length > 0) {
      this.chunks.push(chunk);
      this.buffered += chunk.length;
    }
    const frames: Buffer[] = [];
    for (;;) {
      if (this.pendingSize < 0) {
        if (this.buffered < 4) break;
        const size = this.peekInt32();
        if (size < 0 || size > this.maxFrameBytes) throw new FrameTooLargeError(size, this.maxFrameBytes);
        this.consume(4);
        this.pendingSize = size;
      }
      if (this.buffered < this.pendingSize) break;
      frames.push(this.consume(this.pendingSize));
      this.pendingSize = -1;
    }
    return frames;
  }

  private peekInt32(): number {
    const first = this.chunks[0] as Buffer;
    if (first.length >= 4) return first.readInt32BE(0);
    const head = Buffer.alloc(4);
    let filled = 0;
    for (const c of this.chunks) {
      const n = Math.min(4 - filled, c.length);
      c.copy(head, filled, 0, n);
      filled += n;
      if (filled === 4) break;
    }
    return head.readInt32BE(0);
  }

  /** Removes `n` bytes from the front: a view when they sit in one chunk, else one copy. */
  private consume(n: number): Buffer {
    this.buffered -= n;
    const first = this.chunks[0];
    if (first && first.length >= n) {
      const out = first.subarray(0, n);
      if (first.length === n) this.chunks.shift();
      else this.chunks[0] = first.subarray(n);
      return out;
    }
    const out = Buffer.allocUnsafe(n);
    let filled = 0;
    while (filled < n) {
      const c = this.chunks[0] as Buffer;
      const take = Math.min(n - filled, c.length);
      c.copy(out, filled, 0, take);
      filled += take;
      if (take === c.length) this.chunks.shift();
      else this.chunks[0] = c.subarray(take);
    }
    return out;
  }
}
