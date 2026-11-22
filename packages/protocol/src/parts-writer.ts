import { BufferWriter } from './buffer-io.js';

/**
 * Builds a message as a list of buffers. Small fields go into a scratch buffer; large byte strings (record
 * batches read from disk) are appended by reference, so a Fetch response never copies record data.
 */
export class PartsWriter {
  private readonly parts: Buffer[] = [];
  private current = new BufferWriter(512);
  private total = 0;

  get length(): number {
    return this.total + this.current.length;
  }

  private flushCurrent(): void {
    if (this.current.length === 0) return;
    const bytes = Buffer.from(this.current.toBuffer());
    this.parts.push(bytes);
    this.total += bytes.length;
    this.current = new BufferWriter(512);
  }

  writeInt16(n: number): this {
    this.current.writeInt16(n);
    return this;
  }

  writeInt32(n: number): this {
    this.current.writeInt32(n);
    return this;
  }

  writeInt64(n: number): this {
    this.current.writeInt64(n);
    return this;
  }

  writeString(s: string): this {
    this.current.writeString(s);
    return this;
  }

  writeNullableString(s: string | null): this {
    this.current.writeNullableString(s);
    return this;
  }

  /** int32 length, then the bytes by reference (−1 for null). */
  writeBytesRef(bytes: Buffer | null): this {
    if (bytes === null) return this.writeInt32(-1);
    this.current.writeInt32(bytes.length);
    if (bytes.length < 256) {
      this.current.writeRaw(bytes);
    } else {
      this.flushCurrent();
      this.parts.push(bytes);
      this.total += bytes.length;
    }
    return this;
  }

  toParts(): Buffer[] {
    this.flushCurrent();
    return [...this.parts];
  }
}
