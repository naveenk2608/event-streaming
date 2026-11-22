/** Frame codec, API keys, error codes and record batch encoding. */
export {
  MAX_VARINT_BYTES,
  MAX_VARINT_MAGNITUDE,
  readVarint,
  varintSize,
  writeVarint,
  zigZagDecode,
  zigZagEncode,
  type VarintRead,
} from './varint.js';
export { BufferReader, BufferWriter, readInt64, writeInt64 } from './buffer-io.js';
export { crc32 } from './crc32.js';
