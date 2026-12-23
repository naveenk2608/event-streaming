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
export { ApiKey, apiKeyName, isApiKey, isBinaryApi } from './api-keys.js';
export { ErrorCode, errorCodeName, isRetriable, ProtocolError } from './error-codes.js';
export {
  decodeRequestFrame,
  decodeResponseFrame,
  DEFAULT_MAX_FRAME_BYTES,
  encodeRequestFrame,
  encodeResponseFrame,
  FrameReader,
  FrameTooLargeError,
  MalformedFrameError,
  type DecodedRequest,
  type DecodedResponse,
  type FrameBody,
  type RequestHeader,
} from './frame.js';
export { PartsWriter } from './parts-writer.js';
export * from './messages/binary.js';
export * from './messages/json.js';
export {
  BATCH_HEADER_SIZE,
  BATCH_LOG_OVERHEAD,
  BatchField,
  batchSizeAt,
  Compression,
  CorruptRecordBatchError,
  COMPACTED_ATTRIBUTE,
  decodeRecordBatch,
  decodeRecordBatchSync,
  encodeCompactedBatch,
  encodeRecordBatch,
  encodeRecordBatchSync,
  isCompacted,
  nextOffsetAfter,
  readBatchHeader,
  scanBatches,
  stampBatch,
  validateBatch,
  type CompactedBatchSource,
  type DecodedBatch,
  type DecodeOptions,
  type EncodeBatchOptions,
  type ProducedRecord,
  type RecordBatchHeader,
  type RecordHeader,
  type ScannedBatch,
  type StoredRecord,
} from './record-batch.js';
