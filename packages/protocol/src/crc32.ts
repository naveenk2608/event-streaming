import { crc32 as zlibCrc32 } from 'node:zlib';

/** CRC-32 (IEEE, as in gzip and zip) from node:zlib; no native add-ons. */
export function crc32(data: Uint8Array, initial = 0): number {
  return zlibCrc32(data, initial) >>> 0;
}
