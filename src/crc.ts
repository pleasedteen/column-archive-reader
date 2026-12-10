/**
 * CRC-32 (ISO 3309 / ITU-T V.42, the same polynomial used by zlib/gzip/zip).
 *
 * Node 22 exposes `zlib.crc32(data, checksum?)`, which performs the checksum
 * work natively and supports incremental updates by feeding the previous
 * checksum back in. That lets the reader validate a 224 MiB page in 1 MiB
 * chunks without ever holding the whole page in memory.
 */
import { crc32 as zlibCrc32 } from 'node:zlib';

export const CRC_INIT = 0;

export function crc32Update(crc: number, chunk: Buffer): number {
  return zlibCrc32(chunk, crc) >>> 0;
}

export function crc32Buffer(buf: Buffer): number {
  return zlibCrc32(buf, CRC_INIT) >>> 0;
}
