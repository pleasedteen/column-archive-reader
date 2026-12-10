/**
 * CRC-32 (ISO 3309 / ITU-T V.42, the same polynomial used by zlib/gzip/zip).
 *
 * Node 22 exposes `zlib.crc32(data, checksum?)`, which performs the checksum
 * work natively and supports incremental updates by feeding the previous
 * checksum back in. That lets the reader validate a 224 MiB page in 1 MiB
 * chunks without ever holding the whole page in memory.
 */
import { crc32 as zlibCrc32 } from 'node:zlib';
import type { FileHandle } from 'node:fs/promises';

export const CRC_INIT = 0;

export function crc32Update(crc: number, chunk: Buffer): number {
  return zlibCrc32(chunk, crc) >>> 0;
}

export function crc32Buffer(buf: Buffer): number {
  return zlibCrc32(buf, CRC_INIT) >>> 0;
}

/**
 * Checksum an arbitrary byte range of an open file in `chunk`-sized pieces.
 * Used by the generator to compute a page CRC after streaming writes (so the
 * CRC always covers the final on-disk bytes, including patched ZIP headers).
 */
export async function crc32FileRange(
  fh: FileHandle,
  offset: bigint,
  length: number,
  chunk: Buffer,
): Promise<number> {
  let remaining = length;
  let pos = offset;
  let crc = CRC_INIT;
  while (remaining > 0) {
    const want = Math.min(chunk.length, remaining);
    const res = await fh.read(chunk, 0, want, pos);
    if (res.bytesRead !== want) throw new Error('short read while checksuming file range');
    crc = crc32Update(crc, chunk.subarray(0, want));
    remaining -= want;
    pos += BigInt(want);
  }
  return crc >>> 0;
}
