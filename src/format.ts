/**
 * LCAR v2 — Local ColumnAR binary archive.
 *
 * On-disk layout (all multi-byte integers are little-endian):
 *
 *   +----------------------------+ offset 0
 *   | File header (64 bytes)     |
 *   +----------------------------+ HEADER_SIZE
 *   | Data page #0 (any order)   |
 *   | Data page #1 ...           |
 *   +----------------------------+
 *   | Catalog page (last)        |
 *   +----------------------------+ EOF
 *
 * Data page frame (28 byte frame header + payload):
 *   u32  frameMagic      = 'L','C','A','P'
 *   u32  columnId        0=service, 1=durationMs, 2=diag
 *   u32  codec           1=BLOB_TABLE, 2=INT64_TABLE
 *   u32  firstRow / u32 rowCount
 *   u32  payloadLen      bytes following this frame header
 *   u32  frameCrc32      CRC-32 of the payload only
 *
 * BLOB_TABLE payload (service, diag):
 *   u32[n+1] offsets   offsets[i] = start offset of row i inside `values`,
 *                      offsets[n] = total values length. A row's bytes are
 *                      values[offsets[i] .. offsets[i+1]); zero-length rows
 *                      are legal and distinct from "unreadable".
 *   bytes[]  values    arbitrary bytes, any length, including NUL/binary.
 *
 * INT64_TABLE payload (durationMs):
 *   s64[n]  durations
 *
 * Catalog page (trusted metadata; frame codec = 3 CATALOG):
 *   u32 entryCount, then entryCount * 72-byte entries:
 *     u64 pageOffset, u64 pageLength, u32 columnId, u32 codec,
 *     u32 firstRow,   u32 rowCount,    u32 pageCrc32, u32 reserved,
 *     32 bytes pageSha256 (SHA-256 of the payload, forgery-resistant)
 *   pageLength covers the whole frame (frame header + payload).
 *
 * Batch credential (held separately by operations, 32 bytes <= 64 byte limit):
 *   SHA-256 over (file header ‖ catalog frame header ‖ catalog body).
 *   The catalog authenticates every page through its per-page SHA-256, so the
 *   single 32-byte credential confirms the whole batch. A swapped package or
 *   an unconfirmable catalog makes the client fail closed with a receipt and
 *   zero rows; a single swapped page fails only its own column segment even
 *   if its length and CRC-32 were forged to match.
 *
 * A page whose frame/CRC/SHA-256/boundary checks fail poisons exactly the
 * column segment it covers; other pages (even of the same column) stay usable.
 */

export const MAGIC = 0x5241434c; // 'LCAR' little-endian
export const FRAME_MAGIC = 0x5041434c; // 'LCAP'
export const FORMAT_VERSION = 2;
export const HEADER_SIZE = 64;
export const FRAME_HEADER_SIZE = 28;
export const CATALOG_ENTRY_SIZE = 72;
export const PAGE_HASH_SIZE = 32; // SHA-256
export const CREDENTIAL_SIZE = 32; // SHA-256 batch credential, <= 64 bytes

export const COLUMN_SERVICE = 0;
export const COLUMN_DURATION = 1;
export const COLUMN_DIAG = 2;

export const CODEC_BLOB_TABLE = 1;
export const CODEC_INT64_TABLE = 2;
export const CODEC_CATALOG = 3;

export const COLUMN_NAMES = ['service', 'durationMs', 'diag'] as const;
export type ColumnId = 0 | 1 | 2;

export interface CatalogEntry {
  pageOffset: bigint;
  pageLength: bigint;
  columnId: number;
  codec: number;
  firstRow: number;
  rowCount: number;
  pageCrc32: number;
  reserved: number;
  /** SHA-256 of the page payload; the forgery-resistant per-page fingerprint. */
  pageSha256: Buffer;
}

export interface ArchiveMeta {
  totalRows: number;
  dataStart: bigint;
  catalogOffset: bigint;
  catalogLength: bigint;
  catalogCrc32: number;
}

export function encodeHeader(buf: Buffer, meta: ArchiveMeta): void {
  buf.writeUInt32LE(MAGIC, 0);
  buf.writeUInt32LE(FORMAT_VERSION, 4);
  buf.writeBigUInt64LE(BigInt(meta.totalRows), 8);
  buf.writeBigUInt64LE(meta.dataStart, 16);
  buf.writeBigUInt64LE(meta.catalogOffset, 24);
  buf.writeBigUInt64LE(meta.catalogLength, 32);
  buf.writeUInt32LE(meta.catalogCrc32, 40);
  // bytes 44..63 reserved, zero-filled by the caller.
}

export function decodeHeader(buf: Buffer): ArchiveMeta {
  if (buf.length < HEADER_SIZE) throw new Error('file shorter than header');
  if (buf.readUInt32LE(0) !== MAGIC) throw new Error('bad magic: not an LCAR archive');
  if (buf.readUInt32LE(4) !== FORMAT_VERSION) throw new Error('unsupported LCAR version');
  const totalRows = Number(buf.readBigUInt64LE(8));
  return {
    totalRows,
    dataStart: buf.readBigUInt64LE(16),
    catalogOffset: buf.readBigUInt64LE(24),
    catalogLength: buf.readBigUInt64LE(32),
    catalogCrc32: buf.readUInt32LE(40),
  };
}

export function encodeFrameHeader(
  buf: Buffer,
  columnId: number,
  codec: number,
  firstRow: number,
  rowCount: number,
  payloadLen: number,
  frameCrc32: number,
): void {
  buf.writeUInt32LE(FRAME_MAGIC, 0);
  buf.writeUInt32LE(columnId, 4);
  buf.writeUInt32LE(codec, 8);
  buf.writeUInt32LE(firstRow, 12);
  buf.writeUInt32LE(rowCount, 16);
  buf.writeUInt32LE(payloadLen, 20);
  buf.writeUInt32LE(frameCrc32 >>> 0, 24);
}

export interface FrameHeader {
  columnId: number;
  codec: number;
  firstRow: number;
  rowCount: number;
  payloadLen: number;
  frameCrc32: number;
}

export function decodeFrameHeader(buf: Buffer): FrameHeader {
  if (buf.length < FRAME_HEADER_SIZE) throw new Error('short frame header');
  if (buf.readUInt32LE(0) !== FRAME_MAGIC) throw new Error('bad page frame magic');
  return {
    columnId: buf.readUInt32LE(4),
    codec: buf.readUInt32LE(8),
    firstRow: buf.readUInt32LE(12),
    rowCount: buf.readUInt32LE(16),
    payloadLen: buf.readUInt32LE(20),
    frameCrc32: buf.readUInt32LE(24),
  };
}

/** A frame is 24 bytes of header followed by payloadLen bytes of payload. */
export function frameLength(payloadLen: number): bigint {
  return BigInt(FRAME_HEADER_SIZE + payloadLen);
}

export function encodeCatalogEntry(buf: Buffer, at: number, e: CatalogEntry): void {
  // The catalog body starts with a 4-byte entry count; entries follow at 4 + i*72.
  const o = 4 + at * CATALOG_ENTRY_SIZE;
  buf.writeBigUInt64LE(e.pageOffset, o);
  buf.writeBigUInt64LE(e.pageLength, o + 8);
  buf.writeUInt32LE(e.columnId, o + 16);
  buf.writeUInt32LE(e.codec, o + 20);
  buf.writeUInt32LE(e.firstRow, o + 24);
  buf.writeUInt32LE(e.rowCount, o + 28);
  buf.writeUInt32LE(e.pageCrc32 >>> 0, o + 32);
  buf.writeUInt32LE(e.reserved, o + 36);
  if (e.pageSha256.length !== PAGE_HASH_SIZE) throw new Error('page hash must be 32 bytes');
  e.pageSha256.copy(buf, o + 40);
}

export function decodeCatalogEntries(buf: Buffer, count: number): CatalogEntry[] {
  const out: CatalogEntry[] = new Array(count);
  for (let i = 0; i < count; i++) {
    const o = i * CATALOG_ENTRY_SIZE;
    out[i] = {
      pageOffset: buf.readBigUInt64LE(o),
      pageLength: buf.readBigUInt64LE(o + 8),
      columnId: buf.readUInt32LE(o + 16),
      codec: buf.readUInt32LE(o + 20),
      firstRow: buf.readUInt32LE(o + 24),
      rowCount: buf.readUInt32LE(o + 28),
      pageCrc32: buf.readUInt32LE(o + 32),
      reserved: buf.readUInt32LE(o + 36),
      pageSha256: Buffer.from(buf.subarray(o + 40, o + 40 + PAGE_HASH_SIZE)),
    };
  }
  return out;
}

/**
 * Every checksummed payload (data pages, catalog body) starts after this
 * many bytes of frame header; the CRC covers payload bytes only.
 */
export function catalogBodyLength(entryCount: number): number {
  return 4 + entryCount * CATALOG_ENTRY_SIZE;
}
