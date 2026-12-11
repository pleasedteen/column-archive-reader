/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page (which itself holds a single 200 MiB
 * diagnostic value, larger than the whole-process RSS budget):
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - Every data page is streamed through ONE reusable 1 MiB chunk buffer;
 *    CRC-32 is updated incrementally so a page is never resident as a whole.
 *  - A blob page is validated in two phases. Phase 1 streams and checksums the
 *    entire payload and parses its offset table; NO value bytes are copied.
 *    Only after the page is proven intact does phase 2 touch the wanted rows:
 *    small values are copied out, while values above INLINE_LIMIT stay on disk
 *    as a {@link DiagLocator} and are re-read and base64-encoded one chunk at a
 *    time during response serialization. A corrupt page therefore never causes
 *    its (multi-hundred-MiB) bytes to be buffered: it is marked unreadable and
 *    its segment is skipped before any value is materialized.
 */
import { open, type FileHandle } from 'node:fs/promises';
import {
  COLUMN_DIAG,
  COLUMN_DURATION,
  COLUMN_SERVICE,
  CODEC_BLOB_TABLE,
  CODEC_CATALOG,
  CODEC_INT64_TABLE,
  FRAME_HEADER_SIZE,
  HEADER_SIZE,
  catalogBodyLength,
  decodeCatalogEntries,
  decodeFrameHeader,
  decodeHeader,
  type CatalogEntry,
  type FrameHeader,
} from './format';
import { CRC_INIT, crc32Buffer, crc32Update } from './crc';

/** A value larger than this is never materialized; it is streamed from disk. */
export const INLINE_LIMIT = 256 * 1024;

/** On-disk location of a large diagnostic value that must not be buffered. */
export interface DiagLocator {
  locator: true;
  /** Absolute byte offset of the value inside the archive file. */
  fileOffset: bigint;
  length: number;
  firstRow: number;
}

export interface DiagValue {
  /**
   * Raw bytes when the value was small enough to keep inline (always present
   * for zero-length rows). Large values use `locator` instead; this is null in
   * that case and also when the value is unreadable.
   */
  bytes: Buffer | null;
  locator: DiagLocator | null;
  readable: boolean;
}

export type RowClass = 'hit' | 'review';

export interface QueryRow {
  row: number;
  class: RowClass;
  serviceName: string | null;
  durationMs: number | null;
  diag: DiagValue;
}

export interface PageFault {
  columnId: number;
  firstRow: number;
  rowCount: number;
  reason: string;
}

export interface QueryResult {
  service: string;
  minDurationMs: number;
  totalRows: number;
  rows: QueryRow[];
  skippedRows: number;
  poisonedPages: PageFault[];
}

interface Segment {
  entry: CatalogEntry;
  frame: FrameHeader;
  ok: boolean;
  faultReason?: string;
}

const STREAM_CHUNK = 1 * 1024 * 1024;
const EMPTY_BUF = Buffer.alloc(0);

export class ArchiveReader {
  private constructor(private readonly fh: FileHandle) {}

  static async open(path: string): Promise<ArchiveReader> {
    const fh = await open(path, 'r');
    return new ArchiveReader(fh);
  }

  async close(): Promise<void> {
    await this.fh.close();
  }

  private async readAt(size: number, offset: bigint): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(size);
    const res = await this.fh.read(buf, 0, size, offset);
    if (res.bytesRead !== size) throw new Error(`short read at offset ${offset}`);
    return buf;
  }

  /** Read the header and validate the trusted catalog. Bad pages are reported. */
  async loadCatalog(): Promise<{ totalRows: number; segments: Segment[][] }> {
    const headerBuf = await this.readAt(HEADER_SIZE, 0n);
    const header = decodeHeader(headerBuf);
    if (header.dataStart !== BigInt(HEADER_SIZE)) {
      throw new Error('unexpected data start; archive layout unsupported');
    }

    const catLen = Number(header.catalogLength);
    const catFrame = await this.readAt(catLen, header.catalogOffset);
    const catHdr = decodeFrameHeader(catFrame.subarray(0, FRAME_HEADER_SIZE));
    const catBody = catFrame.subarray(FRAME_HEADER_SIZE);
    if (catHdr.codec !== CODEC_CATALOG) throw new Error('catalog frame has wrong codec');

    const crc = crc32Buffer(catBody);
    if (crc !== catHdr.frameCrc32) throw new Error('catalog CRC mismatch; archive is not trustworthy');
    if (catBody.length < 4) throw new Error('catalog body truncated');
    const entryCount = catBody.readUInt32LE(0);
    if (catBody.length !== catalogBodyLength(entryCount)) {
      throw new Error('catalog length mismatch');
    }
    const entries = decodeCatalogEntries(catBody.subarray(4), entryCount);
    const fileSize = (await this.fh.stat()).size;

    const segments: Segment[][] = [[], [], []];
    for (const entry of entries) {
      let frame: FrameHeader | null = null;
      let ok = true;
      let reason = '';
      try {
        if (entry.columnId > 2 || entry.reserved !== 0) {
          throw new Error('catalog entry has invalid columnId or non-zero reserved field');
        }
        if (
          entry.pageLength < BigInt(FRAME_HEADER_SIZE + 4) ||
          entry.pageOffset < header.dataStart ||
          entry.pageOffset + entry.pageLength > BigInt(fileSize)
        ) {
          throw new Error('catalog byte range outside file bounds');
        }
        if (entry.firstRow >= header.totalRows || entry.firstRow + entry.rowCount > header.totalRows) {
          throw new Error('catalog row segment outside [0,totalRows)');
        }
        if (entry.rowCount === 0) throw new Error('zero-row catalog entry');
        if (entry.codec !== CODEC_BLOB_TABLE && entry.codec !== CODEC_INT64_TABLE) {
          throw new Error(`unsupported codec ${entry.codec}`);
        }
        const hdrBuf = await this.readAt(FRAME_HEADER_SIZE, entry.pageOffset);
        frame = decodeFrameHeader(hdrBuf);
        if (frame.columnId !== entry.columnId || frame.codec !== entry.codec) {
          throw new Error('frame header disagrees with catalog column/codec');
        }
        if (frame.firstRow !== entry.firstRow || frame.rowCount !== entry.rowCount) {
          throw new Error('frame header disagrees with catalog row segment');
        }
        if (BigInt(FRAME_HEADER_SIZE + frame.payloadLen) !== entry.pageLength) {
          throw new Error('value boundary does not match catalog page bounds');
        }
      } catch (err) {
        ok = false;
        reason = (err as Error).message;
      }
      segments[entry.columnId]?.push({
        entry,
        frame: frame ?? {
          columnId: entry.columnId,
          codec: entry.codec,
          firstRow: entry.firstRow,
          rowCount: entry.rowCount,
          payloadLen: Number(entry.pageLength) - FRAME_HEADER_SIZE,
          frameCrc32: entry.pageCrc32,
        },
        ok,
        faultReason: reason || undefined,
      });
    }
    for (const col of segments) col.sort((a, b) => a.entry.firstRow - b.entry.firstRow);
    return { totalRows: header.totalRows, segments };
  }

  /**
   * Phase 1 for a blob page: validate the offset table and stream the ENTIRE
   * payload through the reusable chunk buffer, checksumming every byte exactly
   * once. Throws on truncation, boundary/monotonicity problems or CRC mismatch.
   * Returns the offset table (needed by phase 2) but never any value bytes.
   */
  private async validateBlobPage(seg: Segment, chunk: Buffer): Promise<Buffer> {
    const n = seg.frame.rowCount;
    const offsetsBytes = 4 * (n + 1);
    if (offsetsBytes > seg.frame.payloadLen) throw new Error('blob page offset table truncated');
    const payloadBase = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE);
    const offsets = await this.readAt(offsetsBytes, payloadBase);
    const valuesLen = seg.frame.payloadLen - offsetsBytes;

    // Boundary validation: strictly non-decreasing offsets ending exactly at
    // the value region length.
    let prev = 0;
    for (let i = 0; i <= n; i++) {
      const v = offsets.readUInt32LE(i * 4);
      if (v < prev || v > valuesLen) {
        throw new Error('blob value boundary exceeds page bounds or offsets not monotonic');
      }
      prev = v;
    }
    if (prev !== valuesLen) throw new Error('blob offset table end does not match page value boundary');

    let crc = CRC_INIT;
    crc = crc32Update(crc, offsets); // CRC covers the whole payload, offsets included
    let remaining = valuesLen;
    let offset = payloadBase + BigInt(offsetsBytes);
    while (remaining > 0) {
      const want = Math.min(chunk.length, remaining);
      const res = await this.fh.read(chunk, 0, want, offset);
      if (res.bytesRead !== want) throw new Error('blob value region truncated');
      crc = crc32Update(crc, chunk.subarray(0, want));
      remaining -= want;
      offset += BigInt(want);
    }
    if (crc !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
    return offsets;
  }

  /**
   * Phase 2 for a validated blob page: resolve wanted rows to inline bytes or
   * on-disk locators. Large values are NOT read here — the locator lets the
   * serializer stream them later without buffering. Returns the set of rows
   * whose small (inline) bytes still need a bounded read by the caller.
   */
  private resolveBlobValues(
    seg: Segment,
    offsets: Buffer,
    wantedRows: number[],
  ): { values: Map<number, DiagValue>; pendingInline: Set<number> } {
    const values = new Map<number, DiagValue>();
    const pendingInline = new Set<number>();
    const valuesBase =
      seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE + 4 * (seg.frame.rowCount + 1));
    for (const row of wantedRows) {
      const local = row - seg.entry.firstRow;
      const start = offsets.readUInt32LE(local * 4);
      const end = offsets.readUInt32LE((local + 1) * 4);
      if (start > end) throw new Error('blob value range outside page');
      if (start === end) {
        // Zero-length value: readable as empty, distinct from "unreadable".
        values.set(row, { bytes: EMPTY_BUF, locator: null, readable: true });
      } else if (end - start <= INLINE_LIMIT) {
        values.set(row, { bytes: null, locator: null, readable: true });
        pendingInline.add(row);
      } else {
        values.set(row, {
          bytes: null,
          readable: true,
          locator: {
            locator: true,
            fileOffset: valuesBase + BigInt(start),
            length: end - start,
            firstRow: seg.entry.firstRow,
          },
        });
      }
    }
    return { values, pendingInline };
  }

  /** Read one inline (small) value's bytes from a validated page. */
  private async readInline(seg: Segment, offsets: Buffer, local: number): Promise<Buffer> {
    const start = offsets.readUInt32LE(local * 4);
    const end = offsets.readUInt32LE((local + 1) * 4);
    if (start === end) return EMPTY_BUF;
    const valuesBase =
      seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE + 4 * (seg.frame.rowCount + 1));
    return this.readAt(end - start, valuesBase + BigInt(start));
  }

  /** Small-pages path: read the full payload (still bounded, pages are small). */
  private async readPayload(seg: Segment): Promise<Buffer> {
    return this.readAt(seg.frame.payloadLen, seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
  }

  private static parseBlobPage(payload: Buffer, n: number): Map<number, Buffer> {
    const offsetsBytes = 4 * (n + 1);
    if (offsetsBytes > payload.length) throw new Error('blob page offset table truncated');
    const valuesLen = payload.length - offsetsBytes;
    let prev = 0;
    for (let i = 0; i <= n; i++) {
      const v = payload.readUInt32LE(i * 4);
      if (v < prev || v > valuesLen) {
        throw new Error('blob value boundary exceeds page bounds or offsets not monotonic');
      }
      prev = v;
    }
    if (prev !== valuesLen) throw new Error('blob offset table end does not match page value boundary');
    const out = new Map<number, Buffer>();
    const base = offsetsBytes;
    for (let i = 0; i < n; i++) {
      // Offsets are relative to the value region (which starts at `base`).
      const s = payload.readUInt32LE(i * 4);
      const e = payload.readUInt32LE((i + 1) * 4);
      out.set(i, payload.subarray(base + s, base + e));
    }
    return out;
  }

  async query(service: string, minDurationMs: number): Promise<QueryResult> {
    const { totalRows, segments } = await this.loadCatalog();
    const poisoned: PageFault[] = [];
    const addFault = (seg: Segment, reason: string): void => {
      poisoned.push({
        columnId: seg.entry.columnId,
        firstRow: seg.entry.firstRow,
        rowCount: seg.entry.rowCount,
        reason,
      });
    };

    // Per-row state. Only candidate rows allocate entries later on.
    const serviceStatus = new Uint8Array(totalRows); // 0 unknown, 1 match, 2 no-match, 3 unreadable
    const durationStatus = new Uint8Array(totalRows); // 0 unknown, 1 ge threshold, 2 below, 3 unreadable
    const serviceNames = new Map<number, string>();
    const durations = new Map<number, number>();

    const chunk = Buffer.allocUnsafe(STREAM_CHUNK);

    // ---- Column 0: service names -------------------------------------------
    for (const seg of segments[COLUMN_SERVICE]) {
      const base = seg.entry.firstRow;
      if (!seg.ok) {
        addFault(seg, seg.faultReason ?? 'catalog validation failed');
        for (let r = base; r < base + seg.frame.rowCount; r++) serviceStatus[r] = 3;
        continue;
      }
      try {
        const payload = await this.readPayload(seg);
        if (crc32Buffer(payload) !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
        const blobs = ArchiveReader.parseBlobPage(payload, seg.frame.rowCount);
        for (let i = 0; i < seg.frame.rowCount; i++) {
          const name = blobs.get(i)!.toString('utf8');
          const r = base + i;
          serviceNames.set(r, name);
          serviceStatus[r] = name === service ? 1 : 2;
        }
      } catch (err) {
        addFault(seg, (err as Error).message);
        for (let r = base; r < base + seg.frame.rowCount; r++) serviceStatus[r] = 3;
      }
    }

    // Candidates: anything not proven to be a different service.
    const candidates: number[] = [];
    let skippedRows = 0;
    for (let r = 0; r < totalRows; r++) {
      if (serviceStatus[r] === 2) {
        skippedRows++;
      } else {
        candidates.push(r);
      }
    }

    // ---- Column 1: durations ------------------------------------------------
    const durationWanted = (seg: Segment): number[] => {
      const end = seg.entry.firstRow + seg.frame.rowCount;
      return candidates.filter((r) => r >= seg.entry.firstRow && r < end);
    };
    for (const seg of segments[COLUMN_DURATION]) {
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;
      if (!seg.ok) {
        addFault(seg, seg.faultReason ?? 'catalog validation failed');
        for (let r = base; r < base + n; r++) if (serviceStatus[r] !== 2) durationStatus[r] = 3;
        continue;
      }
      try {
        if (seg.frame.codec !== CODEC_INT64_TABLE) throw new Error('duration page has wrong codec');
        const need = 8 * n;
        if (need > seg.frame.payloadLen) throw new Error('duration values truncated');
        const payload = await this.readPayload(seg);
        if (crc32Buffer(payload) !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
        if (payload.length !== need) throw new Error('duration payload boundary mismatch');
        const view = new DataView(payload.buffer, payload.byteOffset, payload.length);
        const wanted = new Set(durationWanted(seg));
        for (let i = 0; i < n; i++) {
          const r = base + i;
          if (!wanted.has(r)) continue;
          const d = Number(view.getBigInt64(i * 8, true));
          durations.set(r, d);
          durationStatus[r] = d >= minDurationMs ? 1 : 2;
        }
      } catch (err) {
        addFault(seg, (err as Error).message);
        for (let r = base; r < base + n; r++) if (serviceStatus[r] !== 2) durationStatus[r] = 3;
      }
    }

    // Apply "provably below threshold" skips; the rest are returned.
    const returned: number[] = [];
    for (const r of candidates) {
      if (durationStatus[r] === 2) skippedRows++;
      else returned.push(r);
    }

    // ---- Column 2: diagnostics, streamed, only returned rows ---------------
    const rows: QueryRow[] = new Array(returned.length);
    const diagState = new Uint8Array(totalRows); // 0 unknown, 1 readable, 3 unreadable
    const diagValues = new Map<number, DiagValue>();

    for (const seg of segments[COLUMN_DIAG]) {
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;
      const end = base + n;
      const wanted = returned.filter((r) => r >= base && r < end);
      if (!seg.ok) {
        addFault(seg, seg.faultReason ?? 'catalog validation failed');
        for (const r of wanted) diagState[r] = 3;
        continue;
      }
      try {
        if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
        // Phase 1: validate the whole page (CRC + boundaries) with no value
        // bytes retained. A tail-corrupted page fails here before any of its
        // values — including the 200 MiB one — is buffered.
        const offsets = await this.validateBlobPage(seg, chunk);
        // Phase 2: only now resolve wanted rows; large values stay on disk.
        const { values: resolved, pendingInline } = this.resolveBlobValues(seg, offsets, wanted);
        for (const r of pendingInline) {
          // Small inline value: one bounded read per row.
          const bytes = await this.readInline(seg, offsets, r - base);
          resolved.set(r, { bytes, locator: null, readable: true });
        }
        for (const [r, value] of resolved) {
          diagValues.set(r, value);
          diagState[r] = 1;
        }
      } catch (err) {
        // Any fault poisons the ENTIRE column segment this page covers; later
        // intact pages (and the other columns) remain usable.
        addFault(seg, (err as Error).message);
        for (const r of wanted) diagState[r] = 3;
      }
    }

    returned.sort((a, b) => a - b);
    for (let k = 0; k < returned.length; k++) {
      const r = returned[k];
      const svc = serviceStatus[r];
      const dur = durationStatus[r];
      const cls: RowClass = svc === 1 && dur === 1 ? 'hit' : 'review';
      const v = diagValues.get(r);
      rows[k] = {
        row: r,
        class: cls,
        serviceName: svc === 1 || svc === 2 ? (serviceNames.get(r) ?? null) : null,
        durationMs: dur === 1 || dur === 2 ? (durations.get(r) ?? null) : null,
        diag:
          diagState[r] === 1 && v
            ? v
            : { bytes: null, locator: null, readable: false },
      };
    }

    // Deduplicate poisoned page reports (same segment can be touched once).
    const seen = new Set<string>();
    const poisonedPages = poisoned.filter((p) => {
      const key = `${p.columnId}:${p.firstRow}:${p.rowCount}`;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });

    return { service, minDurationMs, totalRows, rows, skippedRows, poisonedPages };
  }

  /** Materialize a readable diagnostic's raw bytes (bounded for inline values). */
  async readDiagBytes(value: DiagValue): Promise<Buffer> {
    if (!value.readable) throw new Error('cannot read an unreadable diagnostic');
    if (value.bytes !== null) return value.bytes;
    if (!value.locator) throw new Error('diagnostic has neither inline bytes nor a locator');
    const buf = Buffer.allocUnsafe(value.locator.length);
    const res = await this.fh.read(buf, 0, value.locator.length, value.locator.fileOffset);
    if (res.bytesRead !== value.locator.length) throw new Error('diagnostic value truncated');
    return buf;
  }

  /**
   * Stream a large diagnostic value's base64 encoding to `write`, one chunk at
   * a time, honoring backpressure. At most one 1 MiB raw chunk (plus a <=2 byte
   * carry) is resident at any moment, so a 200 MiB value never lands in memory.
   */
  async streamDiagBase64(
    loc: DiagLocator,
    write: (text: string) => Promise<void> | void,
    chunkBytes = STREAM_CHUNK,
  ): Promise<void> {
    let carry = EMPTY_BUF;
    let remaining = loc.length;
    let offset = loc.fileOffset;
    const chunk = Buffer.allocUnsafe(chunkBytes);
    while (remaining > 0) {
      const want = Math.min(chunkBytes, remaining);
      const res = await this.fh.read(chunk, 0, want, offset);
      if (res.bytesRead !== want) throw new Error('diagnostic value truncated');
      const block = carry.length === 0 ? chunk.subarray(0, want) : Buffer.concat([carry, chunk.subarray(0, want)]);
      // base64 needs input in multiples of 3; carry the 0..2 trailing bytes.
      const rem = block.length % 3;
      const alignedLen = block.length - rem;
      await write(block.subarray(0, alignedLen).toString('base64'));
      carry = rem === 0 ? EMPTY_BUF : Buffer.from(block.subarray(alignedLen));
      remaining -= want;
      offset += BigInt(want);
    }
    if (carry.length > 0) await write(carry.toString('base64'));
  }
}
