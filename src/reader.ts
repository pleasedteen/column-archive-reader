/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page and the ~192 MiB single value:
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - A page is streamed in fixed-size chunks; CRC-32 is updated incrementally.
 *  - Diagnostics are handled in two phases: query() verifies each page
 *    (offset-table boundaries + whole-payload CRC) and records only the byte
 *    location of every returned row's value; the bytes themselves are
 *    re-read in 1 MiB chunks on demand via streamDiagValue(), so a single
 *    192 MiB value never resides in memory.
 *  - A single reusable chunk buffer is shared by every page in a query.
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

export interface DiagValue {
  /** True when the page covering this row verified cleanly. */
  readable: boolean;
  /** Value length in bytes when readable (0 = empty, still readable). */
  length: number;
}

/** Absolute byte range of one row's diagnostic value inside the archive. */
export interface DiagLocator {
  offset: bigint;
  length: number;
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
  /**
   * Internal: absolute locations of the readable diagnostic values, keyed by
   * row. Belongs to this query alone, so concurrent queries never interfere.
   * Not part of the JSON interface.
   */
  diagLocators: Map<number, DiagLocator>;
}

interface Segment {
  entry: CatalogEntry;
  frame: FrameHeader;
  ok: boolean;
  faultReason?: string;
}

/**
 * Streaming read chunk, deliberately a multiple of 3 so diagnostic value
 * chunks align with base64's 3-byte groups during serialization.
 */
export const STREAM_CHUNK = 3 * 87_381; // 262_143 bytes (~256 KiB)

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
   * Verify a blob page end to end — offset-table boundary checks plus a
   * whole-payload CRC-32 over the table and the value region — without
   * retaining any value bytes. On success returns the absolute byte range of
   * each wanted row's value; on any fault it throws (poisoning the page).
   *
   * The CRC covers every payload byte, so even a single flipped byte in
   * another row's value fails the whole page.
   */
  private async verifyBlobPage(
    seg: Segment,
    wantedRows: readonly number[],
    chunk: Buffer,
  ): Promise<Map<number, DiagLocator>> {
    const n = seg.frame.rowCount;
    const offsetsBytes = 4 * (n + 1);
    if (offsetsBytes > seg.frame.payloadLen) throw new Error('blob page offset table truncated');
    const offsets = await this.readAt(offsetsBytes, seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
    const valuesLen = seg.frame.payloadLen - offsetsBytes;

    // Boundary validation: strictly non-decreasing offsets ending at values region length.
    let prev = 0;
    for (let i = 0; i <= n; i++) {
      const v = offsets.readUInt32LE(i * 4);
      if (v < prev || v > valuesLen) {
        throw new Error('blob value boundary exceeds page bounds or offsets not monotonic');
      }
      prev = v;
    }
    if (prev !== valuesLen) throw new Error('blob offset table end does not match page value boundary');

    let crc = crc32Update(CRC_INIT, offsets); // CRC covers the whole payload, offsets included
    const valuesBase = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE + offsetsBytes);
    let remaining = valuesLen;
    let pos = 0;
    while (remaining > 0) {
      const want = Math.min(chunk.length, remaining);
      const res = await this.fh.read(chunk, 0, want, valuesBase + BigInt(pos));
      if (res.bytesRead !== want) throw new Error('blob value region truncated');
      crc = crc32Update(crc, chunk.subarray(0, want));
      pos += want;
      remaining -= want;
    }
    if (crc !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');

    const out = new Map<number, DiagLocator>();
    for (const r of wantedRows) {
      const local = r - seg.entry.firstRow;
      const s = offsets.readUInt32LE(local * 4);
      const e = offsets.readUInt32LE((local + 1) * 4);
      out.set(r, { offset: valuesBase + BigInt(s), length: e - s });
    }
    return out;
  }

  /**
   * Stream one row's diagnostic value back off disk in chunks. `locator` must
   * come from the same query's QueryResult.diagLocators (i.e. the page already
   * verified cleanly). Never holds more than one chunk in memory, no matter
   * how large the value is.
   *
   * The yielded buffer is a view over a reusable chunk buffer: consume or
   * copy it before advancing the iterator.
   */
  async *streamDiagValue(locator: DiagLocator): AsyncGenerator<Buffer, void, unknown> {
    let remaining = locator.length;
    if (remaining === 0) return;
    const chunk = Buffer.allocUnsafe(Math.min(STREAM_CHUNK, remaining));
    let offset = locator.offset;
    while (remaining > 0) {
      const want = Math.min(chunk.length, remaining);
      const res = await this.fh.read(chunk, 0, want, offset);
      if (res.bytesRead !== want) throw new Error('diag value truncated on re-read');
      yield chunk.subarray(0, want);
      remaining -= want;
      offset += BigInt(want);
    }
  }

  /**
   * Convenience collector for tests and small values. Unbounded: callers that
   * may face huge values must use streamDiagValue instead.
   */
  async readDiagValue(locator: DiagLocator): Promise<Buffer> {
    const parts: Buffer[] = [];
    // Pieces are views over the reusable chunk buffer: copy each one before
    // the iterator advances and overwrites it.
    for await (const piece of this.streamDiagValue(locator)) parts.push(Buffer.from(piece));
    return Buffer.concat(parts);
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

    const smallBuf = Buffer.allocUnsafe(STREAM_CHUNK);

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

    // ---- Column 2: diagnostics ----------------------------------------------
    // Verify every page (cheap streaming CRC) and record where each returned
    // row's value lives. No diagnostic byte is retained here; the serializer
    // streams them back off disk afterwards.
    const rows: QueryRow[] = new Array(returned.length);
    const diagState = new Uint8Array(totalRows); // 0 unknown, 1 readable, 3 unreadable
    const diagLocators = new Map<number, DiagLocator>();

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
        const located = await this.verifyBlobPage(seg, wanted, smallBuf);
        for (const [r, loc] of located) {
          diagLocators.set(r, loc);
          diagState[r] = 1;
        }
      } catch (err) {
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
      rows[k] = {
        row: r,
        class: cls,
        serviceName: svc === 1 || svc === 2 ? (serviceNames.get(r) ?? null) : null,
        durationMs: dur === 1 || dur === 2 ? (durations.get(r) ?? null) : null,
        diag:
          diagState[r] === 1
            ? { readable: true, length: diagLocators.get(r)?.length ?? 0 }
            : { readable: false, length: 0 },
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

    return { service, minDurationMs, totalRows, rows, skippedRows, poisonedPages, diagLocators };
  }
}
