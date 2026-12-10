/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page:
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - A page is streamed in fixed-size chunks; CRC-32 is updated incrementally.
 *  - For blob pages only the rows the current query needs are copied out,
 *    and only the rows that survive service/duration filtering are kept.
 *  - A single reusable chunk buffer is shared by every page in a query.
 *  - The JSON streaming path (`queryJsonStream`) never materializes a huge
 *    diagnostic: a page carrying one ~224 MiB returned blob is verified in a
 *    first sweep and then base64-encoded straight into the response in a
 *    second sweep, keeping the process RSS far below the 160 MiB budget.
 *
 * Trust anchor: the catalog page is itself CRC-protected and is the only
 * trusted metadata. Every data page's payload checksum is compared against
 * the catalog's `pageCrc32` (never only against the CRC field inside the
 * page frame, which travels with a replaced frame). A frame whose own
 * header/payload are internally consistent but whose checksum disagrees with
 * the catalog is an equal-length old-page replacement and poisons the whole
 * column segment.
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
  /** Raw diagnostic bytes; always present when readable is true (may be empty). */
  bytes: Buffer;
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

/** Sink for incremental JSON text; may apply backpressure via a promise. */
export type JsonChunkSink = (chunk: string) => void | Promise<void>;

export interface JsonStreamStats {
  service: string;
  minDurationMs: number;
  totalRows: number;
  skippedRows: number;
  returnedRows: number;
  poisonedPages: PageFault[];
}

interface Segment {
  entry: CatalogEntry;
  frame: FrameHeader;
  ok: boolean;
  faultReason?: string;
}

interface Classification {
  totalRows: number;
  segments: Segment[][];
  skippedRows: number;
  returned: number[];
  serviceStatus: Uint8Array; // 0 unknown, 1 match, 2 no-match, 3 unreadable
  durationStatus: Uint8Array; // 0 unknown, 1 ge threshold, 2 below, 3 unreadable
  serviceNames: Map<number, string>;
  durations: Map<number, number>;
  poisoned: PageFault[];
}

interface RowInterval {
  r: number;
  local: number;
  start: number;
  end: number;
  len: number;
}

type DiagGroupPlan =
  | { kind: 'buffered'; intervals: RowInterval[]; values: Map<number, Buffer> }
  | { kind: 'stream'; intervals: RowInterval[] };

/** Rows we still need from a blob page, kept sorted for the streaming pass. */
class SortedWanted {
  private rows: number[];
  private idx = 0;
  constructor(wanted: Iterable<number>, private readonly firstRow: number) {
    this.rows = [...wanted].sort((a, b) => a - b);
  }
  get done(): boolean {
    return this.idx >= this.rows.length;
  }
  get headLocal(): number {
    return this.rows[this.idx] - this.firstRow;
  }
  advance(): void {
    this.idx++;
  }
  get size(): number {
    return this.rows.length;
  }
}

/**
 * Rolling base64 encoder for an independently encoded blob. Feeds arbitrary
 * byte slices (window intersections) and emits base64 text fragments; call
 * `finish()` after the last byte to flush the 1-2 residual bytes with '='
 * padding. Each row gets a fresh encoder because every dataBase64 field is a
 * standalone base64 string.
 *
 * Encoded output is emitted in small triple-aligned pieces: the total byte
 * count is unchanged, but no multi-MiB base64 string (a V8 large object) is
 * ever live at once, which keeps the process peak RSS comfortably below the
 * 160 MiB budget for a 224 MiB row.
 */
const BASE64_PIECE_INPUT = 3 * 4096; // 12 KiB input -> 16 KiB base64 text

class RollingBase64 {
  private pending: Buffer = EMPTY_BUF;
  constructor(private readonly emit: JsonChunkSink) {}

  async push(data: Buffer): Promise<void> {
    let buf = data;
    if (this.pending.length > 0) {
      buf = Buffer.concat([this.pending, data]);
      this.pending = EMPTY_BUF;
    }
    const rem = buf.length % 3;
    const full = rem === 0 ? buf : buf.subarray(0, buf.length - rem);
    for (let off = 0; off < full.length; off += BASE64_PIECE_INPUT) {
      await this.emit(full.subarray(off, Math.min(off + BASE64_PIECE_INPUT, full.length)).toString('base64'));
    }
    if (rem > 0) this.pending = Buffer.from(buf.subarray(full.length));
  }

  async finish(): Promise<void> {
    if (this.pending.length > 0) {
      await this.emit(this.pending.toString('base64')); // Node adds the '=' padding
      this.pending = EMPTY_BUF;
    }
  }
}

const STREAM_CHUNK = 1 * 1024 * 1024;
/** Wanted diag bytes up to this total are materialized; bigger groups stream. */
const BUFFERED_DIAG_LIMIT = 16 * 1024 * 1024;
const EMPTY_BUF = Buffer.alloc(0);

export function dedupPoisoned(pages: PageFault[]): PageFault[] {
  const seen = new Set<string>();
  return pages.filter((p) => {
    const key = `${p.columnId}:${p.firstRow}:${p.rowCount}:${p.reason}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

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
        // The catalog is the trusted checksum authority. A replacement page may
        // carry a perfectly self-consistent frame CRC (its own header matches
        // its payload) while that checksum differs from the catalog record;
        // that is exactly an equal-length stale/old page swapped in.
        if ((frame.frameCrc32 >>> 0) !== (entry.pageCrc32 >>> 0)) {
          throw new Error(
            `frame CRC-32 0x${(frame.frameCrc32 >>> 0).toString(16)} disagrees with catalog CRC-32 ` +
              `0x${(entry.pageCrc32 >>> 0).toString(16)} (page replaced or catalog/page content mismatch)`,
          );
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
   * Read a blob page and extract only `wantedRows`, streaming the value region.
   * Throws (page fault) on any CRC/boundary/truncation problem. The payload
   * checksum is verified against the trusted catalog CRC.
   */
  private async streamBlobPage(
    seg: Segment,
    wantedRows: Iterable<number>,
    chunk: Buffer,
  ): Promise<Map<number, Buffer>> {
    const wanted = new SortedWanted(wantedRows, seg.entry.firstRow);
    const out = new Map<number, Buffer>();
    if (wanted.size === 0) return out;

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

    const valuesBase = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE + offsetsBytes);
    let crc = CRC_INIT;
    crc = crc32Update(crc, offsets); // CRC covers the whole payload, offsets included

    // Streaming window over the value region, expressed in absolute offsets:
    //   loaded [winStart, winStart+winLen); next unseen byte is `consumed`.
    // Wanted rows are sparse, so the window is advanced until it contains the
    // requested value's START; whole windows in between are checksummed only.
    let winStart = 0;
    let winLen = 0;
    let consumed = 0;

    const ensureWindow = async (): Promise<void> => {
      if (consumed >= valuesLen) return;
      const want = Math.min(STREAM_CHUNK, valuesLen - consumed);
      const res = await this.fh.read(chunk, 0, want, valuesBase + BigInt(consumed));
      if (res.bytesRead !== want) throw new Error('blob value region truncated');
      crc = crc32Update(crc, chunk.subarray(0, want));
      winStart = consumed;
      winLen = want;
      consumed += want;
    };

    const copyRange = (start: number, end: number): Buffer => {
      if (end < start || start < winStart || end > winStart + winLen) {
        throw new Error('internal: requested bytes outside buffered window');
      }
      if (end === start) return EMPTY_BUF; // zero-length row: readable, distinct from unreadable
      return Buffer.from(chunk.subarray(start - winStart, end - winStart));
    };

    while (!wanted.done) {
      const local = wanted.headLocal;
      const start = offsets.readUInt32LE(local * 4);
      const end = offsets.readUInt32LE((local + 1) * 4);
      if (start > end || end > valuesLen) throw new Error('blob value range outside page');

      // Zero-length value (start === end), including a page whose whole value
      // region is empty: it is readable as an empty buffer without any window.
      if (start === end) {
        out.set(seg.entry.firstRow + local, EMPTY_BUF);
        wanted.advance();
        continue;
      }

      // Advance windows until the one containing `start` is loaded. Each
      // ensureWindow call reads and checksums the next chunk exactly once,
      // so windows skipped between sparse rows still feed the CRC.
      while (!(start >= winStart && start < winStart + winLen)) {
        if (consumed >= valuesLen) throw new Error('internal: window advanced past value region');
        await ensureWindow();
      }
      // A value larger than one chunk keeps loading windows until `end` is
      // buffered. Assemble it by filling a pre-sized result buffer with global
      // value-region offsets, which avoids mixing window-relative coordinates.
      if (end <= winStart + winLen) {
        out.set(seg.entry.firstRow + local, copyRange(start, end));
      } else {
        const result = Buffer.allocUnsafe(end - start);
        let filled = 0; // bytes of this value copied so far
        for (;;) {
          const windowEnd = winStart + winLen;
          const copyStart = Math.max(start, winStart);
          const copyEnd = Math.min(end, windowEnd);
          if (copyEnd > copyStart) {
            chunk.copy(result, filled, copyStart - winStart, copyEnd - winStart);
            filled += copyEnd - copyStart;
          }
          if (consumed >= end) break;
          await ensureWindow();
        }
        if (filled !== end - start) throw new Error('internal: partial blob assembly');
        out.set(seg.entry.firstRow + local, result);
      }
      wanted.advance();
    }

    // Drain the remainder so every payload byte is checksummed exactly once.
    while (consumed < valuesLen) await ensureWindow();
    if ((crc >>> 0) !== (seg.entry.pageCrc32 >>> 0)) throw new Error('page CRC-32 mismatch against catalog');
    return out;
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

  /**
   * Phase 1+2 shared by every query entry point: catalog validation, service
   * column classification, candidate selection and duration classification.
   * Diagnostic bytes are intentionally not touched here.
   */
  private async classify(service: string, minDurationMs: number): Promise<Classification> {
    const { totalRows, segments } = await this.loadCatalog();
    const poisoned: PageFault[] = [];
    const addFault = (seg: Segment, reason?: string): void => {
      poisoned.push({
        columnId: seg.entry.columnId,
        firstRow: seg.entry.firstRow,
        rowCount: seg.entry.rowCount,
        reason: reason ?? seg.faultReason ?? 'catalog validation failed',
      });
    };

    // Per-row state. Only candidate rows allocate entries later on.
    const serviceStatus = new Uint8Array(totalRows); // 0 unknown, 1 match, 2 no-match, 3 unreadable
    const durationStatus = new Uint8Array(totalRows); // 0 unknown, 1 ge threshold, 2 below, 3 unreadable
    const serviceNames = new Map<number, string>();
    const durations = new Map<number, number>();

    // ---- Column 0: service names -------------------------------------------
    for (const seg of segments[COLUMN_SERVICE]) {
      const base = seg.entry.firstRow;
      if (!seg.ok) {
        addFault(seg);
        for (let r = base; r < base + seg.frame.rowCount; r++) serviceStatus[r] = 3;
        continue;
      }
      try {
        const payload = await this.readPayload(seg);
        if (crc32Buffer(payload) >>> 0 !== (seg.entry.pageCrc32 >>> 0)) {
          throw new Error('page CRC-32 mismatch against catalog');
        }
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
        addFault(seg);
        for (let r = base; r < base + n; r++) if (serviceStatus[r] !== 2) durationStatus[r] = 3;
        continue;
      }
      try {
        if (seg.frame.codec !== CODEC_INT64_TABLE) throw new Error('duration page has wrong codec');
        const need = 8 * n;
        if (need > seg.frame.payloadLen) throw new Error('duration values truncated');
        const payload = await this.readPayload(seg);
        if (crc32Buffer(payload) >>> 0 !== (seg.entry.pageCrc32 >>> 0)) {
          throw new Error('page CRC-32 mismatch against catalog');
        }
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
    returned.sort((a, b) => a - b);

    return {
      totalRows,
      segments,
      skippedRows,
      returned,
      serviceStatus,
      durationStatus,
      serviceNames,
      durations,
      poisoned,
    };
  }

  async query(service: string, minDurationMs: number): Promise<QueryResult> {
    const c = await this.classify(service, minDurationMs);
    const { totalRows, segments, returned, poisoned } = c;

    // ---- Column 2: diagnostics, streamed, only returned rows ---------------
    const rows: QueryRow[] = new Array(returned.length);
    const diagState = new Uint8Array(totalRows); // 0 unknown, 1 readable, 3 unreadable
    const diagBytes = new Map<number, Buffer>();
    const smallBuf = Buffer.allocUnsafe(STREAM_CHUNK);

    for (const seg of segments[COLUMN_DIAG]) {
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;
      const end = base + n;
      const wanted = returned.filter((r) => r >= base && r < end);
      if (!seg.ok) {
        poisoned.push({
          columnId: seg.entry.columnId,
          firstRow: seg.entry.firstRow,
          rowCount: seg.entry.rowCount,
          reason: seg.faultReason ?? 'catalog validation failed',
        });
        for (const r of wanted) diagState[r] = 3;
        continue;
      }
      try {
        if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
        if (wanted.length > 0) {
          // Small pages still go through the same streaming/Crc path so that
          // every byte of every page is validated exactly once.
          const extracted = await this.streamBlobPage(seg, wanted, smallBuf);
          for (const [r, value] of extracted) {
            diagBytes.set(r, value);
            diagState[r] = 1;
          }
        } else {
          // No returned row here: still verify the whole page cheaply.
          await this.verifyPageOnly(seg, smallBuf);
        }
      } catch (err) {
        poisoned.push({
          columnId: seg.entry.columnId,
          firstRow: seg.entry.firstRow,
          rowCount: seg.entry.rowCount,
          reason: (err as Error).message,
        });
        for (const r of wanted) diagState[r] = 3;
      }
    }

    for (let k = 0; k < returned.length; k++) {
      const r = returned[k];
      const svc = c.serviceStatus[r];
      const dur = c.durationStatus[r];
      const cls: RowClass = svc === 1 && dur === 1 ? 'hit' : 'review';
      rows[k] = {
        row: r,
        class: cls,
        serviceName: svc === 1 || svc === 2 ? (c.serviceNames.get(r) ?? null) : null,
        durationMs: dur === 1 || dur === 2 ? (c.durations.get(r) ?? null) : null,
        diag:
          diagState[r] === 1
            ? { bytes: diagBytes.get(r) ?? EMPTY_BUF, readable: true }
            : { bytes: EMPTY_BUF, readable: false },
      };
    }

    return {
      service,
      minDurationMs,
      totalRows,
      rows,
      skippedRows: c.skippedRows,
      poisonedPages: dedupPoisoned(poisoned),
    };
  }

  /** JSON fragment for a row's scalar fields, ending right before `"diag":`. */
  private rowPrefixJson(r: number, c: Classification): string {
    const svc = c.serviceStatus[r];
    const dur = c.durationStatus[r];
    const cls: RowClass = svc === 1 && dur === 1 ? 'hit' : 'review';
    const serviceName = svc === 1 || svc === 2 ? JSON.stringify(c.serviceNames.get(r) ?? null) : 'null';
    const durationMs = dur === 1 || dur === 2 ? JSON.stringify(c.durations.get(r) ?? null) : 'null';
    return (
      `{"row":${r},"class":"${cls}","serviceName":${serviceName},` +
      `"durationMs":${durationMs},"diag":`
    );
  }

  /**
   * Streaming equivalent of `query()`: emits the exact same JSON document
   * through `emit` without building the whole result or base64 string in
   * memory. A diagnostic value of hundreds of MiB is base64-encoded from
   * 1 MiB windows directly into the sink.
   *
   * Page faults are fully detected (catalog cross-check, offset validation
   * and the whole-payload CRC sweep) BEFORE any row of a faulty segment is
   * emitted, so a replaced/corrupt page yields well-formed JSON with every
   * returned row of that segment marked `diag.readable:false`.
   */
  async queryJsonStream(
    service: string,
    minDurationMs: number,
    emit: JsonChunkSink,
  ): Promise<JsonStreamStats> {
    const c = await this.classify(service, minDurationMs);
    const { totalRows, returned } = c;
    const chunk = Buffer.allocUnsafe(STREAM_CHUNK);

    // Map every covered row to its diag segment index. Segments are sorted and
    // cover disjoint row ranges in every supported archive.
    const segIndexOfRow = new Int32Array(totalRows).fill(-1);
    c.segments[COLUMN_DIAG].forEach((seg, idx) => {
      for (let r = seg.entry.firstRow; r < seg.entry.firstRow + seg.frame.rowCount; r++) {
        if (r >= 0 && r < totalRows) segIndexOfRow[r] = idx;
      }
    });

    // Report every catalog-failed diag segment even if this query returns no
    // row inside it (parity with the materialized query path). The group
    // branch below adds the same entry again; dedup at the tail collapses it.
    for (const seg of c.segments[COLUMN_DIAG]) {
      if (!seg.ok) {
        c.poisoned.push({
          columnId: seg.entry.columnId,
          firstRow: seg.entry.firstRow,
          rowCount: seg.entry.rowCount,
          reason: seg.faultReason ?? 'catalog validation failed',
        });
      }
    }

    // Key order mirrors QueryResult / resultToJson exactly so the streaming
    // document is a byte-for-byte drop-in replacement for the buffered one
    // (rows precede skippedRows in the implemented wire format).
    await emit(
      `{"service":${JSON.stringify(service)},"minDurationMs":${minDurationMs},` +
        `"totalRows":${totalRows},"rows":[`,
    );

    let emittedRows = 0;
    const beginRow = async (r: number): Promise<void> => {
      if (emittedRows > 0) await emit(',');
      emittedRows++;
      await emit(this.rowPrefixJson(r, c));
    };
    const addFault = (seg: Segment, reason?: string): void => {
      c.poisoned.push({
        columnId: seg.entry.columnId,
        firstRow: seg.entry.firstRow,
        rowCount: seg.entry.rowCount,
        reason: reason ?? seg.faultReason ?? 'catalog validation failed',
      });
    };
    const emitUnreadableRow = async (r: number): Promise<void> => {
      await beginRow(r);
      await emit('{"readable":false}}');
    };

    let k = 0;
    const processedSegs = new Set<number>();
    while (k < returned.length) {
      const r0 = returned[k];
      const si = segIndexOfRow[r0];
      let j = k + 1;
      while (j < returned.length && segIndexOfRow[returned[j]] === si) j++;
      const group = returned.slice(k, j);

      if (si === -1) {
        // No diag page covers this row: same semantics as the materialized query.
        for (const r of group) await emitUnreadableRow(r);
      } else {
        processedSegs.add(si);
        const seg = c.segments[COLUMN_DIAG][si];
        if (!seg.ok) {
          addFault(seg);
          for (const r of group) await emitUnreadableRow(r);
        } else {
          // Preparation performs ALL failure detection before any row output.
          let plan: DiagGroupPlan;
          try {
            plan = await this.prepareDiagGroup(seg, group, chunk);
          } catch (err) {
            addFault(seg, (err as Error).message);
            for (const r of group) await emitUnreadableRow(r);
            k = j;
            continue;
          }
          await this.emitDiagGroupPlan(seg, plan, chunk, emit, beginRow);
        }
      }
      k = j;
    }

    // Diag pages that contain no returned row are still fully checksummed, so
    // a silent page fault is reported just like in the materialized query.
    for (let idx = 0; idx < c.segments[COLUMN_DIAG].length; idx++) {
      if (processedSegs.has(idx)) continue;
      const seg = c.segments[COLUMN_DIAG][idx];
      if (!seg.ok) continue; // already pre-registered above
      try {
        if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
        await this.verifyPageOnly(seg, chunk);
      } catch (err) {
        addFault(seg, (err as Error).message);
      }
    }

    const poisonedPages = dedupPoisoned(c.poisoned);
    await emit(`],"skippedRows":${c.skippedRows},"poisonedPages":${JSON.stringify(poisonedPages)}}`);
    return {
      service,
      minDurationMs,
      totalRows,
      skippedRows: c.skippedRows,
      returnedRows: emittedRows,
      poisonedPages,
    };
  }

  /**
   * Validate one diag segment for a group of returned rows and choose how to
   * emit it. Small total wanted bytes are extracted once with the checked
   * streaming reader (CRC gated inside). A giant group gets a full
   * verification sweep now; its bytes are streamed to base64 afterwards.
   */
  private async prepareDiagGroup(
    seg: Segment,
    rows: number[],
    chunk: Buffer,
  ): Promise<DiagGroupPlan> {
    if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
    const n = seg.frame.rowCount;
    const offsetsBytes = 4 * (n + 1);
    if (offsetsBytes > seg.frame.payloadLen) throw new Error('blob page offset table truncated');
    const offsets = await this.readAt(offsetsBytes, seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
    const valuesLen = seg.frame.payloadLen - offsetsBytes;

    let prev = 0;
    for (let i = 0; i <= n; i++) {
      const v = offsets.readUInt32LE(i * 4);
      if (v < prev || v > valuesLen) {
        throw new Error('blob value boundary exceeds page bounds or offsets not monotonic');
      }
      prev = v;
    }
    if (prev !== valuesLen) throw new Error('blob offset table end does not match page value boundary');

    const intervals: RowInterval[] = rows.map((r) => {
      const local = r - seg.entry.firstRow;
      const start = offsets.readUInt32LE(local * 4);
      const end = offsets.readUInt32LE((local + 1) * 4);
      if (start > end || end > valuesLen) throw new Error('blob value range outside page');
      return { r, local, start, end, len: end - start };
    });
    const wantedBytes = intervals.reduce((sum, iv) => sum + iv.len, 0);

    if (wantedBytes <= BUFFERED_DIAG_LIMIT) {
      const values = await this.streamBlobPage(seg, rows, chunk);
      return { kind: 'buffered', intervals, values };
    }

    // Giant group: verify the entire payload (offsets + values) against the
    // trusted catalog CRC before emitting a single response byte.
    await this.verifyPageOnly(seg, chunk);
    return { kind: 'stream', intervals };
  }

  /** Emit the readable diag rows of a prepared group as JSON fragments. */
  private async emitDiagGroupPlan(
    seg: Segment,
    plan: DiagGroupPlan,
    chunk: Buffer,
    emit: JsonChunkSink,
    beginRow: (r: number) => Promise<void>,
  ): Promise<void> {
    if (plan.kind === 'buffered') {
      for (const iv of plan.intervals) {
        const value = plan.values.get(iv.r) ?? EMPTY_BUF;
        await beginRow(iv.r);
        await emit('{"readable":true,"dataBase64":"');
        if (value.length > 0) {
          const encoder = new RollingBase64(emit);
          await encoder.push(value);
          await encoder.finish();
        }
        await emit('"}}');
      }
      return;
    }

    // Streaming giant values: sweep the value region in 1 MiB windows and
    // feed each copied range through a per-row rolling base64 encoder.
    const valuesLen = seg.frame.payloadLen - 4 * (seg.frame.rowCount + 1);
    const valuesBase = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE + 4 * (seg.frame.rowCount + 1));
    let winStart = 0;
    let winLen = 0;
    let consumed = 0;
    const ensureWindow = async (): Promise<void> => {
      if (consumed >= valuesLen) return;
      const want = Math.min(STREAM_CHUNK, valuesLen - consumed);
      const res = await this.fh.read(chunk, 0, want, valuesBase + BigInt(consumed));
      if (res.bytesRead !== want) throw new Error('blob value region truncated');
      winStart = consumed;
      winLen = want;
      consumed += want;
    };

    for (const iv of plan.intervals) {
      const { start, end } = iv;
      await beginRow(iv.r);
      await emit('{"readable":true,"dataBase64":"');
      if (end > start) {
        const encoder = new RollingBase64(emit);
        while (!(start >= winStart && start < winStart + winLen)) {
          if (consumed >= valuesLen) throw new Error('internal: window advanced past value region');
          await ensureWindow();
        }
        if (end <= winStart + winLen) {
          await encoder.push(chunk.subarray(start - winStart, end - winStart));
        } else {
          for (;;) {
            const windowEnd = winStart + winLen;
            const copyStart = Math.max(start, winStart);
            const copyEnd = Math.min(end, windowEnd);
            if (copyEnd > copyStart) {
              await encoder.push(chunk.subarray(copyStart - winStart, copyEnd - winStart));
            }
            if (consumed >= end) break;
            await ensureWindow();
          }
        }
        await encoder.finish();
      }
      await emit('"}}');
    }
  }

  /** Checksum an entire page payload without retaining any of its bytes. */
  private async verifyPageOnly(seg: Segment, chunk: Buffer): Promise<void> {
    let remaining = seg.frame.payloadLen;
    let offset = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE);
    let crc = CRC_INIT;
    while (remaining > 0) {
      const want = Math.min(chunk.length, remaining);
      const res = await this.fh.read(chunk, 0, want, offset);
      if (res.bytesRead !== want) throw new Error('page truncated');
      crc = crc32Update(crc, chunk.subarray(0, want));
      remaining -= want;
      offset += BigInt(want);
    }
    if ((crc >>> 0) !== (seg.entry.pageCrc32 >>> 0)) {
      throw new Error('page CRC-32 mismatch against catalog');
    }
  }
}
