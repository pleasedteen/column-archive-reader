/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page:
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - A page is streamed in fixed-size chunks; CRC-32 is updated incrementally.
 *  - For blob pages only the rows the current query needs are copied out,
 *    and only the rows that survive service/duration filtering are kept.
 *  - A single reusable chunk buffer is shared by every page in a query.
 *
 * Two output drivers share one query plan:
 *  - `query()`            materializes every row (small archives / selftest);
 *  - `streamQueryJson()`  emits the whole JSON answer through a back-pressured
 *                         sink, base64-encoding diagnostic bytes in 1 MiB
 *                         windows so a single 224 MiB diagnostic never lands
 *                         in memory as a whole.
 *
 * Trust rule: the catalog is the only source of truth. A page whose frame
 * header carries a payload CRC-32 that disagrees with the catalog entry is a
 * foreign page (e.g. a same-position page mixed in from another archive that
 * is perfectly self-consistent on its own) and poisons the whole segment,
 * even though every check internal to that frame would pass.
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

/** Back-pressured byte sink used by the streaming JSON driver. */
export interface StreamSink {
  write(chunk: string | Buffer): Promise<void>;
}

interface Segment {
  entry: CatalogEntry;
  frame: FrameHeader;
  ok: boolean;
  faultReason?: string;
}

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

const STREAM_CHUNK = 1 * 1024 * 1024;
/**
 * Base64 is flushed to the sink in this many bytes rather than as a whole
 * 1.33 MiB chunk. Keeping each pending write small bounds the bytes that can
 * accumulate inside the HTTP/socket layer while a slow client applies
 * back-pressure, which is what keeps the long-running service's RSS down.
 */
const SINK_WRITE = 16 * 1024;
const EMPTY_BUF = Buffer.alloc(0);

/**
 * Streaming base64 encoder. At most two raw bytes are carried between feeds,
 * so a 224 MiB value is encoded window by window without being assembled.
 */
class Base64Writer {
  private static readonly ALPHABET =
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
  // One STREAM_CHUNK of input (plus at most two carried bytes) produces at most
  // this many base64 chars; the buffer is sized so a full feed never leaves a
  // partially filled quad that a later feed could overwrite.
  private static readonly OUT_CAPACITY = 4 * Math.ceil((STREAM_CHUNK + 2) / 3);
  private readonly carry: number[] = [];
  private readonly out: Buffer;
  private outPos = 0;

  constructor(private readonly sink: StreamSink) {
    this.out = Buffer.allocUnsafe(Base64Writer.OUT_CAPACITY);
  }

  private async emit(): Promise<void> {
    // Hand bytes to the sink in small, copied slices: the sink consumes
    // asynchronously while this buffer keeps being refilled in place, and
    // small writes limit in-flight buffering behind a slow HTTP client.
    let pos = 0;
    while (pos < this.outPos) {
      const take = Math.min(SINK_WRITE, this.outPos - pos);
      await this.sink.write(Buffer.from(this.out.subarray(pos, pos + take)));
      pos += take;
    }
    this.outPos = 0;
  }

  /** Start a fresh independent value: no bytes may leak across rows. */
  reset(): void {
    this.carry.length = 0;
    this.outPos = 0;
  }

  async feed(buf: Buffer): Promise<void> {
    let inPos = 0;
    const out = this.out;
    const putQuad = async (a: number, b: number, c: number): Promise<void> => {
      // Make room BEFORE writing so a quad can never run past the buffer.
      if (this.outPos + 4 > out.length) await this.emit();
      out[this.outPos++] = Base64Writer.ALPHABET.charCodeAt(a >> 2);
      out[this.outPos++] = Base64Writer.ALPHABET.charCodeAt(((a & 3) << 4) | (b >> 4));
      out[this.outPos++] = Base64Writer.ALPHABET.charCodeAt(((b & 15) << 2) | (c >> 6));
      out[this.outPos++] = Base64Writer.ALPHABET.charCodeAt(c & 63);
    };
    // Drain bytes left over from the previous feed first.
    while (this.carry.length > 0 && inPos < buf.length) {
      this.carry.push(buf[inPos++]);
      if (this.carry.length === 3) {
        const [a, b, c] = this.carry;
        await putQuad(a, b, c);
        this.carry.length = 0;
      }
    }
    const limit = buf.length - 2;
    while (inPos < limit) {
      const a = buf[inPos++];
      const b = buf[inPos++];
      const c = buf[inPos++];
      await putQuad(a, b, c);
    }
    while (inPos < buf.length) this.carry.push(buf[inPos++]);
  }

  async flush(): Promise<void> {
    // Complete quads in the main buffer must leave BEFORE the trailing
    // partial group, otherwise the base64 order would be scrambled.
    await this.emit();
    if (this.carry.length > 0) {
      const [a, b, c] = [this.carry[0] ?? 0, this.carry[1] ?? 0, this.carry[2] ?? 0];
      const tail =
        Base64Writer.ALPHABET[a >> 2] +
        Base64Writer.ALPHABET[((a & 3) << 4) | (b >> 4)] +
        (this.carry.length >= 2 ? Base64Writer.ALPHABET[(b & 15) << 2] : '=') +
        (this.carry.length >= 3 ? Base64Writer.ALPHABET[c & 63] : '=');
      this.carry.length = 0;
      await this.sink.write(tail);
    }
  }
}

/** Structured, order-preserving JSON writer that never buffers a whole answer. */
class JsonStreamWriter {
  private readonly b64: Base64Writer;
  constructor(private readonly sink: StreamSink) {
    this.b64 = new Base64Writer(sink);
  }
  raw(text: string): Promise<void> {
    return this.sink.write(text);
  }
  jsonString(value: string): Promise<void> {
    return this.sink.write(JSON.stringify(value));
  }
  feedBase64(buf: Buffer): Promise<void> {
    return this.b64.feed(buf);
  }
  resetBase64(): void {
    this.b64.reset();
  }
  flushBase64(): Promise<void> {
    return this.b64.flush();
  }
}

interface QueryPlan {
  totalRows: number;
  segments: Segment[][];
  returned: number[];
  skippedRows: number;
  serviceStatus: Uint8Array; // 0 unknown, 1 match, 2 no-match, 3 unreadable
  durationStatus: Uint8Array; // 0 unknown, 1 ge threshold, 2 below, 3 unreadable
  serviceNames: Map<number, string>;
  durations: Map<number, number>;
  faults: PageFault[];
  /** Diag segment index covering each row, or -1 when the catalog has a gap. */
  diagSegmentOf: Int32Array;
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
        // The trusted catalog pins the payload CRC. A self-consistent frame
        // from another archive fails exactly here and poisons the segment.
        if ((frame.frameCrc32 >>> 0) !== (entry.pageCrc32 >>> 0)) {
          throw new Error('frame payload CRC-32 does not match the trusted catalog entry');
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
   * Throws (page fault) on any CRC/boundary/truncation problem.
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
    const { offsets, valuesLen, valuesBase } = await this.readBlobOffsets(seg, n);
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
    if ((crc >>> 0) !== (seg.entry.pageCrc32 >>> 0)) throw new Error('page CRC-32 mismatch');
    return out;
  }

  /** Small-pages path: read the full payload (still bounded, pages are small). */
  private async readPayload(seg: Segment): Promise<Buffer> {
    return this.readAt(seg.frame.payloadLen, seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
  }

  /** Read and validate a blob page's offset table; locate its value region. */
  private async readBlobOffsets(
    seg: Segment,
    n: number,
  ): Promise<{ offsets: Buffer; valuesLen: number; valuesBase: bigint }> {
    const offsetsBytes = 4 * (n + 1);
    if (offsetsBytes > seg.frame.payloadLen) throw new Error('blob page offset table truncated');
    const offsets = await this.readAt(
      offsetsBytes,
      seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE),
    );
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
    return { offsets, valuesLen, valuesBase };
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
   * Phase one of a query: resolve the small service/duration columns and decide
   * hit / review / skip for every row. Diagnostic pages are not touched here.
   */
  private async planQuery(service: string, minDurationMs: number): Promise<QueryPlan> {
    const { totalRows, segments } = await this.loadCatalog();
    const faults: PageFault[] = [];
    const addFault = (seg: Segment, reason: string): void => {
      faults.push({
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
        if ((crc32Buffer(payload) >>> 0) !== (seg.entry.pageCrc32 >>> 0)) {
          throw new Error('page CRC-32 mismatch');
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
        addFault(seg, seg.faultReason ?? 'catalog validation failed');
        for (let r = base; r < base + n; r++) if (serviceStatus[r] !== 2) durationStatus[r] = 3;
        continue;
      }
      try {
        if (seg.frame.codec !== CODEC_INT64_TABLE) throw new Error('duration page has wrong codec');
        const need = 8 * n;
        if (need > seg.frame.payloadLen) throw new Error('duration values truncated');
        const payload = await this.readPayload(seg);
        if ((crc32Buffer(payload) >>> 0) !== (seg.entry.pageCrc32 >>> 0)) {
          throw new Error('page CRC-32 mismatch');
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

    // Map every row to the diagnostic segment covering it (catalog order).
    const diagSegmentOf = new Int32Array(totalRows).fill(-1);
    segments[COLUMN_DIAG].forEach((seg, idx) => {
      const end = seg.entry.firstRow + seg.entry.rowCount;
      for (let r = seg.entry.firstRow; r < end; r++) diagSegmentOf[r] = idx;
    });

    return {
      totalRows,
      segments,
      returned,
      skippedRows,
      serviceStatus,
      durationStatus,
      serviceNames,
      durations,
      faults,
      diagSegmentOf,
    };
  }

  private static classify(plan: QueryPlan, r: number): RowClass {
    return plan.serviceStatus[r] === 1 && plan.durationStatus[r] === 1 ? 'hit' : 'review';
  }

  private static serviceNameOf(plan: QueryPlan, r: number): string | null {
    const svc = plan.serviceStatus[r];
    return svc === 1 || svc === 2 ? (plan.serviceNames.get(r) ?? null) : null;
  }

  private static durationOf(plan: QueryPlan, r: number): number | null {
    const dur = plan.durationStatus[r];
    return dur === 1 || dur === 2 ? (plan.durations.get(r) ?? null) : null;
  }

  /** Materialized query used on small archives; mirrors the streaming answer. */
  async query(service: string, minDurationMs: number): Promise<QueryResult> {
    const plan = await this.planQuery(service, minDurationMs);
    const chunk = Buffer.allocUnsafe(STREAM_CHUNK);
    const diagState = new Uint8Array(plan.totalRows); // 0 unknown, 1 readable, 3 unreadable
    const diagBytes = new Map<number, Buffer>();

    for (const seg of plan.segments[COLUMN_DIAG]) {
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;
      const end = base + n;
      const wanted = plan.returned.filter((r) => r >= base && r < end);
      if (!seg.ok) {
        plan.faults.push({
          columnId: seg.entry.columnId,
          firstRow: base,
          rowCount: n,
          reason: seg.faultReason ?? 'catalog validation failed',
        });
        for (const r of wanted) diagState[r] = 3;
        continue;
      }
      try {
        if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
        if (wanted.length > 0) {
          const extracted = await this.streamBlobPage(seg, wanted, chunk);
          for (const [r, value] of extracted) {
            diagBytes.set(r, value);
            diagState[r] = 1;
          }
        } else {
          // No returned row here: still verify the whole page cheaply.
          await this.verifyPageOnly(seg, chunk);
        }
      } catch (err) {
        plan.faults.push({
          columnId: seg.entry.columnId,
          firstRow: base,
          rowCount: n,
          reason: (err as Error).message,
        });
        for (const r of wanted) diagState[r] = 3;
      }
    }

    const rows: QueryRow[] = new Array(plan.returned.length);
    for (let k = 0; k < plan.returned.length; k++) {
      const r = plan.returned[k];
      rows[k] = {
        row: r,
        class: ArchiveReader.classify(plan, r),
        serviceName: ArchiveReader.serviceNameOf(plan, r),
        durationMs: ArchiveReader.durationOf(plan, r),
        diag:
          diagState[r] === 1
            ? { bytes: diagBytes.get(r) ?? EMPTY_BUF, readable: true }
            : { bytes: EMPTY_BUF, readable: false },
      };
    }

    return {
      service,
      minDurationMs,
      totalRows: plan.totalRows,
      rows,
      skippedRows: plan.skippedRows,
      poisonedPages: ArchiveReader.dedupFaults(plan.faults),
    };
  }

  /**
   * Streaming query: the full JSON answer is emitted through `sink` in original
   * row order. A diagnostic value is checksummed first (whole-page pass) and
   * only then re-read in 1 MiB windows straight into base64, so even a single
   * 224 MiB value never coexists as raw bytes and base64 text in memory.
   */
  async streamQueryJson(
    service: string,
    minDurationMs: number,
    sink: StreamSink,
  ): Promise<void> {
    const plan = await this.planQuery(service, minDurationMs);
    const w = new JsonStreamWriter(sink);
    const chunk = Buffer.allocUnsafe(STREAM_CHUNK);

    await w.raw('{"service":');
    await w.jsonString(service);
    await w.raw(`,"minDurationMs":${minDurationMs},"totalRows":${plan.totalRows},"skippedRows":${plan.skippedRows},"rows":[`);

    // Group returned rows per diagnostic segment while preserving global order.
    const wantedBySeg: number[][] = plan.segments[COLUMN_DIAG].map(() => []);
    const uncovered: number[] = [];
    for (const r of plan.returned) {
      const idx = plan.diagSegmentOf[r];
      if (idx < 0) uncovered.push(r);
      else wantedBySeg[idx].push(r);
    }

    let rowEmitted = 0;
    const comma = async (): Promise<void> => {
      if (rowEmitted > 0) await w.raw(',');
    };

    const emitRowHeader = async (r: number): Promise<void> => {
      await comma();
      rowEmitted++;
      await w.raw(
        `{"row":${r},"class":${JSON.stringify(ArchiveReader.classify(plan, r))},"serviceName":${JSON.stringify(
          ArchiveReader.serviceNameOf(plan, r),
        )},"durationMs":${String(ArchiveReader.durationOf(plan, r))},"diag":`,
      );
    };

    for (let segIdx = 0; segIdx < plan.segments[COLUMN_DIAG].length; segIdx++) {
      const seg = plan.segments[COLUMN_DIAG][segIdx];
      const wanted = wantedBySeg[segIdx];
      if (wanted.length === 0) continue;
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;

      let readable = seg.ok;
      if (seg.ok) {
        try {
          if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
          await this.verifyPageOnly(seg, chunk);
        } catch (err) {
          readable = false;
          plan.faults.push({
            columnId: seg.entry.columnId,
            firstRow: base,
            rowCount: n,
            reason: (err as Error).message,
          });
        }
      } else {
        plan.faults.push({
          columnId: seg.entry.columnId,
          firstRow: base,
          rowCount: n,
          reason: seg.faultReason ?? 'catalog validation failed',
        });
      }

      if (!readable) {
        for (const r of wanted) {
          await emitRowHeader(r);
          await w.raw('{"readable":false}}');
        }
        continue;
      }

      const { offsets, valuesLen, valuesBase } = await this.readBlobOffsets(seg, n);
      for (const r of wanted) {
        const local = r - base;
        const start = offsets.readUInt32LE(local * 4);
        const end = offsets.readUInt32LE((local + 1) * 4);
        if (start > end || end > valuesLen) throw new Error('blob value range outside page');
        await emitRowHeader(r);
        await w.raw('{"readable":true,"dataBase64":"');
        // Each value is an independent base64 stream; reset encoder state so
        // bytes from the previous row can never bleed into this one. Sparse,
        // forward-only re-read of just this value; zero-length rows need no
        // I/O and serialize as an empty base64 string.
        w.resetBase64();
        let pos = start;
        while (pos < end) {
          const take = Math.min(STREAM_CHUNK, end - pos);
          const res = await this.fh.read(chunk, 0, take, valuesBase + BigInt(pos));
          if (res.bytesRead !== take) throw new Error('blob value region truncated');
          await w.feedBase64(chunk.subarray(0, take));
          pos += take;
        }
        await w.flushBase64();
        await w.raw('"}}'); // close diag object, then the row object
      }
    }

    // Rows whose row range no catalog diag segment covers stay undecidable.
    for (const r of uncovered) {
      await emitRowHeader(r);
      await w.raw('{"readable":false}}');
    }

    const poisoned = ArchiveReader.dedupFaults(plan.faults);
    await w.raw('],"poisonedPages":[');
    for (let i = 0; i < poisoned.length; i++) {
      const p = poisoned[i];
      if (i > 0) await w.raw(',');
      await w.raw(
        `{"columnId":${p.columnId},"firstRow":${p.firstRow},"rowCount":${p.rowCount},"reason":${JSON.stringify(
          p.reason,
        )}}`,
      );
    }
    await w.raw(']}');
  }

  private static dedupFaults(faults: PageFault[]): PageFault[] {
    const seen = new Set<string>();
    return faults.filter((p) => {
      const key = `${p.columnId}:${p.firstRow}:${p.rowCount}`;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  }

  /** Checksum an unneeded page without retaining any of its bytes. */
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
    if ((crc >>> 0) !== (seg.entry.pageCrc32 >>> 0)) throw new Error('page CRC-32 mismatch');
  }
}
