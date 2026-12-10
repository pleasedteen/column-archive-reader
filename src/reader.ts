/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page (and any single huge diagnostic):
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - A page is streamed in fixed-size chunks; CRC-32 is updated incrementally,
 *    so every byte of every page is validated without the page ever residing
 *    in memory as a whole.
 *  - Blob pages keep only the (small) offset table plus, for rows the current
 *    query returns, an on-disk byte-range reference (file offset + length).
 *    The diagnostic bytes themselves are never retained by a query.
 *  - Consumers read a referenced blob on demand through streamDiagBlob(),
 *    which yields bounded chunks; the JSON serializer turns those chunks
 *    straight into base64 on the wire, one chunk at a time.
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

/**
 * On-disk location of one readable diagnostic value. The bytes are only read
 * back on demand (see streamDiagBlob), so holding a reference costs O(1)
 * memory regardless of the blob's size.
 */
export interface DiagBlobRef {
  /** Absolute byte offset inside the archive file. */
  fileOffset: bigint;
  /** Value length in bytes (0 is a legal, readable zero-length value). */
  length: number;
}

export interface DiagValue {
  /** Present and populated only when readable is true. */
  ref: DiagBlobRef | null;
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

const STREAM_CHUNK = 256 * 1024;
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
   * Stream a whole blob page once, validating every payload byte with the
   * incremental CRC-32, and hand back O(1)-size byte-range references for the
   * rows in `wantedRows`. No value bytes are retained: even a 224 MiB page
   * only keeps its offset table plus the requested references.
   *
   * Because the full payload (offset table AND value region) is checksummed,
   * a single corrupted value byte — including one belonging to a skipped row —
   * fails the page CRC and the caller marks the entire column segment
   * unreadable, while later healthy pages keep working.
   */
  private async scanBlobPage(
    seg: Segment,
    wantedRows: ReadonlyArray<number>,
    chunk: Buffer,
  ): Promise<Map<number, DiagBlobRef>> {
    const n = seg.frame.rowCount;
    const offsetsBytes = 4 * (n + 1);
    if (offsetsBytes > seg.frame.payloadLen) throw new Error('blob page offset table truncated');
    const payloadBase = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE);
    const offsets = await this.readAt(offsetsBytes, payloadBase);
    const valuesLen = seg.frame.payloadLen - offsetsBytes;

    // Boundary validation: non-decreasing offsets ending at the value length.
    let prev = 0;
    for (let i = 0; i <= n; i++) {
      const v = offsets.readUInt32LE(i * 4);
      if (v < prev || v > valuesLen) {
        throw new Error('blob value boundary exceeds page bounds or offsets not monotonic');
      }
      prev = v;
    }
    if (prev !== valuesLen) throw new Error('blob offset table end does not match page value boundary');

    // Resolve the wanted rows to their value ranges before streaming.
    const base = seg.entry.firstRow;
    const wanted = wantedRows
      .map((r) => {
        const local = r - base;
        if (local < 0 || local >= n) throw new Error('internal: wanted row outside page segment');
        const start = offsets.readUInt32LE(local * 4);
        const end = offsets.readUInt32LE((local + 1) * 4);
        if (start > end || end > valuesLen) throw new Error('blob value range outside page');
        return { row: r, start, end };
      })
      .sort((a, b) => a.start - b.start);

    const refs = new Map<number, DiagBlobRef>();
    const valuesBase = payloadBase + BigInt(offsetsBytes);

    // Single linear pass over the value region. Every chunk feeds the CRC
    // exactly once; wanted ranges are captured as references as we pass them.
    // A value (or even a zero-length one) may start exactly on a chunk
    // boundary or span several chunks, so advances are driven by `start` and
    // references are only emitted once the whole range has streamed by.
    let crc = CRC_INIT;
    crc = crc32Update(crc, offsets); // CRC covers the whole payload, offsets included
    let consumed = 0; // bytes of the value region checksummed so far
    let wi = 0; // next wanted range to resolve

    while (wi < wanted.length || consumed < valuesLen) {
      if (consumed < valuesLen) {
        const want = Math.min(chunk.length, valuesLen - consumed);
        const res = await this.fh.read(chunk, 0, want, valuesBase + BigInt(consumed));
        if (res.bytesRead !== want) throw new Error('blob value region truncated');
        crc = crc32Update(crc, chunk.subarray(0, want));
        consumed += want;
      }
      // Emit references whose entire range (end is exclusive) is now consumed.
      while (wi < wanted.length && wanted[wi].end <= consumed) {
        const w = wanted[wi];
        if (w.start > consumed) throw new Error('internal: blob range outside streamed region');
        refs.set(w.row, { fileOffset: valuesBase + BigInt(w.start), length: w.end - w.start });
        wi++;
      }
    }
    if (wi !== wanted.length) throw new Error('internal: not all wanted blobs were resolved');
    if (crc !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
    return refs;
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

    // ---- Column 2: diagnostics, streamed; only byte-range refs are kept ----
    const rows: QueryRow[] = new Array(returned.length);
    const diagState = new Uint8Array(totalRows); // 0 unknown, 1 readable, 3 unreadable
    const diagRefs = new Map<number, DiagBlobRef>();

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
        if (wanted.length > 0) {
          // Small and huge pages take the same streaming path: every byte is
          // CRC-validated once and only on-disk references are retained.
          const refs = await this.scanBlobPage(seg, wanted, smallBuf);
          for (const [r, ref] of refs) {
            diagRefs.set(r, ref);
            diagState[r] = 1;
          }
        } else {
          // No returned row here: still verify the whole page cheaply.
          await this.verifyPageOnly(seg, smallBuf);
        }
      } catch (err) {
        // A fault anywhere on the page (even a flipped byte on the last,
        // skipped row) poisons the diagnostics of every row it covers.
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
            ? { ref: diagRefs.get(r) ?? { fileOffset: 0n, length: 0 }, readable: true }
            : { ref: null, readable: false },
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
    if (crc !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
  }

  /**
   * Read back one referenced diagnostic value as bounded chunks. Each yielded
   * buffer is at most `chunkBytes` (default 1 MiB) and is valid only until the
   * next iteration, so callers must consume/copy it immediately.
   */
  async *streamDiagBlob(
    ref: DiagBlobRef,
    chunkBytes: number = STREAM_CHUNK,
  ): AsyncGenerator<Buffer, void, void> {
    let remaining = ref.length;
    let offset = ref.fileOffset;
    while (remaining > 0) {
      const want = Math.min(chunkBytes, remaining);
      const buf = Buffer.allocUnsafe(want);
      const res = await this.fh.read(buf, 0, want, offset);
      if (res.bytesRead !== want) throw new Error(`short read for diagnostic blob at ${offset}`);
      yield buf;
      remaining -= want;
      offset += BigInt(want);
    }
  }

  /** Convenience: materialize a whole referenced value (used by tests/clients). */
  async readDiagAll(ref: DiagBlobRef): Promise<Buffer> {
    if (ref.length === 0) return EMPTY_BUF;
    const out = Buffer.allocUnsafe(ref.length);
    let filled = 0;
    for await (const part of this.streamDiagBlob(ref)) {
      part.copy(out, filled);
      filled += part.length;
    }
    if (filled !== ref.length) throw new Error('internal: short diagnostic materialization');
    return out;
  }
}
