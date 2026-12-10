/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page:
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - A page is streamed in fixed-size chunks; CRC-32 and the per-page
 *    SHA-256 (catalog-authenticated) are updated incrementally.
 *  - For blob pages only the rows the current query needs are copied out,
 *    and only the rows that survive service/duration filtering are kept.
 *  - A single reusable chunk buffer is shared by every page in a query.
 *
 * Batch confirmation: the reader is opened with the 32-byte credential that
 * operations keeps separately. Before any row is released, the file header
 * and catalog frame must hash to exactly that credential; otherwise the
 * query fails closed with a BatchConfirmationError (client gets a failure
 * receipt and zero rows). Once the catalog is confirmed, its per-page
 * SHA-256 entries authenticate each page, so a swapped page — even one
 * forged to keep the original length and CRC-32 — poisons only the column
 * segment it covers.
 */
import { createHash, type Hash } from 'node:crypto';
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
import { BatchConfirmationError, computeBatchCredential, confirmBatch } from './credential';

export { BatchConfirmationError } from './credential';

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
const EMPTY_BUF = Buffer.alloc(0);
/** Catalogs are tiny; anything bigger means the header was tampered with. */
const MAX_CATALOG_BYTES = 64 * 1024 * 1024;

export class ArchiveReader {
  private constructor(
    private readonly fh: FileHandle,
    private readonly credential: Buffer,
  ) {}

  static async open(path: string, credential: Buffer): Promise<ArchiveReader> {
    const fh = await open(path, 'r');
    return new ArchiveReader(fh, credential);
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

  /**
   * Read the header, confirm the batch against the held credential, and
   * validate the (now trusted) catalog. Any failure to confirm the batch —
   * swapped package, edited catalog, tampered header — raises
   * BatchConfirmationError so the client gets a failure receipt and no rows.
   * Individual bad pages are reported as poisoned segments instead.
   */
  async loadCatalog(): Promise<{ totalRows: number; segments: Segment[][] }> {
    let headerBuf: Buffer;
    try {
      headerBuf = await this.readAt(HEADER_SIZE, 0n);
    } catch {
      throw new BatchConfirmationError('archive header is unreadable');
    }
    let header;
    try {
      header = decodeHeader(headerBuf);
    } catch (err) {
      throw new BatchConfirmationError(`archive header invalid: ${(err as Error).message}`);
    }
    if (header.dataStart !== BigInt(HEADER_SIZE)) {
      throw new BatchConfirmationError('unexpected data start; archive layout unsupported');
    }

    const catLen = Number(header.catalogLength);
    const fileSize = (await this.fh.stat()).size;
    if (
      !Number.isSafeInteger(catLen) ||
      catLen < FRAME_HEADER_SIZE + 4 ||
      catLen > MAX_CATALOG_BYTES ||
      header.catalogOffset < header.dataStart ||
      header.catalogOffset + header.catalogLength > BigInt(fileSize)
    ) {
      throw new BatchConfirmationError('catalog bounds are implausible; package cannot be confirmed');
    }

    let catFrame: Buffer;
    try {
      catFrame = await this.readAt(catLen, header.catalogOffset);
    } catch {
      throw new BatchConfirmationError('catalog frame is unreadable');
    }

    // The whole trust decision is this one comparison: header + catalog must
    // hash to the credential operations kept aside. Fail closed, no rows.
    confirmBatch(computeBatchCredential(headerBuf, catFrame), this.credential, 'header+catalog fingerprint');

    const catHdr = decodeFrameHeader(catFrame.subarray(0, FRAME_HEADER_SIZE));
    const catBody = catFrame.subarray(FRAME_HEADER_SIZE);
    if (catHdr.codec !== CODEC_CATALOG) {
      throw new BatchConfirmationError('catalog frame has wrong codec');
    }
    const crc = crc32Buffer(catBody);
    if (crc !== catHdr.frameCrc32 || crc !== header.catalogCrc32) {
      throw new BatchConfirmationError('catalog CRC mismatch; archive is not trustworthy');
    }
    if (catBody.length < 4) throw new BatchConfirmationError('catalog body truncated');
    const entryCount = catBody.readUInt32LE(0);
    if (catBody.length !== catalogBodyLength(entryCount)) {
      throw new BatchConfirmationError('catalog length mismatch');
    }
    const entries = decodeCatalogEntries(catBody.subarray(4), entryCount);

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
   * Final per-page authentication. CRC-32 catches random corruption; the
   * catalog-bound SHA-256 catches a swapped page even when its length and
   * CRC-32 were forged to match the original.
   */
  private static checkPageDigests(seg: Segment, crc: number, sha: Hash): void {
    if (crc !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
    if (!sha.digest().equals(seg.entry.pageSha256)) {
      throw new Error('page SHA-256 mismatch (page swapped or forged)');
    }
  }

  /**
   * Read a blob page and extract only `wantedRows`, streaming the value region.
   * Throws (page fault) on any CRC/SHA-256/boundary/truncation problem.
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
    const sha = createHash('sha256');
    crc = crc32Update(crc, offsets); // digests cover the whole payload, offsets included
    sha.update(offsets);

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
      const piece = chunk.subarray(0, want);
      crc = crc32Update(crc, piece);
      sha.update(piece);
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

    // Drain the remainder so every payload byte is authenticated exactly once.
    while (consumed < valuesLen) await ensureWindow();
    ArchiveReader.checkPageDigests(seg, crc, sha);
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
        ArchiveReader.checkPageDigests(seg, crc32Buffer(payload), createHash('sha256').update(payload));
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
        ArchiveReader.checkPageDigests(seg, crc32Buffer(payload), createHash('sha256').update(payload));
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
    const diagBytes = new Map<number, Buffer>();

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
            ? { bytes: diagBytes.get(r) ?? EMPTY_BUF, readable: true }
            : { bytes: EMPTY_BUF, readable: false },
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

  /** Authenticate an unneeded page without retaining any of its bytes. */
  private async verifyPageOnly(seg: Segment, chunk: Buffer): Promise<void> {
    let remaining = seg.frame.payloadLen;
    let offset = seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE);
    let crc = CRC_INIT;
    const sha = createHash('sha256');
    while (remaining > 0) {
      const want = Math.min(chunk.length, remaining);
      const res = await this.fh.read(chunk, 0, want, offset);
      if (res.bytesRead !== want) throw new Error('page truncated');
      const piece = chunk.subarray(0, want);
      crc = crc32Update(crc, piece);
      sha.update(piece);
      remaining -= want;
      offset += BigInt(want);
    }
    ArchiveReader.checkPageDigests(seg, crc, sha);
  }
}
