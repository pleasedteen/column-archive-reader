/**
 * Bounded-memory LCAR reader.
 *
 * Memory strategy for the 224 MiB page / 192 MiB attachment scenario:
 *  - Only the 64-byte file header and the small catalog are read fully.
 *  - A page is streamed in fixed-size chunks; CRC-32 is updated incrementally.
 *  - For ordinary `/query` diagnostics only the rows that survive
 *    service/duration filtering are extracted and kept.
 *  - For ZIP attachment queries (`queryAttachments`) no diagnostic value is
 *    retained: blob offset tables + ZIP central directories are read at
 *    positions, named stored members are CRC-checked through a reusable 1 MiB
 *    buffer, and the 192 MiB member is delivered by the HTTP layer via
 *    `pipeAttachment` straight from the file.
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
import {
  crc32ZipMember,
  findZipMember,
  inspectZip,
  ZIP_METHOD_STORED,
  type ZipRandomSource,
} from './zip';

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

/**
 * Per-row status of one named attachment inside the row's ZIP diagnostic:
 *  - present:   package parsed, member exists and its CRC verified (size>0),
 *  - empty:     member exists but is zero-length (still readable),
 *  - missing:   package readable but no member with the requested name,
 *  - unreadable: LCAR page fault, truncated/corrupt ZIP or bad member CRC;
 *               the `reason` field carries the detail.
 */
export type AttachmentStatus = 'present' | 'empty' | 'missing' | 'unreadable';

export interface AttachmentInfo {
  status: AttachmentStatus;
  name: string;
  /** Member uncompressed size for present/empty (and known structural failures). */
  size?: number;
  /** Expected ZIP member CRC-32 (hex-safe number) when the directory parsed. */
  crc32?: number;
  reason?: string;
}

export interface AttachmentRow {
  row: number;
  class: RowClass;
  serviceName: string | null;
  durationMs: number | null;
  attachment: AttachmentInfo;
}

export interface AttachmentQueryResult {
  service: string;
  minDurationMs: number;
  attachment: string;
  totalRows: number;
  rows: AttachmentRow[];
  skippedRows: number;
  poisonedPages: PageFault[];
}

/** A resolved, streamable named member of one row's ZIP package. */
export interface AttachmentTarget {
  row: number;
  name: string;
  status: AttachmentStatus;
  reason?: string;
  size: number;
  crc32: number;
  /** Absolute archive-file offset of the member data (present only). */
  dataAbsOffset?: bigint;
  /** Member data length in bytes (present only; stored => equals size). */
  dataLength?: number;
}

/** Thrown when a row is not part of the current service/duration result set. */
export class AttachmentRowNotInQueryError extends Error {
  constructor(public readonly row: number) {
    super(`row ${row} is not in the filtered result set`);
    this.name = 'AttachmentRowNotInQueryError';
  }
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
  poisoned: PageFault[];
  serviceStatus: Uint8Array; // 0 unknown, 1 match, 2 no-match, 3 unreadable
  durationStatus: Uint8Array; // 0 unknown, 1 ge threshold, 2 below, 3 unreadable
  serviceNames: Map<number, string>;
  durations: Map<number, number>;
  /** Returned row numbers (hit + review), ascending and unique. */
  returned: number[];
  skippedRows: number;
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

/** Positional ZIP source mapping ZIP-relative offsets onto archive bytes. */
class FileZipSource implements ZipRandomSource {
  constructor(
    private readonly fh: FileHandle,
    private readonly baseOffset: bigint,
  ) {}

  async readAt(size: number, offset: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(size);
    const res = await this.fh.read(buf, 0, size, this.baseOffset + BigInt(offset));
    if (res.bytesRead !== size) {
      throw new Error(`zip short read at relative offset ${offset}`);
    }
    return buf;
  }

  async readInto(buf: Buffer, offset: number): Promise<number> {
    const res = await this.fh.read(buf, 0, buf.length, this.baseOffset + BigInt(offset));
    return res.bytesRead;
  }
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
      // ensureWindow call reads and checksumms the next chunk exactly once,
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
    if (crc !== seg.frame.frameCrc32) throw new Error('page CRC-32 mismatch');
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
   * Shared service/duration classification used by both the byte-diag query
   * and the ZIP attachment query. Filtering semantics and row order are exactly
   * the original hit/review/skip rules.
   */
  private async classify(service: string, minDurationMs: number): Promise<Classification> {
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

    return {
      totalRows,
      segments,
      poisoned,
      serviceStatus,
      durationStatus,
      serviceNames,
      durations,
      returned,
      skippedRows,
    };
  }

  private static dedupePoisoned(poisoned: PageFault[]): PageFault[] {
    const seen = new Set<string>();
    return poisoned.filter((p) => {
      const key = `${p.columnId}:${p.firstRow}:${p.rowCount}`;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  }

  private static rowClass(c: Classification, r: number): RowClass {
    return c.serviceStatus[r] === 1 && c.durationStatus[r] === 1 ? 'hit' : 'review';
  }

  async query(service: string, minDurationMs: number): Promise<QueryResult> {
    const c = await this.classify(service, minDurationMs);
    const { segments } = c;
    const poisoned = c.poisoned;

    // ---- Column 2: diagnostics, streamed, only returned rows ---------------
    const rows: QueryRow[] = new Array(c.returned.length);
    const diagState = new Uint8Array(c.totalRows); // 0 unknown, 1 readable, 3 unreadable
    const diagBytes = new Map<number, Buffer>();
    const smallBuf = Buffer.allocUnsafe(STREAM_CHUNK);

    for (const seg of segments[COLUMN_DIAG]) {
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;
      const end = base + n;
      const wanted = c.returned.filter((r) => r >= base && r < end);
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

    c.returned.sort((a, b) => a - b);
    for (let k = 0; k < c.returned.length; k++) {
      const r = c.returned[k];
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
      totalRows: c.totalRows,
      rows,
      skippedRows: c.skippedRows,
      poisonedPages: ArchiveReader.dedupePoisoned(poisoned),
    };
  }

  /** Read and validate a BLOB_TABLE offset table for one page. */
  private async readBlobOffsetTable(seg: Segment): Promise<{
    offsets: Buffer;
    offsetsBytes: number;
    valuesLen: number;
    valuesBase: bigint;
  }> {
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
    return {
      offsets,
      offsetsBytes,
      valuesLen,
      valuesBase: seg.entry.pageOffset + BigInt(FRAME_HEADER_SIZE + offsetsBytes),
    };
  }

  /**
   * Inspect one row's ZIP package for `name`, verifying the named member's
   * CRC when present. Every structural failure is returned as
   * `unreadable` for exactly this row; callers never let one row's package
   * damage escape into other rows.
   */
  private async inspectNamedAttachment(
    zipBaseAbs: bigint,
    zipLen: number,
    name: string,
    chunk: Buffer,
  ): Promise<AttachmentInfo> {
    if (zipLen === 0) {
      // The diagnostic is a readable zero-byte blob (the row-0 anchor): it
      // contains no ZIP entries, so every attachment name is simply missing.
      return { status: 'missing', name };
    }
    const source: ZipRandomSource = new FileZipSource(this.fh, zipBaseAbs);
    let insp;
    try {
      insp = await inspectZip(source, zipLen);
    } catch (err) {
      return { status: 'unreadable', name, reason: (err as Error).message };
    }
    const member = findZipMember(insp, name);
    if (!member) return { status: 'missing', name };
    if (member.encrypted || member.method !== ZIP_METHOD_STORED) {
      return {
        status: 'unreadable',
        name,
        size: member.size,
        crc32: member.crc32,
        reason: `attachment ${name} is encrypted or uses unsupported compression method ${member.method}`,
      };
    }
    if (member.size === 0) {
      return { status: 'empty', name, size: 0, crc32: member.crc32 };
    }
    try {
      const actual = await crc32ZipMember(source, member, chunk);
      if (actual !== member.crc32) {
        return {
          status: 'unreadable',
          name,
          size: member.size,
          crc32: member.crc32,
          reason: `attachment member CRC-32 mismatch for ${name}: expected ${(member.crc32 >>> 0).toString(16)} got ${actual.toString(16)}`,
        };
      }
    } catch (err) {
      return {
        status: 'unreadable',
        name,
        size: member.size,
        crc32: member.crc32,
        reason: (err as Error).message,
      };
    }
    return { status: 'present', name, size: member.size, crc32: member.crc32 >>> 0 };
  }

  /**
   * Attachment-aware query: the same service/duration filtering and row order
   * as `query`, but each returned row is annotated with the named attachment's
   * per-row status. Diagnostic/ZIP bytes are never retained.
   */
  async queryAttachments(
    service: string,
    minDurationMs: number,
    name: string,
  ): Promise<AttachmentQueryResult> {
    const c = await this.classify(service, minDurationMs);
    const poisoned = c.poisoned;
    const attachmentByRow = new Map<number, AttachmentInfo>();
    const chunk = Buffer.allocUnsafe(STREAM_CHUNK);

    for (const seg of c.segments[COLUMN_DIAG]) {
      const base = seg.entry.firstRow;
      const n = seg.frame.rowCount;
      const end = base + n;
      const wanted = c.returned.filter((r) => r >= base && r < end);

      if (!seg.ok) {
        poisoned.push({
          columnId: seg.entry.columnId,
          firstRow: seg.entry.firstRow,
          rowCount: seg.entry.rowCount,
          reason: seg.faultReason ?? 'catalog validation failed',
        });
        const reason = seg.faultReason ?? 'catalog validation failed';
        for (const r of wanted) {
          attachmentByRow.set(r, { status: 'unreadable', name, reason });
        }
        continue;
      }

      try {
        if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
        if (wanted.length === 0) {
          await this.verifyPageOnly(seg, chunk);
          continue;
        }
        const table = await this.readBlobOffsetTable(seg);
        // Authenticate the whole LCAR page payload before trusting any ZIP in
        // it: a bad page denies bytes to every covered row (page isolation).
        await this.verifyPageOnly(seg, chunk);

        for (const r of wanted) {
          const local = r - base;
          const zipStartRel = table.offsets.readUInt32LE(local * 4);
          const zipEndRel = table.offsets.readUInt32LE((local + 1) * 4);
          const zipBaseAbs = table.valuesBase + BigInt(zipStartRel);
          const zipLen = zipEndRel - zipStartRel;
          // Per-row ZIP damage is contained inside inspectNamedAttachment.
          attachmentByRow.set(
            r,
            await this.inspectNamedAttachment(zipBaseAbs, zipLen, name, chunk),
          );
        }
      } catch (err) {
        const reason = (err as Error).message;
        poisoned.push({
          columnId: seg.entry.columnId,
          firstRow: seg.entry.firstRow,
          rowCount: seg.entry.rowCount,
          reason,
        });
        for (const r of wanted) {
          if (!attachmentByRow.has(r)) {
            attachmentByRow.set(r, { status: 'unreadable', name, reason });
          }
        }
      }
    }

    c.returned.sort((a, b) => a - b);
    const rows: AttachmentRow[] = c.returned.map((r) => {
      const svc = c.serviceStatus[r];
      const dur = c.durationStatus[r];
      return {
        row: r,
        class: ArchiveReader.rowClass(c, r),
        serviceName: svc === 1 || svc === 2 ? (c.serviceNames.get(r) ?? null) : null,
        durationMs: dur === 1 || dur === 2 ? (c.durations.get(r) ?? null) : null,
        attachment:
          attachmentByRow.get(r) ?? {
            status: 'unreadable',
            name,
            reason: 'diagnostic row was not scanned',
          },
      };
    });

    return {
      service,
      minDurationMs,
      attachment: name,
      totalRows: c.totalRows,
      rows,
      skippedRows: c.skippedRows,
      poisonedPages: ArchiveReader.dedupePoisoned(poisoned),
    };
  }

  /**
   * Resolve one row's named attachment for byte delivery. When the filter
   * parameters are supplied the row must be in the filtered result set (same
   * semantics as `/query`); the direct variant skips that membership check.
   * The returned `present` target has already had its member CRC verified.
   */
  async resolveAttachment(
    service: string,
    minDurationMs: number,
    row: number,
    name: string,
  ): Promise<AttachmentTarget> {
    const c = await this.classify(service, minDurationMs);
    if (!c.returned.includes(row)) throw new AttachmentRowNotInQueryError(row);
    return this.resolveRowAttachment(c.segments[COLUMN_DIAG], row, name);
  }

  async resolveAttachmentByRow(row: number, name: string): Promise<AttachmentTarget> {
    const { segments } = await this.loadCatalog();
    return this.resolveRowAttachment(segments[COLUMN_DIAG], row, name);
  }

  private async resolveRowAttachment(
    diagSegments: Segment[],
    row: number,
    name: string,
  ): Promise<AttachmentTarget> {
    const seg = diagSegments.find((s) => s.entry.firstRow <= row && row < s.entry.firstRow + s.frame.rowCount);
    if (!seg) {
      return { row, name, status: 'unreadable', size: 0, crc32: 0, reason: 'no diagnostic page covers this row' };
    }
    const chunk = Buffer.allocUnsafe(STREAM_CHUNK);
    if (!seg.ok) {
      return {
        row,
        name,
        status: 'unreadable',
        size: 0,
        crc32: 0,
        reason: seg.faultReason ?? 'catalog validation failed',
      };
    }
    try {
      if (seg.frame.codec !== CODEC_BLOB_TABLE) throw new Error('diag page has wrong codec');
      const table = await this.readBlobOffsetTable(seg);
      await this.verifyPageOnly(seg, chunk);
      const local = row - seg.entry.firstRow;
      const zipStartRel = table.offsets.readUInt32LE(local * 4);
      const zipEndRel = table.offsets.readUInt32LE((local + 1) * 4);
      const zipBaseAbs = table.valuesBase + BigInt(zipStartRel);
      const zipLen = zipEndRel - zipStartRel;
      if (zipLen === 0) {
        return { row, name, status: 'missing', size: 0, crc32: 0 };
      }
      const source = new FileZipSource(this.fh, zipBaseAbs);
      const insp = await inspectZip(source, zipLen);
      const member = findZipMember(insp, name);
      if (!member) return { row, name, status: 'missing', size: 0, crc32: 0 };
      if (member.encrypted || member.method !== ZIP_METHOD_STORED) {
        return {
          row,
          name,
          status: 'unreadable',
          size: member.size,
          crc32: member.crc32 >>> 0,
          reason: `attachment is encrypted or uses unsupported compression method ${member.method}`,
        };
      }
      if (member.size === 0) {
        return { row, name, status: 'empty', size: 0, crc32: member.crc32 >>> 0 };
      }
      const actualCrc = await crc32ZipMember(source, member, chunk);
      if (actualCrc !== (member.crc32 >>> 0)) {
        return {
          row,
          name,
          status: 'unreadable',
          size: member.size,
          crc32: member.crc32 >>> 0,
          reason: `attachment member CRC-32 mismatch for ${name}`,
        };
      }
      return {
        row,
        name,
        status: 'present',
        size: member.size,
        crc32: member.crc32 >>> 0,
        dataAbsOffset: zipBaseAbs + BigInt(member.dataStart),
        dataLength: member.size,
      };
    } catch (err) {
      return { row, name, status: 'unreadable', size: 0, crc32: 0, reason: (err as Error).message };
    }
  }

  /**
   * Stream a resolved `present` member's bytes through `write`, one reusable
   * 1 MiB chunk at a time. The caller supplies backpressure (HTTP drain / file
   * write completion). The member CRC was already verified by resolution; this
   * pass only moves bytes and stays bounded in memory.
   */
  async pipeAttachment(
    target: AttachmentTarget,
    chunk: Buffer,
    write: (buf: Buffer) => Promise<void> | void,
  ): Promise<number> {
    if (target.status !== 'present' || target.dataAbsOffset === undefined || target.dataLength === undefined) {
      throw new Error(`attachment ${target.name} is not streamable (status=${target.status})`);
    }
    let remaining = target.dataLength;
    let pos = target.dataAbsOffset;
    let total = 0;
    while (remaining > 0) {
      const want = Math.min(chunk.length, remaining);
      const res = await this.fh.read(chunk, 0, want, pos);
      if (res.bytesRead !== want) throw new Error('attachment data truncated while streaming');
      await write(chunk.subarray(0, res.bytesRead));
      const got = res.bytesRead;
      remaining -= got;
      pos += BigInt(got);
      total += got;
    }
    if (total !== target.size) throw new Error('attachment stream length mismatch');
    return total;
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
}
