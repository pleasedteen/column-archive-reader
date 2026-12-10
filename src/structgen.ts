/**
 * Structured LCAR fixture generator for the compaction task.
 *
 * Reproduces the workload described in the compaction requirement:
 *   - 66,000 rows total (defaults), same service/duration distribution as
 *     generator.ts (so a billing @1300 query returns a few dozen rows);
 *   - the big diagnostic page covers rows 1..60000 and is ~224 MiB of raw
 *     bytes: every diagnostic is `prefix[group] || tail(row)` where the
 *     prefix is one of exactly `prefixGroups` (default 4) shared byte strings
 *     of length ~3658 and the per-row tail is exactly `tailBytes` (256)
 *     high-entropy deterministic bytes unique per row;
 *   - row 0 is the zero-length diagnostic anchor;
 *   - the tail diagnostic page (remaining ~5999 rows) plus all service and
 *     duration pages total well under 5 MiB.
 *
 * The output is a plain LCAR v1 archive (codec 1/2 pages) with shuffled page
 * order, exactly like generator.ts, so it behaves like a real "existing"
 * archive fed to the compactor.
 *
 * CLI: node dist/structgen.js <out.lcar> [rows=66000] [bigPageMiB=224]
 *                              [prefixGroups=4] [tailBytes=256]
 */
import { open, type FileHandle } from 'node:fs/promises';
import {
  COLUMN_DIAG,
  COLUMN_DURATION,
  COLUMN_SERVICE,
  CODEC_BLOB_TABLE,
  CODEC_CATALOG,
  CODEC_INT64_TABLE,
  FORMAT_VERSION,
  FRAME_HEADER_SIZE,
  HEADER_SIZE,
  MAGIC,
  catalogBodyLength,
  encodeCatalogEntry,
  encodeFrameHeader,
  encodeHeader,
  frameLength,
  type CatalogEntry,
} from './format';
import { CRC_INIT, crc32Buffer, crc32Update } from './crc';
import { DEFAULT_OPTIONS, deriveServiceAndDuration, mulberry32, type GenerateOptions } from './generator';

const SERVICES_PAGE_ROWS = 5000;
const DURATION_PAGE_ROWS = 4000;
const BIG_DIAG_ROWS = 60_000;
const SCRATCH_SIZE = 256 * 1024;

export interface StructGenOptions {
  rows: number;
  targetService: string;
  minDurationMs: number;
  bigPageMiB: number;
  prefixGroups: number;
  tailBytes: number;
  seed: number;
}

export const DEFAULT_STRUCT_OPTIONS: StructGenOptions = {
  rows: 66_000,
  targetService: 'billing',
  minDurationMs: 1300,
  bigPageMiB: 224,
  prefixGroups: 4,
  tailBytes: 256,
  seed: DEFAULT_OPTIONS.seed,
};

export interface StructShape {
  rows: number;
  bigDiagRows: number;
  tailFirst: number;
  /** Raw value bytes in the big page (N * perBigSize). */
  bigRawBytes: number;
  perBigSize: number;
  prefixLen: number;
  prefixGroups: number;
  tailBytes: number;
  seed: number;
}

export function buildStructShape(o: StructGenOptions): StructShape {
  const bigDiagRows = Math.max(1, Math.min(BIG_DIAG_ROWS, o.rows - 1));
  // Scale the MiB budget with the row count exactly like generator.ts so
  // reduced-row fixtures keep a sane per-row size.
  const bigPageBudget = Math.round((o.bigPageMiB * 1024 * 1024 * bigDiagRows) / BIG_DIAG_ROWS);
  const perBigSize = Math.max(o.tailBytes + 1, Math.floor(bigPageBudget / bigDiagRows));
  const prefixLen = perBigSize - o.tailBytes;
  if (o.prefixGroups < 1 || o.prefixGroups > 64) throw new Error('prefixGroups must be 1..64');
  if (o.tailBytes < 0 || o.tailBytes > 1 << 20) throw new Error('bad tailBytes');
  return {
    rows: o.rows,
    bigDiagRows,
    tailFirst: bigDiagRows + 1,
    bigRawBytes: bigDiagRows * perBigSize,
    perBigSize,
    prefixLen,
    prefixGroups: o.prefixGroups,
    tailBytes: o.tailBytes,
    seed: o.seed,
  };
}

/** Fill `buf` with deterministic high-entropy bytes from a per-call seed. */
function fillDeterministic(buf: Buffer, seedX: number, salt: number): void {
  let x = seedX >>> 0;
  for (let i = 0; i < buf.length; i++) {
    x = (Math.imul(x ^ (x >>> 13), 0x27d4eb2f) + 0x165667b1 + salt + i) >>> 0;
    buf[i] = x & 0xff;
  }
}

/** The shared prefix bytes for dictionary group `g` (identical for its rows). */
export function structPrefix(group: number, shape: StructShape): Buffer {
  const buf = Buffer.allocUnsafe(shape.prefixLen);
  const seedX =
    (Math.imul(group + 1, 0x9e3779b9) ^ Math.imul(shape.seed, 0x85ebca6b) ^ Math.imul(shape.prefixLen + 7, 0xc2b2ae35)) >>> 0;
  fillDeterministic(buf, seedX, 0x1111);
  return buf;
}

/** The unique trailing tail for big-page row `r`. */
export function structBigTail(row: number, shape: StructShape): Buffer {
  const buf = Buffer.allocUnsafe(shape.tailBytes);
  const seedX =
    (Math.imul(row + 1, 0x9e3779b9) ^ Math.imul(shape.seed, 0x85ebca6b) ^ Math.imul(shape.tailBytes + 11, 0xc2b2ae35)) >>> 0;
  fillDeterministic(buf, seedX, 0x2222);
  return buf;
}

/** Group index of a big-page row (cyclic assignment, balanced groups). */
export function structGroupOfRow(row: number, shape: StructShape): number {
  return (row - 1) % shape.prefixGroups;
}

/** Deterministic bytes for a tail-page row (small, varied sizes, some empty). */
export function structSmallDiag(row: number, size: number, seed: number): Buffer {
  const buf = Buffer.allocUnsafe(size);
  const seedX = (Math.imul(row + 1, 0x9e3779b9) ^ Math.imul(seed, 0x85ebca6b) ^ Math.imul(size + 7, 0xc2b2ae35)) >>> 0;
  fillDeterministic(buf, seedX, 0x3333);
  return buf;
}

export interface StructGenSummary {
  file: string;
  bytes: number;
  pages: number;
  shape: StructShape;
  bigDiagPage: { firstRow: number; rowCount: number; rawBytes: number };
  smallDiagPage: { firstRow: number; rowCount: number; rawBytes: number };
}

interface PageSpec {
  columnId: number;
  codec: number;
  firstRow: number;
  rowCount: number;
  payloadLen: number;
}

function buildBlobPayload(n: number, valueAt: (i: number) => Buffer): Buffer {
  const table = Buffer.allocUnsafe(4 * (n + 1));
  const parts: Buffer[] = new Array(n);
  let off = 0;
  for (let i = 0; i < n; i++) {
    table.writeUInt32LE(off, i * 4);
    const v = valueAt(i);
    parts[i] = v;
    off += v.length;
  }
  table.writeUInt32LE(off, n * 4);
  return Buffer.concat([table, ...parts], 4 * (n + 1) + off);
}

async function writeAll(fh: FileHandle, buf: Buffer, pos: number): Promise<void> {
  let written = 0;
  while (written < buf.length) {
    const want = Math.min(SCRATCH_SIZE, buf.length - written);
    const res = await fh.write(buf, written, want, pos + written);
    if (res.bytesWritten === 0) throw new Error('short write');
    written += res.bytesWritten;
  }
}

export async function generateStructuredArchive(
  outPath: string,
  o: StructGenOptions = DEFAULT_STRUCT_OPTIONS,
): Promise<StructGenSummary> {
  const shape = buildStructShape(o);
  const genOpts: GenerateOptions = {
    rows: o.rows,
    targetService: o.targetService,
    minDurationMs: o.minDurationMs,
    bigPageBytes: o.bigPageMiB * 1024 * 1024,
    seed: o.seed,
  };
  const rand = mulberry32(o.seed);
  const { serviceOf, durationOf } = deriveServiceAndDuration(genOpts, rand);

  // Tail-page sizes mirror generator.ts exactly.
  const diagSizeOf = new Int32Array(o.rows);
  for (let r = shape.tailFirst; r < o.rows; r++) {
    diagSizeOf[r] = 64 + ((r * 37) % 900);
    if (r % 97 === 0) diagSizeOf[r] = 0;
  }
  let smallRaw = 0;
  for (let r = shape.tailFirst; r < o.rows; r++) smallRaw += diagSizeOf[r];

  // ---- Page specs (same independent paging boundaries as generator) -------
  const specs: PageSpec[] = [];
  const servicePayloads = new Map<number, Buffer>();
  for (let start = 0; start < o.rows; start += SERVICES_PAGE_ROWS) {
    const n = Math.min(SERVICES_PAGE_ROWS, o.rows - start);
    const payload = buildBlobPayload(n, (i) => Buffer.from(serviceOf[start + i], 'utf8'));
    servicePayloads.set(start, payload);
    specs.push({ columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: start, rowCount: n, payloadLen: payload.length });
  }
  for (let start = 0; start < o.rows; start += DURATION_PAGE_ROWS) {
    const n = Math.min(DURATION_PAGE_ROWS, o.rows - start);
    specs.push({ columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: start, rowCount: n, payloadLen: 8 * n });
  }
  // Anchor: row 0, one zero-length blob.
  specs.push({ columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, rowCount: 1, payloadLen: 8 });
  // Big structured diag page: rows 1..bigDiagRows.
  const bigTableBytes = 4 * (shape.bigDiagRows + 1);
  specs.push({
    columnId: COLUMN_DIAG,
    codec: CODEC_BLOB_TABLE,
    firstRow: 1,
    rowCount: shape.bigDiagRows,
    payloadLen: bigTableBytes + shape.bigRawBytes,
  });
  // Tail diag page.
  const tailRows = o.rows - shape.tailFirst;
  if (tailRows > 0) {
    const tailTableBytes = 4 * (tailRows + 1);
    specs.push({
      columnId: COLUMN_DIAG,
      codec: CODEC_BLOB_TABLE,
      firstRow: shape.tailFirst,
      rowCount: tailRows,
      payloadLen: tailTableBytes + smallRaw,
    });
  }

  // Shuffle physical page order with the same stream derived above.
  const order = specs.slice();
  for (let i = order.length - 1; i > 0; i--) {
    const j = Math.floor(rand() * (i + 1));
    [order[i], order[j]] = [order[j], order[i]];
  }

  let cursor = BigInt(HEADER_SIZE);
  const offsets = new Map<PageSpec, bigint>();
  for (const s of order) {
    offsets.set(s, cursor);
    cursor += frameLength(s.payloadLen);
  }
  const catalogOffset = cursor;
  const entries: CatalogEntry[] = [];
  const frameHdr = Buffer.alloc(FRAME_HEADER_SIZE);

  const fh = await open(outPath, 'w');
  try {
    await fh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0);

    // Precompute the four shared prefixes.
    const prefixes = Array.from({ length: shape.prefixGroups }, (_, g) => structPrefix(g, shape));

    for (const s of order) {
      const pageOffset = offsets.get(s)!;
      let crc = CRC_INIT;

      if (s.columnId === COLUMN_SERVICE) {
        const payload = servicePayloads.get(s.firstRow)!;
        crc = crc32Buffer(payload);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, s.rowCount, payload.length, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await writeAll(fh, payload, Number(pageOffset) + FRAME_HEADER_SIZE);
      } else if (s.columnId === COLUMN_DURATION) {
        const payloadLen = 8 * s.rowCount;
        const payload = Buffer.allocUnsafe(payloadLen);
        const view = new DataView(payload.buffer, payload.byteOffset, payload.length);
        for (let i = 0; i < s.rowCount; i++) view.setBigInt64(i * 8, BigInt(durationOf[s.firstRow + i]), true);
        crc = crc32Buffer(payload);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, s.rowCount, payloadLen, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await writeAll(fh, payload, Number(pageOffset) + FRAME_HEADER_SIZE);
      } else if (s.firstRow === 0) {
        // Anchor page: offsets [0, 0], no value bytes.
        const payload = Buffer.allocUnsafe(8);
        payload.writeUInt32LE(0, 0);
        payload.writeUInt32LE(0, 4);
        crc = crc32Buffer(payload);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, 0, 1, payload.length, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await writeAll(fh, payload, Number(pageOffset) + FRAME_HEADER_SIZE);
      } else if (s.firstRow === 1) {
        // ---- Big structured page: table + prefix/tail values ---------------
        const n = shape.bigDiagRows;
        const table = Buffer.allocUnsafe(bigTableBytes);
        for (let i = 0; i < n; i++) table.writeUInt32LE(i * shape.perBigSize, i * 4);
        table.writeUInt32LE(shape.bigRawBytes, n * 4);

        // Build the full value region directly: each row = group prefix +
        // unique 256-byte tail.
        const values = Buffer.allocUnsafe(shape.bigRawBytes);
        for (let i = 0; i < n; i++) {
          const row = 1 + i;
          const vpos = i * shape.perBigSize;
          const g = structGroupOfRow(row, shape);
          prefixes[g].copy(values, vpos);
          const tail = structBigTail(row, shape);
          tail.copy(values, vpos + shape.prefixLen);
        }
        crc = crc32Update(CRC_INIT, table);
        crc = crc32Update(crc, values);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, 1, n, bigTableBytes + shape.bigRawBytes, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await writeAll(fh, table, Number(pageOffset) + FRAME_HEADER_SIZE);
        await writeAll(fh, values, Number(pageOffset) + FRAME_HEADER_SIZE + bigTableBytes);
      } else {
        // ---- Tail diagnostic page ------------------------------------------
        const n = s.rowCount;
        const table = Buffer.allocUnsafe(4 * (n + 1));
        const parts: Buffer[] = new Array(n);
        let off = 0;
        for (let i = 0; i < n; i++) {
          const r = s.firstRow + i;
          const size = diagSizeOf[r];
          table.writeUInt32LE(off, i * 4);
          parts[i] = structSmallDiag(r, size, o.seed);
          off += size;
        }
        table.writeUInt32LE(off, n * 4);
        const payload = Buffer.concat([table, ...parts], 4 * (n + 1) + off);
        crc = crc32Buffer(payload);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, n, payload.length, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await writeAll(fh, payload, Number(pageOffset) + FRAME_HEADER_SIZE);
      }

      entries.push({
        pageOffset,
        pageLength: frameLength(s.payloadLen),
        columnId: s.columnId,
        codec: s.codec,
        firstRow: s.firstRow,
        rowCount: s.rowCount,
        pageCrc32: crc,
        reserved: 0,
      });
    }

    // ---- Catalog -----------------------------------------------------------
    const bodyLen = catalogBodyLength(entries.length);
    const catBody = Buffer.alloc(bodyLen);
    catBody.writeUInt32LE(entries.length, 0);
    for (let i = 0; i < entries.length; i++) encodeCatalogEntry(catBody, i, entries[i]);
    const catCrc = crc32Buffer(catBody);
    const catFrame = Buffer.alloc(FRAME_HEADER_SIZE + bodyLen);
    encodeFrameHeader(catFrame, 0xff, CODEC_CATALOG, 0, entries.length, bodyLen, catCrc);
    catBody.copy(catFrame, FRAME_HEADER_SIZE);
    await writeAll(fh, catFrame, Number(catalogOffset));

    const totalBytes = Number(catalogOffset) + catFrame.length;
    const header = Buffer.alloc(HEADER_SIZE, 0);
    encodeHeader(header, {
      totalRows: o.rows,
      dataStart: BigInt(HEADER_SIZE),
      catalogOffset,
      catalogLength: BigInt(catFrame.length),
      catalogCrc32: catCrc,
    });
    header.writeUInt32LE(MAGIC, 0);
    header.writeUInt32LE(FORMAT_VERSION, 4);
    await fh.write(header, 0, HEADER_SIZE, 0);

    return {
      file: outPath,
      bytes: totalBytes,
      pages: entries.length,
      shape,
      bigDiagPage: { firstRow: 1, rowCount: shape.bigDiagRows, rawBytes: shape.bigRawBytes },
      smallDiagPage: { firstRow: shape.tailFirst, rowCount: o.rows - shape.tailFirst, rawBytes: smallRaw },
    };
  } finally {
    await fh.close();
  }
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const outPath = args[0];
  if (!outPath) {
    process.stderr.write(
      'usage: structgen <out.lcar> [rows=66000] [bigPageMiB=224] [prefixGroups=4] [tailBytes=256]\n',
    );
    process.exit(2);
  }
  const opts: StructGenOptions = { ...DEFAULT_STRUCT_OPTIONS };
  if (args[1]) opts.rows = Number(args[1]);
  if (args[2]) opts.bigPageMiB = Number(args[2]);
  if (args[3]) opts.prefixGroups = Number(args[3]);
  if (args[4]) opts.tailBytes = Number(args[4]);
  const t0 = Date.now();
  const summary = await generateStructuredArchive(outPath, opts);
  process.stderr.write(
    `structured archive ${outPath}: ${(summary.bytes / 1024 / 1024).toFixed(1)} MiB, ` +
      `big page ${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB raw ` +
      `(prefix ${summary.shape.prefixLen}B x${summary.shape.prefixGroups} + tail ${summary.shape.tailBytes}B), ` +
      `${Date.now() - t0} ms\n`,
  );
  process.stdout.write(JSON.stringify(summary, null, 2) + '\n');
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`structgen failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
