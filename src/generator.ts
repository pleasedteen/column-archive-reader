/**
 * LCAR archive generator.
 *
 * Produces a deterministic three-column archive:
 *   - service names (blob pages, independent paging)
 *   - durationMs    (int64 pages, independent paging)
 *   - diagnostics   (blob pages; one page holds exactly 224 MiB of raw bytes)
 *
 * Pages are written in shuffled order and each column is paged independently,
 * so page order on disk is unrelated to row order. A companion .source.json
 * records every generated value for independent round-trip checking.
 */
import { createHash } from 'node:crypto';
import { open } from 'node:fs/promises';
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

export interface GenerateOptions {
  rows: number;
  targetService: string;
  minDurationMs: number;
  bigPageBytes: number;
  seed: number;
}

export const DEFAULT_OPTIONS: GenerateOptions = {
  rows: 66_000,
  targetService: 'billing',
  minDurationMs: 1300,
  bigPageBytes: 224 * 1024 * 1024,
  seed: 20261210,
};

const SERVICES = ['billing', 'auth', 'gateway', 'search', 'cart', 'notify', 'report', 'ledger'];
const SERVICE_PAGE_ROWS = 5000;
const DURATION_PAGE_ROWS = 4000;
const BIG_DIAG_ROWS = 60_000;
const SCRATCH_SIZE = 256 * 1024;

/**
 * One single diagnostic value is deliberately larger than the whole-process
 * memory budget. It lives on the big diag page and is forced onto a guaranteed
 * target-service hit, so a query must return all of it without ever holding it
 * (or its base64 form) resident at once.
 */
export const GIANT_DIAG_ROW = 1;
export const GIANT_DIAG_BYTES = 200 * 1024 * 1024; // > 192 MiB, < 224 MiB page

/** Deterministic PRNG (mulberry32). */
export function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Deterministic per-row diagnostic byte sizes for an archive built with these
 * options. The big page reconciles to exactly its byte budget: one giant value
 * (scaled for small test archives) plus equal shares, with the remainder on the
 * last big-page row. Recomputable by any verifier without reading the archive.
 */
export function computeDiagSizes(opts: GenerateOptions): Int32Array {
  const sizes = new Int32Array(opts.rows);
  sizes[0] = 0; // anchor row: zero-length, readable
  const bigDiagRows = Math.min(BIG_DIAG_ROWS, opts.rows - 1);
  if (bigDiagRows <= 0) return sizes;
  const budget = Math.round((opts.bigPageBytes * bigDiagRows) / BIG_DIAG_ROWS);
  const giant = Math.min(GIANT_DIAG_BYTES, budget);
  sizes[GIANT_DIAG_ROW] = giant;
  const remaining = budget - giant;
  const otherRows = bigDiagRows - 1; // rows 2..bigDiagRows
  const share = Math.floor(remaining / otherRows);
  for (let r = 2; r <= bigDiagRows; r++) sizes[r] = share;
  sizes[bigDiagRows] += remaining - share * otherRows;
  for (let r = bigDiagRows + 1; r < opts.rows; r++) {
    sizes[r] = 64 + ((r * 37) % 900);
    if (r % 97 === 0) sizes[r] = 0; // some empty rows on the tail page
  }
  return sizes;
}

/** Expected raw byte length of one diagnostic value. */
export function expectedDiagSize(opts: GenerateOptions, row: number): number {
  return computeDiagSizes(opts)[row] ?? 0;
}

/**
 * Expected SHA-256 of one diagnostic value's raw bytes, re-generated with the
 * same streaming fill the writer uses. Bounded memory: only a scratch buffer is
 * ever resident, even for the 200 MiB giant value.
 */
export async function expectedDiagSha256(
  opts: GenerateOptions,
  row: number,
): Promise<string> {
  const size = expectedDiagSize(opts, row);
  const hash = createHash('sha256');
  const scratch = Buffer.allocUnsafe(SCRATCH_SIZE);
  let written = 0;
  while (written < size) {
    const take = Math.min(SCRATCH_SIZE, size - written);
    fillDiag(scratch, take, row, size, opts.seed, written);
    hash.update(scratch.subarray(0, take));
    written += take;
  }
  return hash.digest('hex');
}

interface PageSpec {
  columnId: number;
  codec: number;
  firstRow: number;
  rowCount: number;
  payloadLen: number;
}

export interface GenerateSummary extends GenerateOptions {
  file: string;
  bytes: number;
  pages: number;
  bigDiagPage: { firstRow: number; rowCount: number; rawBytes: number };
  smallDiagPage: { firstRow: number; rowCount: number; rawBytes: number };
}

/**
 * Diagnostic column deliberately uses three pages with boundaries that do not
 * line up with the other columns:
 *   - anchor page: row 0 alone (zero-length diagnostic, must survive a big-page
 *     corruption so 0-byte-readable stays distinct from "unreadable"),
 *   - big page:    rows 1 .. bigDiagRows (the 224 MiB raw-byte page),
 *   - tail page:   the remaining rows.
 */
function buildPageSpecs(
  opts: GenerateOptions,
  bigDiagRows: number,
  bigDiagRaw: number,
  smallDiagRaw: number,
  servicePayloadLen: (firstRow: number, n: number) => number,
): PageSpec[] {
  const specs: PageSpec[] = [];
  for (let start = 0; start < opts.rows; start += SERVICE_PAGE_ROWS) {
    const n = Math.min(SERVICE_PAGE_ROWS, opts.rows - start);
    specs.push({
      columnId: COLUMN_SERVICE,
      codec: CODEC_BLOB_TABLE,
      firstRow: start,
      rowCount: n,
      payloadLen: servicePayloadLen(start, n),
    });
  }
  for (let start = 0; start < opts.rows; start += DURATION_PAGE_ROWS) {
    const n = Math.min(DURATION_PAGE_ROWS, opts.rows - start);
    specs.push({ columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: start, rowCount: n, payloadLen: 8 * n });
  }
  // Anchor page: row 0, one zero-length blob.
  specs.push({
    columnId: COLUMN_DIAG,
    codec: CODEC_BLOB_TABLE,
    firstRow: 0,
    rowCount: 1,
    payloadLen: 4 * 2,
  });
  // Big page: rows 1 .. bigDiagRows.
  const bigCount = Math.max(0, Math.min(bigDiagRows, opts.rows - 1));
  if (bigCount > 0) {
    specs.push({
      columnId: COLUMN_DIAG,
      codec: CODEC_BLOB_TABLE,
      firstRow: 1,
      rowCount: bigCount,
      payloadLen: 4 * (bigCount + 1) + bigDiagRaw,
    });
  }
  // Tail page: everything after the big page.
  const tailFirst = 1 + bigCount;
  const tailRows = opts.rows - tailFirst;
  if (tailRows > 0) {
    specs.push({
      columnId: COLUMN_DIAG,
      codec: CODEC_BLOB_TABLE,
      firstRow: tailFirst,
      rowCount: tailRows,
      payloadLen: 4 * (tailRows + 1) + smallDiagRaw,
    });
  }
  return specs;
}

export async function generateArchive(outPath: string, opts: GenerateOptions): Promise<GenerateSummary> {
  const rand = mulberry32(opts.seed);

  // ---- Pass 1: derive the whole (deterministic) dataset -------------------
  const serviceOf = new Array<string>(opts.rows);
  const durationOf = new Int32Array(opts.rows);
  const diagSizeOf = new Int32Array(opts.rows);

  // Row 0 is forced: target service, threshold duration, EMPTY diagnostic,
  // so an empty-but-readable value can be distinguished from "unreadable".
  serviceOf[0] = opts.targetService;
  durationOf[0] = opts.minDurationMs;
  diagSizeOf[0] = 0;

  // The big diagnostic page covers rows 1 .. bigDiagRows (row 0 lives on its
  // own anchor page). For small test archives the byte budget is scaled to the
  // available row count so a single row never absorbs an impossible delta.
  const bigDiagRows = Math.min(BIG_DIAG_ROWS, opts.rows - 1);
  const bigPageBudget = Math.round((opts.bigPageBytes * bigDiagRows) / BIG_DIAG_ROWS);

  for (let r = 1; r < opts.rows; r++) {
    serviceOf[r] = SERVICES[Math.floor(rand() * SERVICES.length)];
    // ~0.7% of rows are long-running; combined with the 1/8 service share this
    // yields a few dozen hits for a target-service threshold query.
    durationOf[r] =
      rand() < 0.007 ? opts.minDurationMs + Math.floor(rand() * 500) : 1 + Math.floor(rand() * 900);
  }

  // Diagnostic sizes are deterministic from the options alone (no PRNG), so the
  // same table can be recomputed by an external verifier via computeDiagSizes.
  const diagSizes = computeDiagSizes(opts);
  for (let r = 0; r < opts.rows; r++) diagSizeOf[r] = diagSizes[r];

  // Force the giant-value row to be an unambiguous target-service hit, so the
  // oversized diagnostic must be returned in full on an intact archive. Done
  // after the PRNG draws above, so every other row keeps its deterministic draw.
  if (opts.rows > 1) {
    serviceOf[GIANT_DIAG_ROW] = opts.targetService;
    durationOf[GIANT_DIAG_ROW] = opts.minDurationMs + 250;
  }

  let bigRaw = 0;
  for (let r = 1; r <= bigDiagRows; r++) bigRaw += diagSizeOf[r];
  if (bigRaw !== bigPageBudget) throw new Error('internal: big page budget mismatch');
  const tailFirst = bigDiagRows + 1;
  let smallRaw = 0;
  for (let r = tailFirst; r < opts.rows; r++) smallRaw += diagSizeOf[r];

  // Small service pages are built fully in memory (names are tiny).
  const servicePayloads = new Map<number, Buffer>();
  for (let start = 0; start < opts.rows; start += SERVICE_PAGE_ROWS) {
    const n = Math.min(SERVICE_PAGE_ROWS, opts.rows - start);
    servicePayloads.set(start, buildBlobPayload(n, (i) => Buffer.from(serviceOf[start + i], 'utf8')));
  }

  const specs = buildPageSpecs(
    opts,
    bigDiagRows,
    bigRaw,
    smallRaw,
    (firstRow) => servicePayloads.get(firstRow)!.length,
  );

  // Shuffle physical page order: unrelated to row order.
  const order = specs.slice();
  for (let i = order.length - 1; i > 0; i--) {
    const j = Math.floor(rand() * (i + 1));
    [order[i], order[j]] = [order[j], order[i]];
  }

  // Precompute offsets; catalog is trusted and written last.
  let cursor = BigInt(HEADER_SIZE);
  const offsets = new Map<PageSpec, bigint>();
  for (const s of order) {
    offsets.set(s, cursor);
    cursor += frameLength(s.payloadLen);
  }
  const catalogOffset = cursor;
  const entries: CatalogEntry[] = [];

  const fh = await open(outPath, 'w');
  try {
    await fh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0); // header placeholder

    const frameHdr = Buffer.alloc(FRAME_HEADER_SIZE);
    const scratch = Buffer.alloc(SCRATCH_SIZE);

    for (const s of order) {
      const pageOffset = offsets.get(s)!;
      let crc = CRC_INIT;
      let payloadLen = 0;
      if (s.columnId === COLUMN_SERVICE) {
        const payload = servicePayloads.get(s.firstRow)!;
        payloadLen = payload.length;
        crc = crc32Buffer(payload);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, s.rowCount, payloadLen, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await fh.write(payload, 0, payload.length, Number(pageOffset + BigInt(FRAME_HEADER_SIZE)));
      } else if (s.columnId === COLUMN_DURATION) {
        payloadLen = 8 * s.rowCount;
        const payload = Buffer.allocUnsafe(payloadLen);
        const view = new DataView(payload.buffer, payload.byteOffset, payload.length);
        for (let i = 0; i < s.rowCount; i++) {
          view.setBigInt64(i * 8, BigInt(durationOf[s.firstRow + i]), true);
        }
        crc = crc32Buffer(payload);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, s.rowCount, payloadLen, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await fh.write(payload, 0, payloadLen, Number(pageOffset + BigInt(FRAME_HEADER_SIZE)));
      } else {
        // Diagnostic blob page. The 224 MiB page is streamed from scratch-sized
        // pieces; only one row's blob is materialized at a time.
        const n = s.rowCount;
        const tableBytes = 4 * (n + 1);
        const table = Buffer.allocUnsafe(tableBytes);
        let off = 0;
        for (let i = 0; i < n; i++) {
          table.writeUInt32LE(off, i * 4);
          off += diagSizeOf[s.firstRow + i];
        }
        table.writeUInt32LE(off, n * 4);
        payloadLen = tableBytes + off;
        if (payloadLen !== s.payloadLen) throw new Error('internal: payload length drift');

        let writePos = pageOffset + BigInt(FRAME_HEADER_SIZE);
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, s.rowCount, payloadLen, 0);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await fh.write(table, 0, tableBytes, Number(writePos));
        crc = crc32Update(CRC_INIT, table);
        writePos += BigInt(tableBytes);

        for (let i = 0; i < n; i++) {
          const size = diagSizeOf[s.firstRow + i];
          let remaining = size;
          let written = 0;
          while (remaining > 0) {
            const take = Math.min(remaining, SCRATCH_SIZE);
            fillDiag(scratch, take, s.firstRow + i, size, opts.seed, written);
            crc = crc32Update(crc, scratch.subarray(0, take));
            await fh.write(scratch, 0, take, Number(writePos));
            writePos += BigInt(take);
            remaining -= take;
            written += take;
          }
        }
        // Rewrite frame header now that the CRC is known.
        encodeFrameHeader(frameHdr, s.columnId, s.codec, s.firstRow, s.rowCount, payloadLen, crc);
        await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
      }

      entries.push({
        pageOffset,
        pageLength: frameLength(payloadLen),
        columnId: s.columnId,
        codec: s.codec,
        firstRow: s.firstRow,
        rowCount: s.rowCount,
        pageCrc32: crc,
        reserved: 0,
      });
    }

    // ---- Catalog page (trusted) -------------------------------------------
    const bodyLen = catalogBodyLength(entries.length);
    const catBody = Buffer.alloc(bodyLen);
    catBody.writeUInt32LE(entries.length, 0);
    for (let i = 0; i < entries.length; i++) encodeCatalogEntry(catBody, i, entries[i]);
    const catCrc = crc32Buffer(catBody);
    const catFrame = Buffer.alloc(FRAME_HEADER_SIZE + bodyLen);
    encodeFrameHeader(catFrame, 0xff, CODEC_CATALOG, 0, entries.length, bodyLen, catCrc);
    catBody.copy(catFrame, FRAME_HEADER_SIZE);
    await fh.write(catFrame, 0, catFrame.length, Number(catalogOffset));

    const totalBytes = Number(catalogOffset) + catFrame.length;
    const header = Buffer.alloc(HEADER_SIZE, 0);
    encodeHeader(header, {
      totalRows: opts.rows,
      dataStart: BigInt(HEADER_SIZE),
      catalogOffset,
      catalogLength: BigInt(catFrame.length),
      catalogCrc32: catCrc,
    });
    header.writeUInt32LE(MAGIC, 0);
    header.writeUInt32LE(FORMAT_VERSION, 4);
    await fh.write(header, 0, HEADER_SIZE, 0);

    const summary: GenerateSummary = {
      ...opts,
      file: outPath,
      bytes: totalBytes,
      pages: entries.length,
      bigDiagPage: { firstRow: 1, rowCount: bigDiagRows, rawBytes: bigRaw },
      smallDiagPage: {
        firstRow: tailFirst,
        rowCount: opts.rows - tailFirst,
        rawBytes: smallRaw,
      },
    };
    return summary;
  } finally {
    await fh.close();
  }
}

function buildBlobPayload(n: number, valueAt: (i: number) => Buffer): Buffer {
  const values: Buffer[] = new Array(n);
  const table = Buffer.allocUnsafe(4 * (n + 1));
  let off = 0;
  for (let i = 0; i < n; i++) {
    table.writeUInt32LE(off, i * 4);
    values[i] = valueAt(i);
    off += values[i].length;
  }
  table.writeUInt32LE(off, n * 4);
  return Buffer.concat([table, ...values], 4 * (n + 1) + off);
}

/**
 * Deterministic diagnostic fill. Bytes span the full 0..255 range (binary
 * safe, NULs included) and are reproducible from (row, size, seed) without
 * storing the 224 MiB anywhere. `offset` continues a blob across chunks.
 */
function fillDiag(scratch: Buffer, take: number, row: number, size: number, seed: number, offset: number): void {
  let x = (Math.imul(row + 1, 0x9e3779b9) ^ Math.imul(seed, 0x85ebca6b) ^ Math.imul(size + 7, 0xc2b2ae35)) >>> 0;
  for (let i = 0; i < take; i++) {
    const pos = offset + i;
    x = (Math.imul(x ^ (x >>> 13), 0x27d4eb2f) + 0x165667b1 + pos) >>> 0;
    scratch[i] = x & 0xff;
  }
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const outPath = args[0];
  if (!outPath) {
    process.stderr.write('usage: generator <archive.lcar> [rows] [bigPageMiB]\n');
    process.exit(2);
  }
  const opts: GenerateOptions = { ...DEFAULT_OPTIONS };
  if (args[1]) opts.rows = Number(args[1]);
  if (args[2]) opts.bigPageBytes = Number(args[2]) * 1024 * 1024;
  const t0 = Date.now();
  const summary = await generateArchive(outPath, opts);
  process.stderr.write(`generated ${outPath} in ${Date.now() - t0} ms\n`);
  process.stdout.write(JSON.stringify(summary, null, 2) + '\n');
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`generator failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
