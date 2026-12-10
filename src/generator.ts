/**
 * LCAR archive generator.
 *
 * Produces a deterministic three-column archive:
 *   - service names (blob pages, independent paging)
 *   - durationMs    (int64 pages, independent paging)
 *   - diagnostics   (blob pages; one page holds exactly 224 MiB of raw bytes,
 *     ~192 MiB of which belong to a single row)
 *
 * Pages are written in shuffled order and each column is paged independently,
 * so page order on disk is unrelated to row order. Diagnostic sizes and bytes
 * are reproducible from (row, seed) alone — see diagSizeOfRow/createDiagFill —
 * so the replay can verify every returned byte without a sidecar copy.
 */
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

/**
 * Bumped whenever the deterministic content model (diag sizes or fill bytes)
 * changes; the replay regenerates archives whose descriptor predates it.
 */
export const DIAG_MODEL_VERSION = 2;

const SERVICES = ['billing', 'auth', 'gateway', 'search', 'cart', 'notify', 'report', 'ledger'];
const SERVICE_PAGE_ROWS = 5000;
const DURATION_PAGE_ROWS = 4000;
const BIG_DIAG_ROWS = 60_000;
const SCRATCH_SIZE = 256 * 1024;

/**
 * One row of the big diagnostic page carries a single ~192 MiB value: the
 * reader must stream it back out without ever holding it whole. The row takes
 * 6/7 of the page budget plus a deliberately odd extra (not a multiple of 3,
 * so streaming base64 padding is exercised); the other rows share the rest.
 */
const BIG_ROW_SHARE_NUM = 6;
const BIG_ROW_SHARE_DEN = 7;
const BIG_ROW_EXTRA = 12_347;

/** Row index (inside the big diagnostic page) that holds the huge value. */
export function bigRowIndex(opts: GenerateOptions): number {
  const bigDiagRows = Math.min(BIG_DIAG_ROWS, opts.rows - 1);
  return Math.min(7, Math.max(1, bigDiagRows));
}

/**
 * Deterministic diagnostic size model, shared by the generator and the
 * replay's byte-exact verifier. Row 0 is the zero-length anchor row.
 */
export function diagSizeOfRow(row: number, opts: GenerateOptions): number {
  if (row === 0) return 0;
  const bigDiagRows = Math.min(BIG_DIAG_ROWS, opts.rows - 1);
  const bigPageBudget = Math.round((opts.bigPageBytes * bigDiagRows) / BIG_DIAG_ROWS);
  if (row <= bigDiagRows) {
    const payers = Math.max(1, bigDiagRows);
    if (payers === 1) return bigPageBudget;
    const bigRow = bigRowIndex(opts);
    const share = Math.floor((bigPageBudget * BIG_ROW_SHARE_NUM) / BIG_ROW_SHARE_DEN) + BIG_ROW_EXTRA;
    // Keep at least one byte for every other row on the page.
    const bigRowBytes = Math.min(share, bigPageBudget - (payers - 1));
    if (row === bigRow) return bigRowBytes;
    const rest = bigPageBudget - bigRowBytes;
    const base = Math.floor(rest / (payers - 1));
    const remainder = rest - base * (payers - 1);
    const remainderRow = bigDiagRows === bigRow ? 1 : bigDiagRows;
    return base + (row === remainderRow ? remainder : 0);
  }
  let s = 64 + ((row * 37) % 900);
  if (row % 97 === 0) s = 0; // some empty rows on the tail page
  return s;
}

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
  /** Row holding the single ~192 MiB diagnostic value, and its exact size. */
  bigRow: number;
  bigRowBytes: number;
}

/**
 * Diagnostic column deliberately uses three pages with boundaries that do not
 * line up with the other columns:
 *   - anchor page: row 0 alone (zero-length diagnostic, must survive a big-page
 *     corruption so 0-byte-readable stays distinct from "unreadable"),
 *   - big page:    rows 1 .. bigDiagRows (the 224 MiB raw-byte page; one row
 *     holds ~192 MiB of it),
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

  // The row carrying the ~192 MiB diagnostic is forced to be a guaranteed hit
  // (target service, above-threshold duration) on the service page covering
  // row 0, which the corruption plan never touches.
  const bigRow = bigRowIndex(opts);
  if (bigRow >= 1 && bigRow < opts.rows) {
    serviceOf[bigRow] = opts.targetService;
    durationOf[bigRow] = opts.minDurationMs + 257;
  }

  // Diagnostic sizes come straight from the exported deterministic model so
  // the replay can recompute every expected length independently.
  for (let r = 0; r < opts.rows; r++) diagSizeOf[r] = diagSizeOfRow(r, opts);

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
          const row = s.firstRow + i;
          const size = diagSizeOf[row];
          const fill = createDiagFill(row, size, opts.seed);
          let remaining = size;
          while (remaining > 0) {
            const take = Math.min(remaining, SCRATCH_SIZE);
            fillDiagChunk(fill, scratch, take);
            crc = crc32Update(crc, scratch.subarray(0, take));
            await fh.write(scratch, 0, take, Number(writePos));
            writePos += BigInt(take);
            remaining -= take;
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
      bigRow,
      bigRowBytes: diagSizeOf[bigRow] ?? 0,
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
 * storing the 224 MiB anywhere. The state chains across chunks, so the byte
 * stream of a row is independent of the chunk sizes used by writer/verifier.
 */
export interface DiagFill {
  x: number;
  pos: number;
}

export function createDiagFill(row: number, size: number, seed: number): DiagFill {
  return {
    x: (Math.imul(row + 1, 0x9e3779b9) ^ Math.imul(seed, 0x85ebca6b) ^ Math.imul(size + 7, 0xc2b2ae35)) >>> 0,
    pos: 0,
  };
}

export function fillDiagChunk(state: DiagFill, out: Buffer, take: number): void {
  let x = state.x;
  let pos = state.pos;
  for (let i = 0; i < take; i++) {
    x = (Math.imul(x ^ (x >>> 13), 0x27d4eb2f) + 0x165667b1 + pos) >>> 0;
    out[i] = x & 0xff;
    pos++;
  }
  state.x = x;
  state.pos = pos;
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
