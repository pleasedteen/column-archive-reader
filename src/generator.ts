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
 * Share of the big diagnostic page's raw bytes owned by a single hit row
 * (192 MiB of 224 MiB). The rest is shared by the page's other rows, one of
 * which (the page's last row) is deliberately not a hit so corruption there
 * can be distinguished from corruption of the hit itself.
 */
export const BIG_ROW_SHARE = 192 / 224;
/** Chunk size used for deterministic diagnostic fill; verification relies on it. */
export const DIAG_FILL_CHUNK = SCRATCH_SIZE;
/** Service of the deliberately non-hit tail row used by the corruption round. */
const TAIL_ROW_SERVICE = 'auth';
const TAIL_ROW_DURATION = 10;

export interface Dataset {
  rows: number;
  targetService: string;
  minDurationMs: number;
  seed: number;
  serviceOf: string[];
  durationOf: Int32Array;
  diagSizeOf: Int32Array;
  bigDiagRows: number;
  bigPageRawBytes: number;
  /** First row of the big page that owns BIG_ROW_SHARE of its values. */
  bigHitRow: number;
  bigHitRawBytes: number;
  /** Last row of the big page; forced to be a non-hit so corruption is isolated. */
  corruptedTailRow: number;
  tailFirstRow: number;
  tailRawBytes: number;
}

/**
 * Derive the entire deterministic dataset without writing anything. Both the
 * generator and the reconciliation replay use this, so expected row values,
 * diagnostic sizes and the oversized hit row are identical by construction.
 */
export function deriveDataset(opts: GenerateOptions): Dataset {
  const rand = mulberry32(opts.seed);
  const serviceOf = new Array<string>(opts.rows);
  const durationOf = new Int32Array(opts.rows);
  const diagSizeOf = new Int32Array(opts.rows);

  serviceOf[0] = opts.targetService;
  durationOf[0] = opts.minDurationMs;
  diagSizeOf[0] = 0;

  const bigDiagRows = Math.min(BIG_DIAG_ROWS, opts.rows - 1);
  const bigPageBudget = Math.round((opts.bigPageBytes * bigDiagRows) / BIG_DIAG_ROWS);

  for (let r = 1; r < opts.rows; r++) {
    serviceOf[r] = SERVICES[Math.floor(rand() * SERVICES.length)];
    durationOf[r] =
      rand() < 0.007 ? opts.minDurationMs + Math.floor(rand() * 500) : 1 + Math.floor(rand() * 900);
    if (r <= bigDiagRows) {
      diagSizeOf[r] = Math.max(1, Math.floor(bigPageBudget / bigDiagRows));
    } else {
      diagSizeOf[r] = 64 + ((r * 37) % 900);
      if (r % 97 === 0) diagSizeOf[r] = 0;
    }
  }

  const bigHitRow = 1;
  const corruptedTailRow = bigDiagRows >= 2 ? bigDiagRows : -1;
  if (bigDiagRows >= 1) {
    serviceOf[bigHitRow] = opts.targetService;
    durationOf[bigHitRow] = opts.minDurationMs;
  }
  if (corruptedTailRow > 0) {
    serviceOf[corruptedTailRow] = TAIL_ROW_SERVICE;
    durationOf[corruptedTailRow] = TAIL_ROW_DURATION;
  }

  // Reconcile the big page to exactly bigPageBudget raw bytes: the oversized
  // hit row takes BIG_ROW_SHARE, the page's other rows share the remainder,
  // with any leftover assigned to the page's final (non-hit) row.
  let bigHitRawBytes = 0;
  if (bigDiagRows >= 1) {
    bigHitRawBytes = Math.round(bigPageBudget * BIG_ROW_SHARE);
    if (bigDiagRows === 1) bigHitRawBytes = bigPageBudget;
    const restRows = bigDiagRows - 1;
    const restBudget = bigPageBudget - bigHitRawBytes;
    if (restRows > 0) {
      const base = Math.floor(restBudget / restRows);
      let assigned = 0;
      for (let r = 2; r <= bigDiagRows; r++) {
        diagSizeOf[r] = base;
        assigned += base;
      }
      const remainder = restBudget - assigned;
      if (remainder < 0) throw new Error('big page reconciliation produced negative size');
      diagSizeOf[bigDiagRows] += remainder;
    }
    diagSizeOf[bigHitRow] = bigHitRawBytes;
  }
  let bigRaw = 0;
  for (let r = 1; r <= bigDiagRows; r++) bigRaw += diagSizeOf[r];
  if (bigRaw !== bigPageBudget) throw new Error('internal: big page budget mismatch');

  const tailFirstRow = bigDiagRows + 1;
  let tailRaw = 0;
  for (let r = tailFirstRow; r < opts.rows; r++) tailRaw += diagSizeOf[r];

  return {
    rows: opts.rows,
    targetService: opts.targetService,
    minDurationMs: opts.minDurationMs,
    seed: opts.seed,
    serviceOf,
    durationOf,
    diagSizeOf,
    bigDiagRows,
    bigPageRawBytes: bigRaw,
    bigHitRow,
    bigHitRawBytes,
    corruptedTailRow,
    tailFirstRow,
    tailRawBytes: tailRaw,
  };
}

/** Yield the deterministic raw bytes of one diagnostic row, chunk by chunk. */
export function* diagChunks(row: number, size: number, seed: number): Generator<Buffer> {
  let offset = 0;
  while (offset < size) {
    const take = Math.min(DIAG_FILL_CHUNK, size - offset);
    const chunk = Buffer.allocUnsafe(take);
    fillDiag(chunk, take, row, size, seed, offset);
    yield chunk;
    offset += take;
  }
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
  bigDiagPage: { firstRow: number; rowCount: number; rawBytes: number; bigRow: number; bigRowBytes: number };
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
  const ds = deriveDataset(opts);
  const { serviceOf, durationOf, diagSizeOf, bigDiagRows } = ds;
  const bigRaw = ds.bigPageRawBytes;
  const smallRaw = ds.tailRawBytes;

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
        // Diagnostic blob page. The big page is streamed chunk by chunk; only
        // one chunk of one row's blob is materialized at a time, so the
        // generator never holds the whole 224 MiB page.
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
          const rowNo = s.firstRow + i;
          const size = diagSizeOf[rowNo];
          for (const piece of diagChunks(rowNo, size, opts.seed)) {
            crc = crc32Update(crc, piece);
            await fh.write(piece, 0, piece.length, Number(writePos));
            writePos += BigInt(piece.length);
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
      bigDiagPage: {
        firstRow: 1,
        rowCount: bigDiagRows,
        rawBytes: ds.bigPageRawBytes,
        bigRow: ds.bigHitRow,
        bigRowBytes: ds.bigHitRawBytes,
      },
      smallDiagPage: {
        firstRow: ds.tailFirstRow,
        rowCount: opts.rows - ds.tailFirstRow,
        rawBytes: ds.tailRawBytes,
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
