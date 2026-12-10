/**
 * Deterministic reconciliation scenario for the replacement-page fix.
 *
 * Shape (matches the acceptance brief):
 *   - 66,000 rows, target service `billing`, threshold 1300 ms;
 *   - the deterministic service/duration distribution yields only a few dozen
 *     returned (hit) rows;
 *   - the diagnostic column has an anchor page (row 0, zero bytes), a big
 *     page covering rows 1..60000 whose raw payload is exactly 224 MiB and
 *     is almost entirely ONE hit row (row `giantRow`, ~220 MiB), and a small
 *     tail page covering the remaining rows;
 *   - `buildReplacedCopy` then swaps the big frame for an equal-length
 *     SELF-CONSISTENT old page (same geometry/offset table, different bytes
 *     and its own valid frame CRC). The trusted catalog in the copy still
 *     records the original CRC, so the reader's catalog anchor must reject it.
 *
 * All heavy byte production is streamed in 1 MiB pieces; the generator never
 * holds the 224 MiB page in memory. Expected per-hit-row SHA-256 digests are
 * recorded while writing so the replay can verify the JSON interface
 * end-to-end without regenerating content.
 */
import { copyFile, open, writeFile } from 'node:fs/promises';
import { createHash, type Hash } from 'node:crypto';
import { mulberry32 } from './generator';
import {
  COLUMN_DIAG,
  COLUMN_DURATION,
  COLUMN_SERVICE,
  CODEC_BLOB_TABLE,
  CODEC_CATALOG,
  CODEC_INT64_TABLE,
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
import { ArchiveReader } from './reader';

export const SCENARIO = {
  rows: 66_000,
  servicePageRows: 5000,
  durationPageRows: 4000,
  bigFirstRow: 1,
  bigRowCount: 60_000, // rows 1..60000
  giantRow: 1,
  bigRawBytes: 224 * 1024 * 1024,
  smallBigRowBytes: 64,
  targetService: 'billing',
  minDurationMs: 1300,
  seed: 20261210,
} as const;

const SERVICES = ['billing', 'auth', 'gateway', 'search', 'cart', 'notify', 'report', 'ledger'];
const SCRATCH_SIZE = 1024 * 1024;

export type PatternVariant = 'new' | 'old';

/** Deterministic binary-safe fill byte for global-within-row position `pos`. */
export function patternByte(pos: number, variant: PatternVariant): number {
  const salt = variant === 'new' ? 0x5a : 0xa5;
  const mul = variant === 'new' ? 31 : 17;
  return (Math.imul(pos, mul) + salt + (pos >>> 8)) & 0xff;
}

function fillPattern(scratch: Buffer, take: number, variant: PatternVariant, offset: number): void {
  for (let i = 0; i < take; i++) {
    scratch[i] = patternByte(offset + i, variant);
  }
}

export interface ExpectedDiag {
  bytes: number;
  sha256: string;
}

export interface ScenarioSummary {
  file: string;
  metaFile: string;
  rows: number;
  service: string;
  minDurationMs: number;
  hitRows: number[];
  giantRow: number;
  giantBytes: number;
  giantSha256: string;
  bigPageOffset: bigint;
  bigPageFirstRow: number;
  bigPageRowCount: number;
  expectedDiag: Record<number, ExpectedDiag>;
}

/** Derive the same deterministic service/duration data as the main generator. */
function deriveColumns(): { serviceOf: string[]; durationOf: Int32Array; hitRows: number[] } {
  const rand = mulberry32(SCENARIO.seed);
  const serviceOf = new Array<string>(SCENARIO.rows);
  const durationOf = new Int32Array(SCENARIO.rows);
  serviceOf[0] = SCENARIO.targetService;
  durationOf[0] = SCENARIO.minDurationMs;
  for (let r = 1; r < SCENARIO.rows; r++) {
    serviceOf[r] = SERVICES[Math.floor(rand() * SERVICES.length)];
    durationOf[r] =
      rand() < 0.007 ? SCENARIO.minDurationMs + Math.floor(rand() * 500) : 1 + Math.floor(rand() * 900);
  }
  // Force the giant diagnostic row to be a definite target-service hit.
  serviceOf[SCENARIO.giantRow] = SCENARIO.targetService;
  durationOf[SCENARIO.giantRow] = SCENARIO.minDurationMs + 7;

  const hitRows: number[] = [];
  for (let r = 0; r < SCENARIO.rows; r++) {
    if (serviceOf[r] === SCENARIO.targetService && durationOf[r] >= SCENARIO.minDurationMs) {
      hitRows.push(r);
    }
  }
  return { serviceOf, durationOf, hitRows };
}

/** Per-row diagnostic sizes for the three diag pages. */
function diagSizes(): Int32Array {
  const sizes = new Int32Array(SCENARIO.rows);
  sizes[0] = 0; // anchor page: row 0 zero-length
  const giantBytes = SCENARIO.bigRawBytes - (SCENARIO.bigRowCount - 1) * SCENARIO.smallBigRowBytes;
  for (let i = 0; i < SCENARIO.bigRowCount; i++) {
    sizes[SCENARIO.bigFirstRow + i] = SCENARIO.smallBigRowBytes;
  }
  sizes[SCENARIO.giantRow] = giantBytes; // almost the whole 224 MiB page
  for (let r = SCENARIO.bigFirstRow + SCENARIO.bigRowCount; r < SCENARIO.rows; r++) {
    sizes[r] = 64 + ((r * 37) % 900);
    if (r % 97 === 0) sizes[r] = 0;
  }
  return sizes;
}

interface FrameWriter {
  writePayload: (buf: Buffer) => Promise<void>;
}

async function writeFrame(
  fh: Awaited<ReturnType<typeof open>>,
  cursor: { value: bigint },
  hdr: Buffer,
  col: number,
  codec: number,
  firstRow: number,
  n: number,
  payloadLen: number,
  writeBody: (w: FrameWriter) => Promise<void>,
  entries: CatalogEntry[],
): Promise<bigint> {
  const pageOffset = cursor.value;
  const bodyStart = pageOffset + BigInt(FRAME_HEADER_SIZE);
  let crc = CRC_INIT;
  let pos = 0;
  const writePayload = async (buf: Buffer): Promise<void> => {
    crc = crc32Update(crc, buf);
    const res = await fh.write(buf, 0, buf.length, Number(bodyStart + BigInt(pos)));
    if (res.bytesWritten !== buf.length) throw new Error('short frame payload write');
    pos += buf.length;
  };
  // Header placeholder (CRC rewritten once the body checksum is known).
  encodeFrameHeader(hdr, col, codec, firstRow, n, payloadLen, 0);
  await fh.write(hdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
  await writeBody({ writePayload });
  if (pos !== payloadLen) throw new Error(`frame payload length drift: ${pos} != ${payloadLen}`);
  encodeFrameHeader(hdr, col, codec, firstRow, n, payloadLen, crc >>> 0);
  await fh.write(hdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
  entries.push({
    pageOffset,
    pageLength: frameLength(payloadLen),
    columnId: col,
    codec,
    firstRow,
    rowCount: n,
    pageCrc32: crc >>> 0,
    reserved: 0,
  });
  cursor.value += frameLength(payloadLen);
  return pageOffset;
}

export async function buildGiantScenario(outPath: string): Promise<ScenarioSummary> {
  const { serviceOf, durationOf, hitRows } = deriveColumns();
  const sizes = diagSizes();
  const giantBytes = sizes[SCENARIO.giantRow];

  let bigRaw = 0;
  for (let i = 0; i < SCENARIO.bigRowCount; i++) bigRaw += sizes[SCENARIO.bigFirstRow + i];
  if (bigRaw !== SCENARIO.bigRawBytes) throw new Error(`big page raw bytes ${bigRaw} != ${SCENARIO.bigRawBytes}`);

  const expectedDiag: Record<number, ExpectedDiag> = {};
  const rowHashers = new Map<number, Hash>();
  for (const r of hitRows) rowHashers.set(r, createHash('sha256'));

  const fh = await open(outPath, 'w');
  const hdr = Buffer.alloc(FRAME_HEADER_SIZE);
  const scratch = Buffer.alloc(SCRATCH_SIZE);
  const entries: CatalogEntry[] = [];
  const cursor = { value: BigInt(HEADER_SIZE) };
  let bigPageOffset = 0n;

  try {
    await fh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0);

    // Service pages.
    for (let start = 0; start < SCENARIO.rows; start += SCENARIO.servicePageRows) {
      const n = Math.min(SCENARIO.servicePageRows, SCENARIO.rows - start);
      const table = Buffer.allocUnsafe(4 * (n + 1));
      const parts: Buffer[] = [];
      let off = 0;
      for (let i = 0; i < n; i++) {
        table.writeUInt32LE(off, i * 4);
        const name = Buffer.from(serviceOf[start + i], 'utf8');
        parts.push(name);
        off += name.length;
      }
      table.writeUInt32LE(off, n * 4);
      const payload = Buffer.concat([table, ...parts], 4 * (n + 1) + off);
      await writeFrame(
        fh, cursor, hdr, COLUMN_SERVICE, CODEC_BLOB_TABLE, start, n, payload.length,
        async (w) => { await w.writePayload(payload); }, entries,
      );
    }

    // Duration pages.
    for (let start = 0; start < SCENARIO.rows; start += SCENARIO.durationPageRows) {
      const n = Math.min(SCENARIO.durationPageRows, SCENARIO.rows - start);
      const payload = Buffer.allocUnsafe(8 * n);
      const view = new DataView(payload.buffer, payload.byteOffset, payload.length);
      for (let i = 0; i < n; i++) view.setBigInt64(i * 8, BigInt(durationOf[start + i]), true);
      await writeFrame(
        fh, cursor, hdr, COLUMN_DURATION, CODEC_INT64_TABLE, start, n, payload.length,
        async (w) => { await w.writePayload(payload); }, entries,
      );
    }

    // Anchor diag page: row 0, one zero-length blob.
    {
      const table = Buffer.alloc(8);
      table.writeUInt32LE(0, 0);
      table.writeUInt32LE(0, 4);
      await writeFrame(
        fh, cursor, hdr, COLUMN_DIAG, CODEC_BLOB_TABLE, 0, 1, table.length,
        async (w) => { await w.writePayload(table); }, entries,
      );
    }

    // Big diag page (rows 1..bigRowCount): table + streamed values.
    {
      const n = SCENARIO.bigRowCount;
      const tableBytes = 4 * (n + 1);
      const table = Buffer.allocUnsafe(tableBytes);
      let off = 0;
      for (let i = 0; i < n; i++) {
        table.writeUInt32LE(off, i * 4);
        off += sizes[SCENARIO.bigFirstRow + i];
      }
      table.writeUInt32LE(off, n * 4);
      const payloadLen = tableBytes + SCENARIO.bigRawBytes;
      bigPageOffset = await writeFrame(
        fh, cursor, hdr, COLUMN_DIAG, CODEC_BLOB_TABLE, SCENARIO.bigFirstRow, n, payloadLen,
        async (w) => {
          await w.writePayload(table);
          for (let i = 0; i < n; i++) {
            const row = SCENARIO.bigFirstRow + i;
            const size = sizes[row];
            const hasher = rowHashers.get(row);
            let written = 0;
            while (written < size) {
              const take = Math.min(scratch.length, size - written);
              fillPattern(scratch, take, 'new', written);
              const piece = scratch.subarray(0, take);
              hasher?.update(piece);
              await w.writePayload(piece);
              written += take;
            }
          }
        },
        entries,
      );
    }

    // Tail diag page.
    {
      const first = SCENARIO.bigFirstRow + SCENARIO.bigRowCount;
      const n = SCENARIO.rows - first;
      const tableBytes = 4 * (n + 1);
      const table = Buffer.allocUnsafe(tableBytes);
      let off = 0;
      for (let i = 0; i < n; i++) {
        table.writeUInt32LE(off, i * 4);
        off += sizes[first + i];
      }
      table.writeUInt32LE(off, n * 4);
      const payloadLen = tableBytes + off;
      await writeFrame(
        fh, cursor, hdr, COLUMN_DIAG, CODEC_BLOB_TABLE, first, n, payloadLen,
        async (w) => {
          await w.writePayload(table);
          for (let i = 0; i < n; i++) {
            const row = first + i;
            const size = sizes[row];
            const hasher = rowHashers.get(row);
            let written = 0;
            while (written < size) {
              const take = Math.min(scratch.length, size - written);
              fillPattern(scratch, take, 'new', written);
              const piece = scratch.subarray(0, take);
              hasher?.update(piece);
              await w.writePayload(piece);
              written += take;
            }
          }
        },
        entries,
      );
    }

    // Catalog page (trusted, last).
    const bodyLen = catalogBodyLength(entries.length);
    const catBody = Buffer.alloc(bodyLen);
    catBody.writeUInt32LE(entries.length, 0);
    entries.forEach((e, i) => encodeCatalogEntry(catBody, i, e));
    const catCrc = crc32Buffer(catBody);
    const catFrame = Buffer.alloc(FRAME_HEADER_SIZE + bodyLen);
    encodeFrameHeader(catFrame, 0xff, CODEC_CATALOG, 0, entries.length, bodyLen, catCrc);
    catBody.copy(catFrame, FRAME_HEADER_SIZE);
    const catalogOffset = cursor.value;
    await fh.write(catFrame, 0, catFrame.length, Number(catalogOffset));

    const header = Buffer.alloc(HEADER_SIZE, 0);
    encodeHeader(header, {
      totalRows: SCENARIO.rows,
      dataStart: BigInt(HEADER_SIZE),
      catalogOffset,
      catalogLength: BigInt(catFrame.length),
      catalogCrc32: catCrc,
    });
    header.writeUInt32LE(MAGIC, 0);
    await fh.write(header, 0, HEADER_SIZE, 0);
  } finally {
    await fh.close();
  }

  // Finalize every hit-row digest (each hasher is fed only its own row).
  for (const r of hitRows) {
    const hasher = rowHashers.get(r);
    if (!hasher) throw new Error(`missing diagnostic hasher for hit row ${r}`);
    expectedDiag[r] = { bytes: sizes[r], sha256: hasher.digest('hex') };
  }
  const giantSha256 = expectedDiag[SCENARIO.giantRow].sha256;
  const metaFile = outPath.replace(/\.lcar$/, '') + '.scenario-meta.json';
  const meta = {
    scenario: 'giant-replacement-v1',
    rows: SCENARIO.rows,
    service: SCENARIO.targetService,
    minDurationMs: SCENARIO.minDurationMs,
    giantRow: SCENARIO.giantRow,
    giantBytes,
    giantSha256,
    bigPageOffset: bigPageOffset.toString(),
    bigPageFirstRow: SCENARIO.bigFirstRow,
    bigPageRowCount: SCENARIO.bigRowCount,
    hitRows,
    expectedDiag,
  };
  await writeFile(metaFile, JSON.stringify(meta));

  return {
    file: outPath,
    metaFile,
    rows: SCENARIO.rows,
    service: SCENARIO.targetService,
    minDurationMs: SCENARIO.minDurationMs,
    hitRows,
    giantRow: SCENARIO.giantRow,
    giantBytes,
    giantSha256,
    bigPageOffset,
    bigPageFirstRow: SCENARIO.bigFirstRow,
    bigPageRowCount: SCENARIO.bigRowCount,
    expectedDiag,
  };
}

export interface ReplacementPlan {
  replacedFile: string;
  pageOffset: bigint;
  pageLength: bigint;
  firstRow: number;
  rowCount: number;
  catalogCrc32: number;
  replacementCrc32: number;
}

/**
 * Copy the intact scenario archive and overwrite its big diag frame with an
 * equal-length old-style frame: identical geometry/offset table, OLD pattern
 * value bytes and a correct CRC over the old payload (the frame therefore
 * passes its own validation). The copy's trusted catalog is untouched and
 * still carries the original page CRC.
 */
export async function buildReplacedCopy(intactPath: string, replacedPath: string): Promise<ReplacementPlan> {
  await copyFile(intactPath, replacedPath);

  const reader = await ArchiveReader.open(intactPath);
  let entry: CatalogEntry;
  try {
    const { segments } = await reader.loadCatalog();
    const big = segments[COLUMN_DIAG]
      .filter((s) => s.entry.firstRow === SCENARIO.bigFirstRow)
      .sort((a, b) => Number(b.entry.pageLength - a.entry.pageLength))[0];
    if (!big) throw new Error('scenario big diag page not found');
    entry = big.entry;
  } finally {
    await reader.close();
  }

  const n = entry.rowCount;
  const offsetsBytes = 4 * (n + 1);
  const src = await open(intactPath, 'r');
  const dst = await open(replacedPath, 'r+');
  const scratch = Buffer.alloc(SCRATCH_SIZE);
  const hdr = Buffer.alloc(FRAME_HEADER_SIZE);
  try {
    // Reuse the exact offset table so the replacement frame is equal-length
    // and has the same row geometry (an "old page" of the same shape).
    const table = Buffer.allocUnsafe(offsetsBytes);
    const tr = await src.read(table, 0, offsetsBytes, entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
    if (tr.bytesRead !== offsetsBytes) throw new Error('short offset table read');

    const pagePos = Number(entry.pageOffset);
    const payloadLen = Number(entry.pageLength) - FRAME_HEADER_SIZE;
    let crc = CRC_INIT;
    crc = crc32Update(crc, table);

    // Write the placeholder frame header (CRC rewritten after the body),
    // then the reused offset table and the OLD pattern value bytes.
    encodeFrameHeader(hdr, COLUMN_DIAG, CODEC_BLOB_TABLE, entry.firstRow, n, payloadLen, 0);
    await dst.write(hdr, 0, FRAME_HEADER_SIZE, pagePos);
    await dst.write(table, 0, offsetsBytes, pagePos + FRAME_HEADER_SIZE);

    const valuesLen = payloadLen - offsetsBytes;
    let valuePos = 0; // position inside the value region
    for (let i = 0; i < n; i++) {
      const rowStart = table.readUInt32LE(i * 4);
      const rowEnd = table.readUInt32LE((i + 1) * 4);
      const rowSize = rowEnd - rowStart;
      let rowWritten = 0;
      while (rowWritten < rowSize) {
        const take = Math.min(scratch.length, rowSize - rowWritten);
        fillPattern(scratch, take, 'old', rowWritten);
        const piece = scratch.subarray(0, take);
        crc = crc32Update(crc, piece);
        const writePos = pagePos + FRAME_HEADER_SIZE + offsetsBytes + valuePos;
        const wr = await dst.write(piece, 0, take, writePos);
        if (wr.bytesWritten !== take) throw new Error('short old-page value write');
        valuePos += take;
        rowWritten += take;
      }
    }
    if (valuePos !== valuesLen) throw new Error(`old value region length drift ${valuePos} != ${valuesLen}`);

    // Rewrite the frame header with the OLD payload's valid CRC: the replaced
    // page is internally self-consistent ("页自身校验通过").
    encodeFrameHeader(hdr, COLUMN_DIAG, CODEC_BLOB_TABLE, entry.firstRow, n, payloadLen, crc >>> 0);
    await dst.write(hdr, 0, FRAME_HEADER_SIZE, pagePos);

    return {
      replacedFile: replacedPath,
      pageOffset: entry.pageOffset,
      pageLength: entry.pageLength,
      firstRow: entry.firstRow,
      rowCount: n,
      catalogCrc32: entry.pageCrc32 >>> 0,
      replacementCrc32: crc >>> 0,
    };
  } finally {
    await src.close();
    await dst.close();
  }
}
