/**
 * LCAR archive generator.
 *
 * Produces a deterministic three-column archive:
 *   - service names (blob pages, independent paging)
 *   - durationMs    (int64 pages, independent paging)
 *   - diagnostics   (blob pages; every row is normally a stored, unencrypted,
 *                    single-volume ZIP package holding named attachments;
 *                    one query-returned row carries a exactly 192 MiB member)
 *
 * Pages are written in shuffled order and each column is paged independently,
 * so page order on disk is unrelated to row order. A companion
 * `<archive>.source.json` records the scenario fixtures, the giant member's
 * CRC/SHA-256 and every option, for independent replay verification.
 *
 * Deliberate per-row ZIP fixtures inside the otherwise CRC-valid LCAR pages:
 *   row 101 giant   : `trace.bin` = 192 MiB (present, streamed over HTTP)
 *   row 102 empty   : `trace.bin` is a zero-length member (empty, readable)
 *   row 103 missing : ZIP has no `trace.bin` member (missing)
 *   row 104 trunc   : ZIP is cut before its central directory (truncated pkg)
 *   row 105 corrupt : valid ZIP directory, one member data byte flipped so
 *                     the ZIP member CRC-32 fails (member corruption)
 * All five rows are forced to service=billing / duration=1300 so the default
 * filter returns them in every replay round.
 */
import { open } from 'node:fs/promises';
import { writeFile } from 'node:fs/promises';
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
import { CRC_INIT, crc32Buffer, crc32FileRange } from './crc';
import { buildStoredZip, storedZipSize } from './zip';
import { writeStoredZipStream, type StreamZipMember } from './zip-writer';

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

export const SCENARIO_VERSION = 'zip-attachments-v2';
export const CANONICAL_ATTACHMENT = 'trace.bin';
export const META_ATTACHMENT = 'meta.json';

export const GIANT_ROW = 101;
export const EMPTY_FIXTURE_ROW = 102;
export const MISSING_FIXTURE_ROW = 103;
export const TRUNCATED_FIXTURE_ROW = 104;
export const CORRUPT_FIXTURE_ROW = 105;
export const GIANT_ATTACHMENT_BYTES = 192 * 1024 * 1024; // 201,326,592
const GIANT_META_BYTES = 96;
const EMPTY_META_BYTES = 80;
const MISSING_OTHER_BYTES = 128;
const TRUNC_FULL_TRACE_BYTES = 2048;
const TRUNC_TAIL_CUT = 200; // removes EOCD + central directory and part of data
const CORRUPT_TRACE_BYTES = 512;
const SCENARIO_MIN_ROWS = 10_000;

export interface FixtureExpectation {
  row: number;
  name: string;
  status: 'present' | 'empty' | 'missing' | 'unreadable';
  size?: number;
  reasonIncludes?: string;
}

/** Exact per-row expectations consumed by the replay verification. */
export const FIXTURE_EXPECTATIONS: FixtureExpectation[] = [
  { row: GIANT_ROW, name: CANONICAL_ATTACHMENT, status: 'present', size: GIANT_ATTACHMENT_BYTES },
  { row: EMPTY_FIXTURE_ROW, name: CANONICAL_ATTACHMENT, status: 'empty', size: 0 },
  { row: MISSING_FIXTURE_ROW, name: CANONICAL_ATTACHMENT, status: 'missing' },
  { row: TRUNCATED_FIXTURE_ROW, name: CANONICAL_ATTACHMENT, status: 'unreadable', reasonIncludes: 'truncated' },
  { row: CORRUPT_FIXTURE_ROW, name: CANONICAL_ATTACHMENT, status: 'unreadable', reasonIncludes: 'CRC' },
];

const SERVICES = ['billing', 'auth', 'gateway', 'search', 'cart', 'notify', 'report', 'ledger'];
const SERVICE_PAGE_ROWS = 5000;
const DURATION_PAGE_ROWS = 4000;
const BIG_DIAG_ROWS = 60_000;
const SCRATCH_SIZE = 256 * 1024;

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

export interface GiantManifest {
  row: number;
  name: string;
  size: number;
  crc32: number;
  sha256: string;
}

export interface SourceManifest {
  version: string;
  options: GenerateOptions;
  file: string;
  bytes: number;
  pages: number;
  canonicalName: string;
  scenarioRows: {
    giant: number;
    empty: number;
    missing: number;
    truncated: number;
    corruptMember: number;
    anchorEmptyDiag: number;
  };
  giant: GiantManifest | null;
}

export interface GenerateSummary extends GenerateOptions {
  file: string;
  bytes: number;
  pages: number;
  bigDiagPage: { firstRow: number; rowCount: number; rawBytes: number };
  smallDiagPage: { firstRow: number; rowCount: number; rawBytes: number };
  manifestPath: string;
  manifest: SourceManifest;
}

type DiagWritePlan =
  | { kind: 'buffer'; data: Buffer }
  | { kind: 'zip-row'; row: number; seed: number; members: { name: string; size: number }[] }
  | { kind: 'zip-stream'; members: StreamZipMember[] };

interface DiagPlan {
  sizes: number[]; // indexed by absolute row
  writers: Map<number, DiagWritePlan>;
  giant: GiantManifest | null;
}

/**
 * Deterministic diagnostic fill. Bytes span the full 0..255 range (binary
 * safe, NULs included) and are reproducible from (row, size, seed) without
 * storing the 224 MiB anywhere. `offset` continues a blob across chunks.
 */
export function fillDiag(scratch: Buffer, take: number, row: number, size: number, seed: number, offset: number): void {
  let x = (Math.imul(row + 1, 0x9e3779b9) ^ Math.imul(seed, 0x85ebca6b) ^ Math.imul(size + 7, 0xc2b2ae35)) >>> 0;
  for (let i = 0; i < take; i++) {
    const pos = offset + i;
    x = (Math.imul(x ^ (x >>> 13), 0x27d4eb2f) + 0x165667b1 + pos) >>> 0;
    scratch[i] = x & 0xff;
  }
}

function diagFill(row: number, size: number, seed: number): StreamZipMember['fill'] {
  return (scratch, take, written) => fillDiag(scratch, take, row, size, seed, written);
}

function deterministicBytes(size: number, row: number, seed: number): Buffer {
  const buf = Buffer.allocUnsafe(size);
  for (let off = 0; off < size; off += SCRATCH_SIZE) {
    const take = Math.min(SCRATCH_SIZE, size - off);
    fillDiag(buf.subarray(off, off + take), take, row, size, seed, off);
  }
  return buf;
}

/**
 * Build the per-row diagnostic plans for the big diag page (rows 1..bigRows).
 * The sum of blob sizes is reconciled exactly to `bigPageBudget` so the page
 * stays the advertised 224 MiB value region.
 */
function planBigDiagnostics(opts: GenerateOptions, bigRows: number, bigPageBudget: number): DiagPlan {
  const sizes = new Array<number>(opts.rows).fill(0);
  const writers = new Map<number, DiagWritePlan>();
  const fullScenario = opts.rows >= SCENARIO_MIN_ROWS && bigRows >= BIG_DIAG_ROWS - 1;
  const giantSize = fullScenario
    ? Math.min(GIANT_ATTACHMENT_BYTES, bigPageBudget - 16 * 1024 * 1024)
    : 0;

  // ---- Fixed fixture rows (only in the full 66k scenario) -----------------
  if (fullScenario) {
    // Row 101: the 192 MiB canonical attachment via the streaming writer
    // (this single row must never be materialised as one Buffer).
    const giantMembers: StreamZipMember[] = [
      {
        name: CANONICAL_ATTACHMENT,
        size: giantSize,
        fill: diagFill(GIANT_ROW, giantSize, opts.seed),
        hashSha256: true,
      },
      { name: META_ATTACHMENT, size: GIANT_META_BYTES, fill: diagFill(GIANT_ROW, GIANT_META_BYTES, opts.seed) },
    ];
    sizes[GIANT_ROW] = storedZipSize(giantMembers.map((m) => ({ name: m.name, size: m.size })));
    writers.set(GIANT_ROW, { kind: 'zip-stream', members: giantMembers });

    // Row 102: canonical member exists but is zero-length.
    const emptySpecs = [
      { name: CANONICAL_ATTACHMENT, size: 0 },
      { name: META_ATTACHMENT, size: EMPTY_META_BYTES },
    ];
    sizes[EMPTY_FIXTURE_ROW] = storedZipSize(emptySpecs);
    writers.set(EMPTY_FIXTURE_ROW, { kind: 'zip-row', row: EMPTY_FIXTURE_ROW, seed: opts.seed, members: emptySpecs });

    // Row 103: package with other members only -> canonical name missing.
    const missingSpecs = [
      { name: 'other.log', size: MISSING_OTHER_BYTES },
      { name: META_ATTACHMENT, size: EMPTY_META_BYTES },
    ];
    sizes[MISSING_FIXTURE_ROW] = storedZipSize(missingSpecs);
    writers.set(MISSING_FIXTURE_ROW, { kind: 'zip-row', row: MISSING_FIXTURE_ROW, seed: opts.seed, members: missingSpecs });

    // Row 104: a valid ZIP prefix cut before its central directory.
    const truncZip = buildStoredZip([
      { name: CANONICAL_ATTACHMENT, data: deterministicBytes(TRUNC_FULL_TRACE_BYTES, TRUNCATED_FIXTURE_ROW, opts.seed) },
      { name: META_ATTACHMENT, data: deterministicBytes(EMPTY_META_BYTES, TRUNCATED_FIXTURE_ROW, opts.seed) },
    ]);
    const truncated = truncZip.buffer.subarray(0, truncZip.buffer.length - TRUNC_TAIL_CUT);
    sizes[TRUNCATED_FIXTURE_ROW] = truncated.length;
    writers.set(TRUNCATED_FIXTURE_ROW, { kind: 'buffer', data: Buffer.from(truncated) });

    // Row 105: structurally valid ZIP whose member data contradicts its CRC.
    const corruptZip = buildStoredZip([
      { name: CANONICAL_ATTACHMENT, data: deterministicBytes(CORRUPT_TRACE_BYTES, CORRUPT_FIXTURE_ROW, opts.seed) },
      { name: META_ATTACHMENT, data: deterministicBytes(EMPTY_META_BYTES, CORRUPT_FIXTURE_ROW, opts.seed) },
    ]);
    const traceLayout = corruptZip.members.find((m) => m.name === CANONICAL_ATTACHMENT)!;
    corruptZip.buffer[traceLayout.dataStart + 7] ^= 0xff;
    sizes[CORRUPT_FIXTURE_ROW] = corruptZip.buffer.length;
    writers.set(CORRUPT_FIXTURE_ROW, { kind: 'buffer', data: corruptZip.buffer });
  }

  // ---- Ordinary big-page rows: small two-member ZIPs ---------------------
  const fixtureRows = new Set<number>(
    fullScenario ? [GIANT_ROW, EMPTY_FIXTURE_ROW, MISSING_FIXTURE_ROW, TRUNCATED_FIXTURE_ROW, CORRUPT_FIXTURE_ROW] : [],
  );
  const payerRow = bigRows; // reconcile the byte budget onto the last big row
  const initialTrace = new Map<number, number>();
  let planned = 0;
  for (let r = 1; r <= bigRows; r++) {
    if (fixtureRows.has(r)) {
      planned += sizes[r];
      continue;
    }
    const traceSize = 64 + ((r * 31) % 200);
    const metaSize = 32 + (r % 48);
    initialTrace.set(r, traceSize);
    sizes[r] = storedZipSize([
      { name: CANONICAL_ATTACHMENT, size: traceSize },
      { name: META_ATTACHMENT, size: metaSize },
    ]);
    planned += sizes[r];
  }

  // Reconcile the total value region to exactly bigPageBudget by growing the
  // payer's canonical member. The default scenario leaves a positive delta.
  let delta = bigPageBudget - planned;
  if (delta < 0) {
    // Defensive scaling for unusual tiny budgets: shrink ordinary members by
    // rebuilding with zero-ish sizes is not enough because ZIP overhead is
    // fixed; fall back to minimal members and re-evaluate once.
    for (let r = 1; r <= bigRows && delta < 0; r++) {
      if (fixtureRows.has(r)) continue;
      const metaSize = 0;
      const traceSize = 0;
      const next = storedZipSize([
        { name: CANONICAL_ATTACHMENT, size: traceSize },
        { name: META_ATTACHMENT, size: metaSize },
      ]);
      delta += sizes[r] - next;
      sizes[r] = next;
      initialTrace.set(r, traceSize);
    }
  }
  if (delta < 0) throw new Error('big diagnostic page budget too small for ZIP packages');

  const payerTrace = (initialTrace.get(payerRow) ?? 0) + delta;
  const payerMeta = 32 + (payerRow % 48);
  sizes[payerRow] = storedZipSize([
    { name: CANONICAL_ATTACHMENT, size: payerTrace },
    { name: META_ATTACHMENT, size: payerMeta },
  ]);

  // Build writer plans for all ordinary zip rows (the payer gets its
  // reconciled size; fixture rows were already registered). Each small row is
  // materialised as one ZIP Buffer during serialization and written in a
  // single syscall.
  for (let r = 1; r <= bigRows; r++) {
    if (writers.has(r)) continue;
    if (r === payerRow) {
      writers.set(r, {
        kind: 'zip-row',
        row: r,
        seed: opts.seed,
        members: [
          { name: CANONICAL_ATTACHMENT, size: payerTrace },
          { name: META_ATTACHMENT, size: payerMeta },
        ],
      });
    } else {
      const traceSize = initialTrace.get(r) ?? 0;
      const metaSize = 32 + (r % 48);
      writers.set(r, {
        kind: 'zip-row',
        row: r,
        seed: opts.seed,
        members: [
          { name: CANONICAL_ATTACHMENT, size: traceSize },
          { name: META_ATTACHMENT, size: metaSize },
        ],
      });
    }
  }

  let sum = 0;
  for (let r = 1; r <= bigRows; r++) sum += sizes[r];
  if (sum !== bigPageBudget) {
    throw new Error(`internal: big diag budget reconciliation ${sum} !== ${bigPageBudget}`);
  }

  // Giant manifest info is filled in by the writer during page serialization.
  return { sizes, writers, giant: null };
}

/** Plan the tail diag page (rows after the big page): small ZIPs. */
function planTailDiagnostics(opts: GenerateOptions, tailFirst: number): { sizes: number[]; writers: Map<number, DiagWritePlan>; rawBytes: number } {
  const sizes = new Array<number>(opts.rows).fill(0);
  const writers = new Map<number, DiagWritePlan>();
  let raw = 0;
  for (let r = tailFirst; r < opts.rows; r++) {
    let traceSize = 64 + ((r * 37) % 900);
    if (r % 97 === 0) traceSize = 0; // some tail rows carry an empty attachment
    const metaSize = 32 + (r % 48);
    sizes[r] = storedZipSize([
      { name: CANONICAL_ATTACHMENT, size: traceSize },
      { name: META_ATTACHMENT, size: metaSize },
    ]);
    writers.set(r, {
      kind: 'zip-row',
      row: r,
      seed: opts.seed,
      members: [
        { name: CANONICAL_ATTACHMENT, size: traceSize },
        { name: META_ATTACHMENT, size: metaSize },
      ],
    });
    raw += sizes[r];
  }
  return { sizes, writers, rawBytes: raw };
}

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
  // Anchor page: row 0, one zero-length RAW blob (not a ZIP): the existing
  // empty-but-readable anchor must stay distinct from "unreadable".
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

  // ---- Pass 1: derive the deterministic service/duration dataset ----------
  const serviceOf = new Array<string>(opts.rows);
  const durationOf = new Int32Array(opts.rows);

  // Row 0 is forced: target service, threshold duration, EMPTY raw diag.
  serviceOf[0] = opts.targetService;
  durationOf[0] = opts.minDurationMs;

  const bigDiagRows = Math.min(BIG_DIAG_ROWS, opts.rows - 1);
  const bigPageBudget = Math.round((opts.bigPageBytes * bigDiagRows) / BIG_DIAG_ROWS);

  for (let r = 1; r < opts.rows; r++) {
    serviceOf[r] = SERVICES[Math.floor(rand() * SERVICES.length)];
    // ~0.7% of rows are long-running; combined with the 1/8 service share this
    // yields a few dozen hits for a target-service threshold query.
    durationOf[r] =
      rand() < 0.007 ? opts.minDurationMs + Math.floor(rand() * 500) : 1 + Math.floor(rand() * 900);
  }

  // Force the ZIP fixture rows onto the target filter so every replay round
  // can exercise all four attachment statuses by exact row.
  const fixtureRows = [GIANT_ROW, EMPTY_FIXTURE_ROW, MISSING_FIXTURE_ROW, TRUNCATED_FIXTURE_ROW, CORRUPT_FIXTURE_ROW];
  for (const r of fixtureRows) {
    if (r < opts.rows) {
      serviceOf[r] = opts.targetService;
      durationOf[r] = opts.minDurationMs;
    }
  }

  // ---- Diagnostic ZIP plans (sizes reconciled to the page byte budget) -----
  const bigPlan = planBigDiagnostics(opts, bigDiagRows, bigPageBudget);
  const tailFirst = bigDiagRows + 1;
  const tailPlan = planTailDiagnostics(opts, tailFirst);
  const diagSizeOf = new Array<number>(opts.rows).fill(0);
  for (let r = 0; r < opts.rows; r++) {
    diagSizeOf[r] = r <= bigDiagRows ? bigPlan.sizes[r] : tailPlan.sizes[r];
  }
  const bigRaw = bigPageBudget;
  const smallRaw = tailPlan.rawBytes;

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
  const entries: CatalogEntry[] = [];

  // 'w+' (not 'w'): the generator writes every page and then reads each diag
  // page back through crc32FileRange so its LCAR CRC covers final bytes.
  const fh = await open(outPath, 'w+');
  let giantManifest: GiantManifest | null = null;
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
        // Diagnostic blob page: offset table first, then per-row ZIP packages.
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
        writePos += BigInt(tableBytes);

        for (let i = 0; i < n; i++) {
          const r = s.firstRow + i;
          const size = diagSizeOf[r];
          if (size === 0) continue; // row-0 zero-length anchor
          const plan = bigPlan.writers.get(r) ?? tailPlan.writers.get(r);
          if (!plan) throw new Error(`internal: no diagnostic plan for row ${r}`);
          if (plan.kind === 'buffer') {
            if (plan.data.length !== size) {
              throw new Error(`internal: buffer plan size drift for row ${r}`);
            }
            await fh.write(plan.data, 0, plan.data.length, Number(writePos));
            writePos += BigInt(plan.data.length);
          } else if (plan.kind === 'zip-row') {
            // Materialise this one small ZIP and write it with a single call.
            const entries = plan.members.map((m) => ({
              name: m.name,
              data: deterministicBytes(m.size, plan.row, plan.seed),
            }));
            const built = buildStoredZip(entries);
            if (built.buffer.length !== size) {
              throw new Error(`internal: ZIP row size drift for row ${r}: ${built.buffer.length} !== ${size}`);
            }
            await fh.write(built.buffer, 0, built.buffer.length, Number(writePos));
            writePos += BigInt(built.buffer.length);
          } else {
            // The 192 MiB giant row: stream the ZIP instead of buffering it.
            const written = await writeStoredZipStream(fh, writePos, plan.members, scratch);
            if (written.length !== size) {
              throw new Error(`internal: ZIP size drift for row ${r}: ${written.length} !== ${size}`);
            }
            if (r === GIANT_ROW) {
              const gm = written.members.find((m) => m.name === CANONICAL_ATTACHMENT)!;
              if (!gm.sha256) throw new Error('giant member hash missing');
              giantManifest = {
                row: GIANT_ROW,
                name: CANONICAL_ATTACHMENT,
                size: gm.size,
                crc32: gm.crc32,
                sha256: gm.sha256,
              };
            }
            writePos += BigInt(written.length);
          }
        }

        // Checksum the final payload from disk so the LCAR CRC covers the
        // exact bytes (including every ZIP header and the fixture flips).
        crc = await crc32FileRange(fh, pageOffset + BigInt(FRAME_HEADER_SIZE), payloadLen, scratch);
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
    const catalogOffsetActual = cursor;
    await fh.write(catFrame, 0, catFrame.length, Number(catalogOffsetActual));

    const totalBytes = Number(catalogOffsetActual) + catFrame.length;
    const header = Buffer.alloc(HEADER_SIZE, 0);
    encodeHeader(header, {
      totalRows: opts.rows,
      dataStart: BigInt(HEADER_SIZE),
      catalogOffset: catalogOffsetActual,
      catalogLength: BigInt(catFrame.length),
      catalogCrc32: catCrc,
    });
    header.writeUInt32LE(MAGIC, 0);
    header.writeUInt32LE(FORMAT_VERSION, 4);
    await fh.write(header, 0, HEADER_SIZE, 0);

    const manifest: SourceManifest = {
      version: SCENARIO_VERSION,
      options: { ...opts },
      file: outPath,
      bytes: totalBytes,
      pages: entries.length,
      canonicalName: CANONICAL_ATTACHMENT,
      scenarioRows: {
        giant: GIANT_ROW,
        empty: EMPTY_FIXTURE_ROW,
        missing: MISSING_FIXTURE_ROW,
        truncated: TRUNCATED_FIXTURE_ROW,
        corruptMember: CORRUPT_FIXTURE_ROW,
        anchorEmptyDiag: 0,
      },
      giant: giantManifest,
    };
    const manifestPath = outPath + '.source.json';
    await writeFile(manifestPath, JSON.stringify(manifest, null, 2), 'utf8');

    const summary: GenerateSummary = {
      ...opts,
      file: outPath,
      bytes: totalBytes,
      pages: entries.length,
      bigDiagPage: { firstRow: 1, rowCount: bigDiagRows, rawBytes: bigRaw },
      smallDiagPage: { firstRow: tailFirst, rowCount: opts.rows - tailFirst, rawBytes: smallRaw },
      manifestPath,
      manifest,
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
