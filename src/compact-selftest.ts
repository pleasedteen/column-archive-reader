/**
 * Fast correctness tests for LCAR compaction + packed codec + tail-truncation
 * semantics. Run: npm run build && node dist/compact-selftest.js
 * (The full-scale RSS/32 MiB scenario is src/compact-replay.ts.)
 */
import { mkdir, rm, open, stat } from 'node:fs/promises';
import path from 'node:path';
import { tmpdir } from 'node:os';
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
import { crc32Buffer } from './crc';
import { packBlobPayload, parsePackedPayload, reconstructPackedRow } from './packed';
import { compactArchive } from './compact';
import { buildTailTruncatedCopy } from './compact-corrupt';
import { ArchiveReader } from './reader';

let passed = 0;
function assert(cond: boolean, message: string): void {
  if (!cond) throw new Error('compact-selftest assertion failed: ' + message);
  passed++;
}

function blobPayload(values: Buffer[]): Buffer {
  const table = Buffer.allocUnsafe(4 * (values.length + 1));
  let off = 0;
  values.forEach((v, i) => {
    table.writeUInt32LE(off, i * 4);
    off += v.length;
  });
  table.writeUInt32LE(off, values.length * 4);
  return Buffer.concat([table, ...values], 4 * (values.length + 1) + off);
}

interface TinyPage {
  columnId: number;
  codec: number;
  firstRow: number;
  values?: Buffer[];
  ints?: number[];
  payloadOverride?: Buffer;
}

async function writeArchive(file: string, rows: number, pages: TinyPage[]): Promise<void> {
  const fh = await open(file, 'w');
  try {
    await fh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0);
    let cursor = BigInt(HEADER_SIZE);
    const entries: CatalogEntry[] = [];
    const hdr = Buffer.alloc(FRAME_HEADER_SIZE);
    for (const p of pages) {
      let payload: Buffer;
      let n: number;
      if (p.payloadOverride) {
        payload = p.payloadOverride;
        n = p.values ? p.values.length : 0;
      } else if (p.codec === CODEC_BLOB_TABLE) {
        payload = blobPayload(p.values!);
        n = p.values!.length;
      } else {
        n = p.ints!.length;
        payload = Buffer.allocUnsafe(8 * n);
        p.ints!.forEach((v, i) => payload.writeBigInt64LE(BigInt(v), i * 8));
      }
      const crc = crc32Buffer(payload);
      const offset = cursor;
      encodeFrameHeader(hdr, p.columnId, p.codec, p.firstRow, n, payload.length, crc);
      await fh.write(hdr, 0, FRAME_HEADER_SIZE, Number(cursor));
      await fh.write(payload, 0, payload.length, Number(cursor + BigInt(FRAME_HEADER_SIZE)));
      entries.push({
        pageOffset: offset,
        pageLength: frameLength(payload.length),
        columnId: p.columnId,
        codec: p.codec,
        firstRow: p.firstRow,
        rowCount: n,
        pageCrc32: crc,
        reserved: 0,
      });
      cursor += frameLength(payload.length);
    }
    const bodyLen = catalogBodyLength(entries.length);
    const catBody = Buffer.alloc(bodyLen);
    catBody.writeUInt32LE(entries.length, 0);
    entries.forEach((e, i) => encodeCatalogEntry(catBody, i, e));
    const catCrc = crc32Buffer(catBody);
    const catFrame = Buffer.alloc(FRAME_HEADER_SIZE + bodyLen);
    encodeFrameHeader(catFrame, 0xff, CODEC_CATALOG, 0, entries.length, bodyLen, catCrc);
    catBody.copy(catFrame, FRAME_HEADER_SIZE);
    const catalogOffset = cursor;
    await fh.write(catFrame, 0, catFrame.length, Number(catalogOffset));
    const header = Buffer.alloc(HEADER_SIZE, 0);
    encodeHeader(header, { totalRows: rows, dataStart: BigInt(HEADER_SIZE), catalogOffset, catalogLength: BigInt(catFrame.length), catalogCrc32: catCrc });
    header.writeUInt32LE(MAGIC, 0);
    header.writeUInt32LE(FORMAT_VERSION, 4);
    await fh.write(header, 0, HEADER_SIZE, 0);
  } finally {
    await fh.close();
  }
}

function makeStructuredDiag(g: number, row: number, prefixLen: number, tailLen: number): Buffer {
  const prefix = Buffer.allocUnsafe(prefixLen);
  for (let i = 0; i < prefixLen; i++) prefix[i] = (g * 7 + i * 13 + 1) & 0xff;
  const tail = Buffer.allocUnsafe(tailLen);
  for (let i = 0; i < tailLen; i++) tail[i] = (row * 31 + i * 17 + 3) & 0xff;
  return Buffer.concat([prefix, tail]);
}

async function main(): Promise<void> {
  const dir = path.join(tmpdir(), 'lcar-compact-selftest-' + process.pid);
  await mkdir(dir, { recursive: true });
  try {
    // ---- 1. Packed codec unit round-trip + truncation detection ------------
    {
      const W = 8;
      const originals = [
        Buffer.alloc(0),
        Buffer.from('short'),
        makeStructuredDiag(0, 1, 40, W),
        makeStructuredDiag(0, 2, 40, W),
        makeStructuredDiag(1, 3, 40, W),
      ];
      const src = blobPayload(originals);
      const packed = packBlobPayload(src, originals.length, W);
      const page = parsePackedPayload(packed, originals.length);
      assert(page.groupCount === 3, `expected 3 groups (empty prefix shared by zero/short rows), got ${page.groupCount}`);
      for (let i = 0; i < originals.length; i++) {
        assert(reconstructPackedRow(page, i).equals(originals[i]), `packed round-trip row ${i} exact`);
      }
      for (const k of [1, 2, 7, 64, 512]) {
        const truncated = packed.subarray(0, packed.length - k);
        let threw = false;
        try {
          parsePackedPayload(truncated, originals.length);
        } catch {
          threw = true;
        }
        assert(threw, `truncating ${k} tail bytes of packed payload must fail semantic validation`);
      }

      // At realistic multiplicity the prefix/tail encoding must shrink.
      const N = 300;
      const big: Buffer[] = [];
      for (let i = 0; i < N; i++) big.push(makeStructuredDiag(i % 4, 100 + i, 200, 256));
      const bigSrc = blobPayload(big);
      const bigPacked = packBlobPayload(bigSrc, N, 256);
      assert(bigPacked.length < bigSrc.length * 0.6, `repetitive corpus should compress well: ${bigPacked.length} vs ${bigSrc.length}`);
      const bigPage = parsePackedPayload(bigPacked, N);
      for (let i = 0; i < N; i++) {
        assert(reconstructPackedRow(bigPage, i).equals(big[i]), `large packed round-trip row ${i} exact`);
      }
    }

    // ---- 2. End-to-end compact + query + CRC-repaired tail truncation ------
    const f = path.join(dir, 'structured.lcar');
    const N_BIG = 20;
    const PREFIX_LEN = 100;
    const TAIL = 256;
    const bigDiags: Buffer[] = [];
    for (let i = 0; i < N_BIG; i++) bigDiags.push(makeStructuredDiag(i % 4, 1 + i, PREFIX_LEN, TAIL));
    const tailDiags = [Buffer.from('tail-one'), Buffer.alloc(0), Buffer.from([9, 8, 7])];
    const allService = Array.from({ length: 24 }, () => Buffer.from('billing'));
    const allDuration = Array.from({ length: 24 }, () => 1500);
    await writeArchive(f, 24, [
      { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: allService },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: allDuration },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.alloc(0)] },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 1, values: bigDiags },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 21, values: tailDiags },
    ]);

    const cf = path.join(dir, 'compact.lcar');
    const summary = await compactArchive(f, cf, { tailWindow: TAIL });
    const bigReport = summary.pageReports.find((r) => r.columnId === COLUMN_DIAG && r.firstRow === 1)!;
    assert(bigReport.packed && bigReport.outputCodec === 4, 'big diag page must be packed codec 4');
    const srcStat = await stat(f);
    assert(summary.outputBytes < srcStat.size, `compact file smaller than source (${summary.outputBytes} < ${srcStat.size})`);

    {
      const r = await ArchiveReader.open(cf);
      const q = await r.query('billing', 1300);
      await r.close();
      assert(q.poisonedPages.length === 0, 'compact intact query has no poisoned pages');
      assert(q.rows.length === 24, `all 24 rows returned, got ${q.rows.length}`);
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(byRow.get(0)!.diag.readable && byRow.get(0)!.diag.bytes.length === 0, 'row0 empty anchor readable');
      for (let i = 0; i < N_BIG; i++) {
        const row = 1 + i;
        const d = byRow.get(row)!.diag;
        assert(d.readable && d.bytes.equals(bigDiags[i]), `compact query row ${row} diag byte-exact after reconstruction`);
      }
      for (let i = 0; i < tailDiags.length; i++) {
        const row = 21 + i;
        const d = byRow.get(row)!.diag;
        assert(d.readable && d.bytes.equals(tailDiags[i]), `tail page row ${row} exact`);
      }
    }

    // Corruption: truncate packed tail by 256 and repair CRC + catalog.
    const bad = path.join(dir, 'compact-trunc.lcar');
    const plan = await buildTailTruncatedCopy(cf, bad, 256);
    assert(plan.target.firstRow === 1 && plan.target.rowCount === N_BIG, 'truncation targets big segment');
    {
      const r = await ArchiveReader.open(bad);
      const q = await r.query('billing', 1300);
      await r.close();
      assert(q.poisonedPages.length === 1, `exactly one poisoned page, got ${JSON.stringify(q.poisonedPages)}`);
      const p = q.poisonedPages[0];
      assert(p.columnId === COLUMN_DIAG && p.firstRow === 1 && p.rowCount === N_BIG, 'poisoned = original big segment');
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      for (let row = 1; row <= N_BIG; row++) {
        assert(byRow.get(row)!.diag.readable === false, `row ${row} must be unreadable after tail truncation`);
      }
      const row0 = byRow.get(0)!;
      assert(row0.diag.readable && row0.diag.bytes.length === 0, 'row0 anchor survives');
      for (let i = 0; i < tailDiags.length; i++) {
        const row = 21 + i;
        assert(byRow.get(row)!.diag.readable && byRow.get(row)!.diag.bytes.equals(tailDiags[i]), `tail row ${row} survives exact`);
      }
      assert(q.rows.every((x) => x.class === 'hit'), 'service/duration columns healthy -> all hits');
    }

    // A larger truncation (4096 B) is also detected despite CRC repair.
    const bad2 = path.join(dir, 'compact-trunc-4096.lcar');
    await buildTailTruncatedCopy(cf, bad2, 4096);
    {
      const r = await ArchiveReader.open(bad2);
      const q = await r.query('billing', 1300);
      await r.close();
      assert(q.poisonedPages.some((p) => p.columnId === 2 && p.firstRow === 1 && p.rowCount === N_BIG), '4096B truncation poisons segment');
      assert(q.rows.filter((x) => x.row >= 1 && x.row <= N_BIG).every((x) => !x.diag.readable), 'all big rows unreadable at 4096 cut');
    }

    // ---- 3. Incompressible page passes through as codec 1 ------------------
    const fr = path.join(dir, 'random.lcar');
    const randomDiags: Buffer[] = [];
    let seed = 12345;
    const rnd = (): number => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed / 4294967296;
    };
    for (let i = 0; i < 3; i++) {
      const b = Buffer.allocUnsafe(2000);
      for (let j = 0; j < b.length; j++) b[j] = Math.floor(rnd() * 256);
      randomDiags.push(b);
    }
    await writeArchive(fr, 3, [
      { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.from('billing'), Buffer.from('billing'), Buffer.from('billing')] },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [100, 200, 300] },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: randomDiags },
    ]);
    const cr = path.join(dir, 'random-compact.lcar');
    const cs = await compactArchive(fr, cr, { tailWindow: 256 });
    const rep = cs.pageReports.find((r) => r.columnId === COLUMN_DIAG)!;
    assert(!rep.packed && rep.outputCodec === CODEC_BLOB_TABLE, 'incompressible diag page passes through as v1 blob');
    {
      const r = await ArchiveReader.open(cr);
      const q = await r.query('billing', 100);
      await r.close();
      assert(q.poisonedPages.length === 0, 'passthrough compact has no faults');
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      for (let i = 0; i < 3; i++) assert(byRow.get(i)!.diag.bytes.equals(randomDiags[i]), `passthrough random row ${i} exact`);
    }

    // ---- 4. Compacting an already-compacted file stays valid ---------------
    const cr2 = path.join(dir, 'compact-twice.lcar');
    await compactArchive(cf, cr2);
    {
      const r = await ArchiveReader.open(cr2);
      const q = await r.query('billing', 1300);
      await r.close();
      assert(q.poisonedPages.length === 0 && q.rows.length === 24, 're-compaction of compacted archive works');
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(byRow.get(7)!.diag.bytes.equals(bigDiags[6]), 're-compacted row 7 exact');
    }

    console.log(`compact-selftest: ${passed} assertions passed`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error('compact-selftest FAILED:', err.stack ?? err);
  process.exit(1);
});
