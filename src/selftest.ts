/**
 * Self-contained correctness tests on small hand-built archives.
 * Run: npm test (after build).
 */
import { mkdir, rm, open, copyFile } from 'node:fs/promises';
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
import { ArchiveReader } from './reader';
import { resultToJson } from './query-cli';

interface TinyColumn {
  columnId: number;
  codec: number;
  firstRow: number;
  values?: Buffer[]; // blob
  ints?: bigint[]; // int64
  /** Return a tampered payload for CRC-failure tests. */
  tamper?: (payload: Buffer) => Buffer;
  /** Rewrite the offset table entry to create a boundary mismatch. */
  breakBoundary?: boolean;
}

async function writeTinyArchive(file: string, rows: number, columns: TinyColumn[]): Promise<void> {
  const fh = await open(file, 'w');
  try {
    await fh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0);
    let cursor = BigInt(HEADER_SIZE);
    const entries: CatalogEntry[] = [];
    const frameHdr = Buffer.alloc(FRAME_HEADER_SIZE);

    for (const col of columns) {
      const n = col.values ? col.values.length : col.ints!.length;
      let payload: Buffer;
      if (col.codec === CODEC_BLOB_TABLE) {
        const table = Buffer.allocUnsafe(4 * (n + 1));
        const parts: Buffer[] = [];
        let off = 0;
        for (let i = 0; i < n; i++) {
          table.writeUInt32LE(off, i * 4);
          parts.push(col.values![i]);
          off += col.values![i].length;
        }
        table.writeUInt32LE(off, n * 4);
        payload = Buffer.concat([table, ...parts]);
        if (col.breakBoundary) payload.writeUInt32LE(off + 99, n * 4);
      } else {
        payload = Buffer.allocUnsafe(8 * n);
        col.ints!.forEach((v, i) => payload.writeBigInt64LE(v, i * 8));
      }
      // Checksum is computed over the ORIGINAL payload; tampering afterwards
      // models on-disk corruption and must make the reader's CRC check fail.
      const crc = crc32Buffer(payload);
      if (col.tamper) payload = col.tamper(payload);
      const pageOffset = cursor;
      const pageLength = frameLength(payload.length);
      encodeFrameHeader(frameHdr, col.columnId, col.codec, col.firstRow, n, payload.length, crc);
      await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(cursor));
      await fh.write(payload, 0, payload.length, Number(cursor + BigInt(FRAME_HEADER_SIZE)));
      entries.push({
        pageOffset,
        pageLength,
        columnId: col.columnId,
        codec: col.codec,
        firstRow: col.firstRow,
        rowCount: n,
        pageCrc32: crc,
        reserved: 0,
      });
      cursor += pageLength;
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
    encodeHeader(header, {
      totalRows: rows,
      dataStart: BigInt(HEADER_SIZE),
      catalogOffset,
      catalogLength: BigInt(catFrame.length),
      catalogCrc32: catCrc,
    });
    header.writeUInt32LE(MAGIC, 0);
    header.writeUInt32LE(FORMAT_VERSION, 4);
    await fh.write(header, 0, HEADER_SIZE, 0);
  } finally {
    await fh.close();
  }
}

async function flipByte(file: string, offset: bigint): Promise<void> {
  const fh = await open(file, 'r+');
  try {
    const b = Buffer.alloc(1);
    await fh.read(b, 0, 1, Number(offset));
    b[0] ^= 0xff;
    await fh.write(b, 0, 1, Number(offset));
  } finally {
    await fh.close();
  }
}

/** Copy a byte range (a whole page frame) from one file into another. */
async function copyFrameRange(
  srcFile: string,
  dstFile: string,
  srcOffset: bigint,
  dstOffset: bigint,
  length: bigint,
): Promise<void> {
  const src = await open(srcFile, 'r');
  const dst = await open(dstFile, 'r+');
  try {
    const buf = Buffer.allocUnsafe(64 * 1024);
    const total = Number(length);
    let pos = 0;
    while (pos < total) {
      const want = Math.min(buf.length, total - pos);
      const rr = await src.read(buf, 0, want, srcOffset + BigInt(pos));
      if (rr.bytesRead !== want) throw new Error('short frame range read');
      await dst.write(buf, 0, want, Number(dstOffset) + pos);
      pos += want;
    }
  } finally {
    await src.close();
    await dst.close();
  }
}

/** Collect queryJsonStream chunks into one string. */
async function streamJson(
  reader: ArchiveReader,
  service: string,
  minDurationMs: number,
): Promise<string> {
  let out = '';
  await reader.queryJsonStream(service, minDurationMs, (chunk) => {
    out += chunk;
  });
  return out;
}

let passed = 0;
function assert(cond: boolean, message: string): void {
  if (!cond) throw new Error('assertion failed: ' + message);
  passed++;
}

async function main(): Promise<void> {
  const dir = path.join(tmpdir(), 'lcar-selftest-' + process.pid);
  await mkdir(dir, { recursive: true });
  try {
    // ---- 1. basic round trip, binary-safe, zero-length, threshold edges ----
    const f1 = path.join(dir, 'basic.lcar');
    const rows = 6;
    await writeTinyArchive(f1, rows, [
      {
        columnId: COLUMN_SERVICE,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('svcA'), Buffer.from('svcB'), Buffer.from('svcA'), Buffer.from('svcA'), Buffer.from('svcA'), Buffer.from('svcA')],
      },
      {
        columnId: COLUMN_DURATION,
        codec: CODEC_INT64_TABLE,
        firstRow: 0,
        ints: [100n, 100n, 100n, 99n, 100n, 100n],
      },
      {
        columnId: COLUMN_DIAG,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [
          Buffer.alloc(0), // row 0: zero-byte, must stay readable
          Buffer.from([0, 1, 255, 10, 0]),
          Buffer.from('x'),
          Buffer.from('y'),
          Buffer.from([0xff, 0xfe]),
          Buffer.from('zz'),
        ],
      },
    ]);
    {
      const r = await ArchiveReader.open(f1);
      const q = await r.query('svcA', 100);
      await r.close();
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(q.rows.length === 4, `svcA>=100 returns 4 rows, got ${q.rows.length} (row3 below threshold, row1 other service)`);
      assert([...byRow.keys()].join(',') === '0,2,4,5', 'rows sorted and unique');
      assert(byRow.get(0)!.diag.readable && byRow.get(0)!.diag.bytes.length === 0, 'zero-byte diag readable as empty');
      assert(byRow.get(4)!.diag.bytes.equals(Buffer.from([0xff, 0xfe])), 'binary diag bytes preserved on row 4');
      assert(byRow.get(2)!.class === 'hit' && byRow.get(0)!.class === 'hit', 'matching service + duration = hit');
      assert(byRow.get(2)!.diag.bytes.equals(Buffer.from('x')), 'row 2 diagnostic content exact match');
      assert(q.poisonedPages.length === 0, 'no poisoned pages on intact archive');
    }

    // ---- 2. corrupted diagnostic page -> unreadable marker, hits survive ---
    const f2 = path.join(dir, 'diagbad.lcar');
    await writeTinyArchive(f2, 3, [
      {
        columnId: COLUMN_SERVICE,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('svcA'), Buffer.from('svcA'), Buffer.from('svcB')],
      },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [200n, 200n, 200n] },
      {
        columnId: COLUMN_DIAG,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('a'), Buffer.from('bb'), Buffer.from('ccc')],
        tamper: (p) => {
          const c = Buffer.from(p);
          c[c.length - 1] ^= 0x5a;
          return c;
        },
      },
    ]);
    {
      const r = await ArchiveReader.open(f2);
      const q = await r.query('svcA', 100);
      await r.close();
      assert(q.rows.length === 2, 'two svcA rows returned');
      assert(q.rows.every((x) => !x.diag.readable), 'all diag values marked unreadable');
      assert(q.rows.every((x) => x.class === 'hit'), 'classification still possible from healthy columns');
      assert(q.poisonedPages.length === 1 && q.poisonedPages[0].columnId === COLUMN_DIAG, 'one diag page fault');
    }

    // ---- 3. corrupted service page -> undecidable rows become review -------
    const f3 = path.join(dir, 'svcbad.lcar');
    await writeTinyArchive(f3, 3, [
      {
        columnId: COLUMN_SERVICE,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('svcA'), Buffer.from('svcB'), Buffer.from('svcA')],
        tamper: (p) => {
          const c = Buffer.from(p);
          c[4] ^= 0x01; // flip inside payload (first blob byte), CRC must fail
          return c;
        },
      },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [200n, 200n, 50n] },
      {
        columnId: COLUMN_DIAG,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('a'), Buffer.from('bb'), Buffer.from('ccc')],
      },
    ]);
    {
      const r = await ArchiveReader.open(f3);
      const q = await r.query('svcA', 100);
      const reviewStream = await streamJson(r, 'svcA', 100);
      await r.close();
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(byRow.has(0) && byRow.get(0)!.class === 'review', 'row0 service unreadable -> review');
      assert(byRow.has(1) && byRow.get(1)!.class === 'review', 'row1 cannot be proven different -> review');
      assert(!byRow.has(2), 'row2 provably below threshold -> skipped');
      assert(byRow.get(0)!.diag.readable, 'diag column unaffected');
      // The streaming HTTP/CLI path must serialize the same review document,
      // including null serviceName on the poisoned service segment.
      assert(reviewStream === resultToJson(q), 'streamed JSON identical for review rows with poisoned service page');
      const reviewParsed = JSON.parse(reviewStream) as { rows: { class: string; serviceName: string | null }[] };
      assert(reviewParsed.rows.length === 2 && reviewParsed.rows.every((x) => x.class === 'review'), 'stream keeps review classification');
      assert(reviewParsed.rows.every((x) => x.serviceName === null), 'review rows carry null serviceName when service page unreadable');
    }

    // ---- 4. boundary mismatch poisons only that page -----------------------
    const f4 = path.join(dir, 'boundary.lcar');
    await writeTinyArchive(f4, 2, [
      { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.from('a'), Buffer.from('bb')] },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [1n, 2n] },
      {
        columnId: COLUMN_DIAG,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('aa'), Buffer.from('b')],
        breakBoundary: true,
      },
    ]);
    {
      const r = await ArchiveReader.open(f4);
      const q = await r.query('a', 1);
      await r.close();
      assert(q.poisonedPages.some((p) => p.columnId === COLUMN_DIAG), 'boundary mismatch reported');
      assert(q.rows.every((x) => !x.diag.readable), 'segment values all unavailable');
    }

    // ---- 5. frame-level byte flip after catalog is trusted -----------------
    const f5 = path.join(dir, 'frameflip.lcar');
    await writeTinyArchive(f5, 2, [
      { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.from('a'), Buffer.from('b')] },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [1n, 2n] },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.from('x'), Buffer.from('y')] },
    ]);
    await flipByte(f5, BigInt(HEADER_SIZE + FRAME_HEADER_SIZE)); // first frame payload first byte
    {
      const r = await ArchiveReader.open(f5);
      const q = await r.query('a', 1);
      await r.close();
      assert(q.poisonedPages.length >= 1, 'flipped frame detected');
    }

    // ---- 6. threshold equality is inclusive --------------------------------
    {
      const r = await ArchiveReader.open(f1);
      const q = await r.query('svcA', 101);
      await r.close();
      assert(q.rows.every((x) => x.class === 'review'), 'duration 100 < 101: no hits, rows remain review/skipped');
      assert(!q.rows.some((x) => x.row === 3), 'row3 below threshold skipped');
    }

    // ---- 7. blob spanning the 1 MiB streaming chunk boundary ---------------
    const f7 = path.join(dir, 'bigblob.lcar');
    {
      const N = 5;
      const big = Buffer.allocUnsafe(2 * 1024 * 1024 + 37); // > one streaming chunk
      for (let i = 0; i < big.length; i++) big[i] = (i * 31 + 7) & 0xff;
      // Rows: zero, small, big (crosses boundary), small, zero — sparse wants.
      const diagValues = [Buffer.alloc(0), Buffer.from('tiny'), big, Buffer.from([1, 2, 3]), Buffer.alloc(0)];
      const svcValues = Array.from({ length: N }, () => Buffer.from('svcA'));
      const ints = Array.from({ length: N }, () => 100n);
      await writeTinyArchive(f7, N, [
        { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: svcValues },
        { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints },
        { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: diagValues },
      ]);
      const r = await ArchiveReader.open(f7);
      const q = await r.query('svcA', 100);
      await r.close();
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(q.rows.length === N, 'all five rows returned');
      assert(byRow.get(2)!.diag.bytes.equals(big), '2 MiB+ blob reassembled exactly across chunks');
      assert(byRow.get(0)!.diag.bytes.length === 0 && byRow.get(4)!.diag.bytes.length === 0, 'zero rows stay empty');
      assert(byRow.get(1)!.diag.bytes.equals(Buffer.from('tiny')), 'small blob before big blob intact');
      assert(byRow.get(3)!.diag.bytes.equals(Buffer.from([1, 2, 3])), 'small blob after big blob intact');
      assert(q.poisonedPages.length === 0, 'large intact page has no faults');
    }

    // ---- 8. equal-length SELF-CONSISTENT old page replacement -------------
    // The replacement frame is a complete valid page from another archive:
    // its frame CRC matches its own (old) payload, so the page's internal
    // validation passes. Only the trusted catalog still records the original
    // page CRC. The reader must anchor on the catalog and poison the segment.
    const f8a = path.join(dir, 'replace-new.lcar');
    const f8old = path.join(dir, 'replace-old.lcar');
    const f8rep = path.join(dir, 'replace-replaced.lcar');
    const repValuesNew = [Buffer.from('new-a'), Buffer.from('new-bb')];
    const repValuesOld = [Buffer.from('OLD-A'), Buffer.from('OLD-BB')]; // same lengths
    await writeTinyArchive(f8a, 2, [
      { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.from('svcA'), Buffer.from('svcA')] },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [200n, 200n] },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: repValuesNew },
    ]);
    await writeTinyArchive(f8old, 2, [
      { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: [Buffer.from('svcA'), Buffer.from('svcA')] },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [200n, 200n] },
      { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: repValuesOld },
    ]);
    await copyFile(f8a, f8rep);
    {
      const ra = await ArchiveReader.open(f8a);
      const ro = await ArchiveReader.open(f8old);
      const ca = await ra.loadCatalog();
      const co = await ro.loadCatalog();
      await ra.close();
      await ro.close();
      const da = ca.segments[COLUMN_DIAG][0].entry;
      const dobj = co.segments[COLUMN_DIAG][0].entry;
      assert(dobj.pageLength === da.pageLength, 'replacement old page is exactly equal length');
      assert(dobj.pageCrc32 !== da.pageCrc32, 'old and new diag pages have different catalog CRCs');
      await copyFrameRange(f8old, f8rep, dobj.pageOffset, da.pageOffset, da.pageLength);
    }
    {
      const r = await ArchiveReader.open(f8rep);
      const cat = await r.loadCatalog();
      const diagSeg = cat.segments[COLUMN_DIAG][0];
      assert(!diagSeg.ok, 'replaced self-consistent frame rejected by catalog CRC anchor');
      assert(/CRC|catalog|mismatch|disagrees/i.test(diagSeg.faultReason ?? ''), 'fault reason mentions catalog/CRC disagreement: ' + diagSeg.faultReason);
      const q = await r.query('svcA', 100);
      await r.close();
      assert(q.rows.length === 2, 'both rows still returned after diag replacement');
      assert(q.rows.every((x) => x.class === 'hit'), 'classification from healthy service/duration stays hit');
      assert(q.rows.every((x) => !x.diag.readable), 'all rows of replaced page marked diag unreadable');
      assert(q.poisonedPages.length === 1 && q.poisonedPages[0].columnId === COLUMN_DIAG, 'one diag page fault reported');
      // The old content must never leak through the materialized API.
      assert(!q.rows.some((x) => x.diag.bytes.includes(Buffer.from('OLD'))), 'old page bytes not returned as original');

      // The streaming JSON interface must emit valid JSON with unreadable rows.
      const rs = await ArchiveReader.open(f8rep);
      const json = await streamJson(rs, 'svcA', 100);
      await rs.close();
      const parsed = JSON.parse(json) as { rows: { diag: { readable: boolean } }[]; poisonedPages: unknown[] };
      assert(parsed.rows.length === 2 && parsed.rows.every((x) => !x.diag.readable), 'stream JSON marks replaced rows unreadable');
      assert(parsed.poisonedPages.length === 1, 'stream JSON carries the poisoned page');
    }

    // ---- 9. streaming JSON is wire-equivalent to the materialized API ------
    const f9 = path.join(dir, 'streamjson.lcar');
    {
      const N = 5;
      const big = Buffer.allocUnsafe(2 * 1024 * 1024 + 37);
      for (let i = 0; i < big.length; i++) big[i] = (i * 13 + 5) & 0xff;
      const diagValues = [Buffer.alloc(0), Buffer.from('tiny'), big, Buffer.from([9, 8, 7]), Buffer.alloc(0)];
      await writeTinyArchive(f9, N, [
        { columnId: COLUMN_SERVICE, codec: CODEC_BLOB_TABLE, firstRow: 0, values: Array.from({ length: N }, () => Buffer.from('svcA')) },
        { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: Array.from({ length: N }, () => 100n) },
        { columnId: COLUMN_DIAG, codec: CODEC_BLOB_TABLE, firstRow: 0, values: diagValues },
      ]);
      const r = await ArchiveReader.open(f9);
      const q = await r.query('svcA', 100);
      const streamed = await streamJson(r, 'svcA', 100);
      await r.close();
      assert(streamed === resultToJson(q), 'streamed JSON document is byte-identical to resultToJson(query())');
      const parsed = JSON.parse(streamed) as {
        rows: { row: number; diag: { readable: boolean; dataBase64?: string } }[];
      };
      const byRow = new Map(parsed.rows.map((x) => [x.row, x]));
      const gotBig = Buffer.from(byRow.get(2)!.diag.dataBase64!, 'base64');
      assert(gotBig.equals(big), 'streamed chunked base64 reassembles the 2 MiB+ blob exactly');
      assert(byRow.get(0)!.diag.readable && byRow.get(0)!.diag.dataBase64 === '', 'streamed zero-byte diag is empty base64');
      assert(byRow.get(3)!.diag.dataBase64 === Buffer.from([9, 8, 7]).toString('base64'), 'streamed small blob exact');
    }

    console.log(`selftest: ${passed} assertions passed`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error('selftest FAILED:', err.stack ?? err);
  process.exit(1);
});
