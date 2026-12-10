/**
 * Self-contained correctness tests on small hand-built archives.
 * Run: npm test (after build).
 */
import { mkdir, rm, open } from 'node:fs/promises';
import path from 'node:path';
import { tmpdir } from 'node:os';
import { PassThrough } from 'node:stream';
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
import { streamQueryJson } from './serialize';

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

let passed = 0;
function assert(cond: boolean, message: string): void {
  if (!cond) throw new Error('assertion failed: ' + message);
  passed++;
}

/**
 * Materialize every returned diagnostic through the bounded streaming reader,
 * mirroring what the serializer does on the wire. Readable values must carry a
 * reference; unreadable ones carry none.
 */
async function materializeDiags(
  reader: ArchiveReader,
  q: { rows: { row: number; diag: { readable: boolean; ref: { fileOffset: bigint; length: number } | null } }[] },
): Promise<Map<number, Buffer>> {
  const out = new Map<number, Buffer>();
  for (const x of q.rows) {
    if (!x.diag.readable) {
      assert(x.diag.ref === null, `row ${x.row}: unreadable diag must not carry a reference`);
      continue;
    }
    assert(x.diag.ref !== null, `row ${x.row}: readable diag must carry a reference`);
    out.set(x.row, await reader.readDiagAll(x.diag.ref!));
  }
  return out;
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
      const diagByRow = await materializeDiags(r, q);
      await r.close();
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(q.rows.length === 4, `svcA>=100 returns 4 rows, got ${q.rows.length} (row3 below threshold, row1 other service)`);
      assert([...byRow.keys()].join(',') === '0,2,4,5', 'rows sorted and unique');
      assert(byRow.get(0)!.diag.readable && diagByRow.get(0)!.length === 0, 'zero-byte diag readable as empty');
      assert(diagByRow.get(4)!.equals(Buffer.from([0xff, 0xfe])), 'binary diag bytes preserved on row 4');
      assert(byRow.get(2)!.class === 'hit' && byRow.get(0)!.class === 'hit', 'matching service + duration = hit');
      assert(diagByRow.get(2)!.equals(Buffer.from('x')), 'row 2 diagnostic content exact match');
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
      await r.close();
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert(byRow.has(0) && byRow.get(0)!.class === 'review', 'row0 service unreadable -> review');
      assert(byRow.has(1) && byRow.get(1)!.class === 'review', 'row1 cannot be proven different -> review');
      assert(!byRow.has(2), 'row2 provably below threshold -> skipped');
      assert(byRow.get(0)!.diag.readable, 'diag column unaffected');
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
      const diagByRow = await materializeDiags(r, q);
      await r.close();
      assert(q.rows.length === N, 'all five rows returned');
      assert(diagByRow.get(2)!.equals(big), '2 MiB+ blob streamed back exactly across chunks');
      assert(diagByRow.get(0)!.length === 0 && diagByRow.get(4)!.length === 0, 'zero rows stay empty');
      assert(diagByRow.get(1)!.equals(Buffer.from('tiny')), 'small blob before big blob intact');
      assert(diagByRow.get(3)!.equals(Buffer.from([1, 2, 3])), 'small blob after big blob intact');
      assert(q.poisonedPages.length === 0, 'large intact page has no faults');
    }

    // ---- 8. one corrupted byte on a SKIPPED row poisons the whole page, ----
    // ---- while a later healthy page stays fully readable -------------------
    const f8 = path.join(dir, 'pageisolation.lcar');
    await writeTinyArchive(f8, 4, [
      {
        columnId: COLUMN_SERVICE,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('svcA'), Buffer.from('svcB'), Buffer.from('svcA'), Buffer.from('svcA')],
      },
      { columnId: COLUMN_DURATION, codec: CODEC_INT64_TABLE, firstRow: 0, ints: [100n, 100n, 100n, 100n] },
      // First diag page: row 1 is skipped (svcB); flip its value byte only.
      {
        columnId: COLUMN_DIAG,
        codec: CODEC_BLOB_TABLE,
        firstRow: 0,
        values: [Buffer.from('good0'), Buffer.from('good1')],
        tamper: (p) => {
          const c = Buffer.from(p);
          c[c.length - 1] ^= 0x5a; // last value's byte belongs to skipped row 1
          return c;
        },
      },
      // Later page stays intact and must remain readable end to end.
      {
        columnId: COLUMN_DIAG,
        codec: CODEC_BLOB_TABLE,
        firstRow: 2,
        values: [Buffer.from('good2'), Buffer.from('good3')],
      },
    ]);
    {
      const r = await ArchiveReader.open(f8);
      const q = await r.query('svcA', 100);
      const diagByRow = await materializeDiags(r, q);
      await r.close();
      const byRow = new Map(q.rows.map((x) => [x.row, x]));
      assert([...byRow.keys()].join(',') === '0,2,3', 'rows 0,2,3 returned; row 1 skipped');
      assert(!byRow.get(0)!.diag.readable, 'page fault: returned row 0 diag unreadable even though only the skipped row was corrupted');
      assert(byRow.get(2)!.diag.readable && diagByRow.get(2)!.equals(Buffer.from('good2')), 'later healthy page row 2 readable');
      assert(byRow.get(3)!.diag.readable && diagByRow.get(3)!.equals(Buffer.from('good3')), 'later healthy page row 3 readable');
      const faults = q.poisonedPages.filter((p) => p.columnId === COLUMN_DIAG);
      assert(faults.length === 1 && faults[0].firstRow === 0, 'exactly one diag page (firstRow 0) reported poisoned');
    }

    // ---- 9. streaming serializer: exact wire JSON incl. backpressure -------
    {
      const r = await ArchiveReader.open(f7);
      const q = await r.query('svcA', 100);
      // A PassThrough buffers and signals backpressure; collect every chunk.
      const sink = new PassThrough();
      const chunks: Buffer[] = [];
      sink.on('data', (d: Buffer) => chunks.push(d));
      const done = new Promise<void>((resolve, reject) => sink.once('error', reject).once('end', resolve));
      await streamQueryJson(sink, r, q);
      sink.end();
      await done;
      await r.close();
      const text = Buffer.concat(chunks).toString('utf8');
      const parsed = JSON.parse(text) as {
        service: string;
        rows: { row: number; diag: { readable: boolean; dataBase64?: string } }[];
        poisonedPages: unknown[];
      };
      assert(parsed.service === 'svcA' && parsed.rows.length === 5, 'streamed document is valid JSON with all rows');
      // Empty diag -> empty base64 string; big diag -> exact round trip.
      const row0 = parsed.rows.find((x) => x.row === 0)!;
      assert(row0.diag.readable && row0.diag.dataBase64 === '', 'zero-byte value serializes as empty dataBase64');
      const row2 = parsed.rows.find((x) => x.row === 2)!;
      assert(
        Buffer.from(row2.diag.dataBase64!, 'base64').equals(
          Buffer.allocUnsafe(2 * 1024 * 1024 + 37).fill(0).map((_, i) => (i * 31 + 7) & 0xff),
        ),
        'streamed base64 of the 2 MiB+ blob decodes back to the exact raw bytes',
      );
      // Key order must match the documented / legacy JSON.stringify layout.
      assert(
        text.startsWith('{"service":"svcA","minDurationMs":100,"totalRows":5,"rows":['),
        'top-level key order matches the legacy JSON shape',
      );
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
