/**
 * Build a "foreign page" copy of an LCAR archive.
 *
 * The trusted catalog is left untouched. Exactly one service page is replaced
 * in place by a FOREIGN page:
 *   - same column/codec/row segment/payload length/frame bounds, so every
 *     check internal to the frame passes and the frame carries a correct
 *     CRC-32 of its own payload;
 *   - but the service-name values differ, so the frame's CRC disagrees with
 *     the catalog's pinned pageCrc32.
 *
 * This models a same-position page mixed in from another archive during
 * reconciliation. The reader must distrust the whole segment even though the
 * page validates on its own: every covered service name becomes unreadable,
 * the rows can no longer be proven foreign, and rows that an intact query
 * would have skipped come back as "review" — including the single 224 MiB
 * diagnostic row, which then has to be returned in full.
 *
 * Diagnostic pages are never touched: the large value stays fully readable,
 * which is what makes the bounded-memory streaming delivery observable.
 */
import { copyFile, open } from 'node:fs/promises';
import { COLUMN_SERVICE, FRAME_HEADER_SIZE, encodeFrameHeader } from './format';
import { crc32Buffer } from './crc';
import { ArchiveReader } from './reader';
import { GIANT_ROW } from './generator';

export interface ForeignPagePlan {
  archive: string;
  output: string;
  servicePageOffset: bigint;
  firstRow: number;
  rowCount: number;
}

export async function planForeignServicePage(
  archive: string,
  output: string,
): Promise<ForeignPagePlan> {
  const reader = await ArchiveReader.open(archive);
  try {
    const { segments } = await reader.loadCatalog();
    // Prefer the page covering the giant row; never the row-0 anchor page.
    const target =
      segments[COLUMN_SERVICE].find((s) => GIANT_ROW >= s.entry.firstRow && GIANT_ROW < s.entry.firstRow + s.entry.rowCount) ??
      segments[COLUMN_SERVICE].find((s) => s.entry.firstRow > 0);
    if (!target) throw new Error('archive needs at least two service pages to mix in a foreign one');
    return {
      archive,
      output,
      servicePageOffset: target.entry.pageOffset,
      firstRow: target.entry.firstRow,
      rowCount: target.entry.rowCount,
    };
  } finally {
    await reader.close();
  }
}

/**
 * Deterministically rewrite EVERY non-empty blob value while preserving its
 * length (hence the offset table and payload length are unchanged). Rotating
 * equal-length values alone is a no-op when a page holds repeated identical
 * names, so each value is additionally XOR-masked byte-for-byte until it
 * actually differs. Zero-length values stay zero-length.
 */
function rewriteValues(values: Buffer[]): void {
  const byLength = new Map<number, number[]>();
  values.forEach((v, i) => {
    const list = byLength.get(v.length);
    if (list) list.push(i);
    else byLength.set(v.length, [i]);
  });
  const rotated = new Map<number, Buffer>();
  for (const indices of byLength.values()) {
    for (let k = 0; k < indices.length; k++) {
      const from = indices[(k + 1) % indices.length];
      rotated.set(indices[k], Buffer.from(values[from]));
    }
  }
  rotated.forEach((v, i) => {
    const original = values[i];
    let mask = 0x5a;
    while (v.length > 0 && v.equals(original)) {
      v[0] = (v[0] ^ mask) & 0xff;
      mask = (mask + 1) & 0xff;
      if (mask === 0) mask = 1; // guarantee forward progress
    }
    values[i] = v;
  });
}

export async function mixForeignServicePage(
  archive: string,
  output: string,
): Promise<ForeignPagePlan> {
  await copyFile(archive, output);
  const plan = await planForeignServicePage(archive, output);

  const fh = await open(output, 'r+');
  try {
    const payloadOffset = plan.servicePageOffset + BigInt(FRAME_HEADER_SIZE);
    // Service pages are small; reading the payload whole is bounded.
    const reader = await ArchiveReader.open(output);
    let payloadLen = 0;
    let codec = 0;
    try {
      const { segments } = await reader.loadCatalog();
      const seg = segments[COLUMN_SERVICE].find(
        (s) => s.entry.pageOffset === plan.servicePageOffset,
      );
      if (!seg) throw new Error('foreign target page vanished from catalog');
      payloadLen = seg.frame.payloadLen;
      codec = seg.frame.codec;
    } finally {
      await reader.close();
    }

    const payload = Buffer.allocUnsafe(payloadLen);
    const res = await fh.read(payload, 0, payloadLen, payloadOffset);
    if (res.bytesRead !== payloadLen) throw new Error('short read of foreign target payload');

    const n = plan.rowCount;
    const tableBytes = 4 * (n + 1);
    if (tableBytes > payload.length) throw new Error('service page offset table truncated');
    const values: Buffer[] = new Array(n);
    for (let i = 0; i < n; i++) {
      const s = payload.readUInt32LE(i * 4);
      const e = payload.readUInt32LE((i + 1) * 4);
      values[i] = Buffer.from(payload.subarray(tableBytes + s, tableBytes + e));
    }
    rewriteValues(values);

    const rebuilt = Buffer.allocUnsafe(payload.length);
    payload.copy(rebuilt, 0, 0, tableBytes); // identical offset table
    let off = 0;
    for (let i = 0; i < n; i++) {
      if (payload.readUInt32LE(i * 4) !== off) throw new Error('internal: offset table drift');
      values[i].copy(rebuilt, tableBytes + off);
      off += values[i].length;
    }
    if (off !== payload.length - tableBytes) throw new Error('internal: rewritten payload changed length');

    const newCrc = crc32Buffer(rebuilt);
    const frameHdr = Buffer.alloc(FRAME_HEADER_SIZE);
    encodeFrameHeader(frameHdr, COLUMN_SERVICE, codec, plan.firstRow, n, payloadLen, newCrc);
    await fh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(plan.servicePageOffset));
    await fh.write(rebuilt, 0, payloadLen, Number(payloadOffset));
  } finally {
    await fh.close();
  }
  return plan;
}

async function main(): Promise<void> {
  const [archive, output] = process.argv.slice(2);
  if (!archive || !output) {
    process.stderr.write('usage: corrupt <input.lcar> <output-foreign.lcar>\n');
    process.exit(2);
  }
  const plan = await mixForeignServicePage(archive, output);
  process.stdout.write(
    JSON.stringify(
      {
        output,
        foreignServicePage: {
          pageOffset: plan.servicePageOffset.toString(),
          firstRow: plan.firstRow,
          rowCount: plan.rowCount,
        },
      },
      null,
      2,
    ) + '\n',
  );
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`foreign page mix failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
