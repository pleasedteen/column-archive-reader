/**
 * Produce a corrupted copy of an LCAR archive.
 *
 * The trusted catalog is left untouched. Two targeted byte flips make:
 *   1. the big diagnostic page fail its per-page CRC-32 — by flipping the
 *      LAST byte of another (non-huge) row's value, the worst case where the
 *      damage sits as far as possible from every returned row — so the whole
 *      column segment of that page becomes unreadable, and
 *   2. one service page fail, so some rows can no longer be proven to belong
 *      to another service and therefore become "review".
 * Later intact pages remain fully usable, proving page-level isolation.
 */
import { copyFile, open } from 'node:fs/promises';
import { COLUMN_DIAG, COLUMN_SERVICE, FRAME_HEADER_SIZE } from './format';
import { ArchiveReader } from './reader';

export interface CorruptionPlan {
  archive: string;
  output: string;
  bigDiagPageOffset: bigint;
  /** Row inside the big diag page holding the huge value (left untouched). */
  bigRow: number;
  /** Row whose final value byte is flipped (a different row on the same page). */
  victimRow: number;
  /** Absolute file offset of the flipped byte. */
  victimFlipOffset: bigint;
  servicePageOffset: bigint;
}

export async function planCorruption(archive: string, output: string): Promise<CorruptionPlan> {
  const reader = await ArchiveReader.open(archive);
  try {
    const { segments } = await reader.loadCatalog();
    const diag = segments[COLUMN_DIAG];
    const big = diag
      .slice()
      .sort((a, b) => Number(b.entry.pageLength - a.entry.pageLength))[0];
    // Never touch the service page covering row 0: row 0 is the zero-length
    // diagnostic anchor and must stay fully service-readable in both rounds.
    const svc = segments[COLUMN_SERVICE].find((s) => s.entry.firstRow > 0);
    if (!big || !svc) {
      throw new Error('archive needs at least two service pages and one diag page');
    }

    // Read the big page's offset table to locate individual row values.
    const n = big.entry.rowCount;
    const tableBytes = 4 * (n + 1);
    const fh = await open(archive, 'r');
    let table: Buffer;
    try {
      table = Buffer.allocUnsafe(tableBytes);
      const res = await fh.read(table, 0, tableBytes, Number(big.entry.pageOffset) + FRAME_HEADER_SIZE);
      if (res.bytesRead !== tableBytes) throw new Error('short read of big page offset table');
    } finally {
      await fh.close();
    }
    const lenAt = (i: number): number => table.readUInt32LE((i + 1) * 4) - table.readUInt32LE(i * 4);

    // The row with the largest value is the huge one; pick a DIFFERENT row
    // with a non-empty value and flip its very last byte.
    let bigRow = 0;
    for (let i = 1; i < n; i++) if (lenAt(i) > lenAt(bigRow)) bigRow = i;
    let victim = -1;
    for (const cand of [bigRow + 1, bigRow - 1]) {
      if (cand >= 0 && cand < n && cand !== bigRow && lenAt(cand) > 0) {
        victim = cand;
        break;
      }
    }
    for (let i = 0; victim === -1 && i < n; i++) {
      if (i !== bigRow && lenAt(i) > 0) victim = i;
    }
    if (victim === -1) throw new Error('no non-empty victim row found on the big diag page');

    const victimFlipOffset =
      big.entry.pageOffset +
      BigInt(FRAME_HEADER_SIZE + tableBytes) +
      BigInt(table.readUInt32LE((victim + 1) * 4) - 1);

    return {
      archive,
      output,
      bigDiagPageOffset: big.entry.pageOffset,
      bigRow: big.entry.firstRow + bigRow,
      victimRow: big.entry.firstRow + victim,
      victimFlipOffset,
      servicePageOffset: svc.entry.pageOffset,
    };
  } finally {
    await reader.close();
  }
}

async function flip(path: string, offset: bigint): Promise<void> {
  const fh = await open(path, 'r+');
  try {
    const buf = Buffer.alloc(1);
    const res = await fh.read(buf, 0, 1, Number(offset));
    if (res.bytesRead !== 1) throw new Error(`short read at ${offset}`);
    buf[0] ^= 0xff;
    await fh.write(buf, 0, 1, Number(offset));
  } finally {
    await fh.close();
  }
}

export async function corruptArchive(archive: string, output: string): Promise<CorruptionPlan> {
  await copyFile(archive, output);
  const plan = await planCorruption(archive, output);
  // Flip the LAST byte of the victim row's value on the big diag page: the
  // offset table stays parseable and every other row's bytes are intact, but
  // the page payload CRC-32 fails, poisoning the whole column segment.
  await flip(output, plan.victimFlipOffset);
  // Service page: flip inside its value region (past its offset table).
  const svcTableBytes = await serviceOffsetTableBytes(archive, plan.servicePageOffset);
  await flip(output, plan.servicePageOffset + BigInt(FRAME_HEADER_SIZE + svcTableBytes + 64));
  return plan;
}

async function serviceOffsetTableBytes(archive: string, pageOffset: bigint): Promise<number> {
  const fh = await open(archive, 'r');
  try {
    const hdr = Buffer.allocUnsafe(FRAME_HEADER_SIZE);
    const res = await fh.read(hdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
    if (res.bytesRead !== FRAME_HEADER_SIZE) throw new Error('short read of service frame header');
    const rowCount = hdr.readUInt32LE(16);
    return 4 * (rowCount + 1);
  } finally {
    await fh.close();
  }
}

async function main(): Promise<void> {
  const [archive, output] = process.argv.slice(2);
  if (!archive || !output) {
    process.stderr.write('usage: corrupt <input.lcar> <output-corrupt.lcar>\n');
    process.exit(2);
  }
  const plan = await corruptArchive(archive, output);
  process.stdout.write(
    JSON.stringify(
      {
        output,
        flipped: [
          {
            column: 'diag',
            pageOffset: plan.bigDiagPageOffset.toString(),
            victimRow: plan.victimRow,
            note: 'last byte of this row\'s value; huge row ' + plan.bigRow + ' untouched',
          },
          { column: 'service', pageOffset: plan.servicePageOffset.toString() },
        ],
      },
      null,
      2,
    ) + '\n',
  );
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`corrupt failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
