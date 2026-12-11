/**
 * Produce a corrupted copy of an LCAR archive.
 *
 * The trusted catalog is left untouched. Two targeted byte flips make:
 *   1. the big diagnostic page fail its per-page CRC-32 via damage at the very
 *      TAIL of its payload (its whole column segment becomes unreadable, while
 *      later intact pages stay fully usable), and
 *   2. one service page fail, so some rows can no longer be proven to belong
 *      to another service and therefore become "review".
 * Page-level isolation keeps every other page, even of the same column, usable.
 */
import { copyFile, open } from 'node:fs/promises';
import { COLUMN_DIAG, COLUMN_SERVICE, FRAME_HEADER_SIZE } from './format';
import { ArchiveReader } from './reader';

export interface CorruptionPlan {
  archive: string;
  output: string;
  bigDiagPageOffset: bigint;
  bigDiagPayloadLen: number;
  servicePageOffset: bigint;
  serviceOffsetTableBytes: number;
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
    return {
      archive,
      output,
      bigDiagPageOffset: big.entry.pageOffset,
      bigDiagPayloadLen: big.frame.payloadLen,
      servicePageOffset: svc.entry.pageOffset,
      serviceOffsetTableBytes: 4 * (svc.entry.rowCount + 1),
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
  // Flip the LAST payload byte of the big diag page. Only the page tail is
  // damaged: the offset table and every earlier value still parse, but the
  // page-wide CRC-32 fails, so the reader must mark the WHOLE page's column
  // segment unreadable rather than return partially-read bytes.
  const diagFlip =
    plan.bigDiagPageOffset + BigInt(FRAME_HEADER_SIZE + plan.bigDiagPayloadLen - 1);
  await flip(output, diagFlip);
  // Service page: flip inside its value region too (past its offset table).
  await flip(
    output,
    plan.servicePageOffset + BigInt(FRAME_HEADER_SIZE + plan.serviceOffsetTableBytes + 64),
  );
  return plan;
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
          { column: 'diag', pageOffset: plan.bigDiagPageOffset.toString() },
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
