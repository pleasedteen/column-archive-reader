/**
 * Produce a corrupted copy of an LCAR archive.
 *
 * The trusted catalog is left untouched. Two targeted byte flips:
 *
 *   1. Round "broken tail": only the big diagnostic page's LAST row's value
 *      byte is flipped. The page's CRC-32 therefore fails as a whole, so the
 *      page's hit rows (including the oversized one) come back as "unreadable"
 *      while other pages' empty and non-empty diagnostics stay readable.
 *
 *   2. A classic broad-corruption mode (used by the functional selftest and
 *      the CLI): one diagnostic page and one service page are flipped, making
 *      some rows undecidable ("review").
 *
 * Flipped bytes always sit inside the value region (past the offset table), so
 * boundaries stay parseable and the failure is reported as a CRC mismatch.
 */
import { copyFile, open } from 'node:fs/promises';
import { COLUMN_DIAG, COLUMN_SERVICE, FRAME_HEADER_SIZE } from './format';
import { ArchiveReader } from './reader';

export interface CorruptionPlan {
  archive: string;
  output: string;
  bigDiagPageOffset: bigint;
  bigDiagOffsetTableBytes: number;
  /** Absolute byte offset of the deliberate flip inside the page's last row. */
  bigDiagTailFlipOffset: bigint;
  servicePageOffset: bigint;
  serviceOffsetTableBytes: number;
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

/** Locate the biggest diagnostic page and one service page to corrupt. */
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

    // The big page's offset table is read to locate its final row's value.
    const tableBytes = 4 * (big.entry.rowCount + 1);
    const tableOffset = big.entry.pageOffset + BigInt(FRAME_HEADER_SIZE);
    const fh = await open(archive, 'r');
    let tailStart: number;
    let tailEnd: number;
    try {
      const table = Buffer.allocUnsafe(tableBytes);
      const res = await fh.read(table, 0, tableBytes, Number(tableOffset));
      if (res.bytesRead !== tableBytes) throw new Error('short read of big diag offset table');
      tailStart = table.readUInt32LE((big.entry.rowCount - 1) * 4);
      tailEnd = table.readUInt32LE(big.entry.rowCount * 4);
    } finally {
      await fh.close();
    }
    if (tailEnd <= tailStart) {
      throw new Error('big diag page last row is empty; nothing to flip');
    }
    const valuesBase = tableOffset + BigInt(tableBytes);
    const bigDiagTailFlipOffset = valuesBase + BigInt(tailStart) + BigInt((tailEnd - tailStart) >> 1);

    return {
      archive,
      output,
      bigDiagPageOffset: big.entry.pageOffset,
      bigDiagOffsetTableBytes: tableBytes,
      bigDiagTailFlipOffset,
      servicePageOffset: svc.entry.pageOffset,
      serviceOffsetTableBytes: 4 * (svc.entry.rowCount + 1),
    };
  } finally {
    await reader.close();
  }
}

/**
 * Corrupt only the big diagnostic page's last value byte. This models the
 * "broken right at the page tail" case: the whole page fails its CRC, so every
 * hit on that page is unreadable, while the rest of the archive is untouched.
 */
export async function corruptDiagTailOnly(archive: string, output: string): Promise<CorruptionPlan> {
  try {
    // Copy first so the flip never touches the trusted archive, even if the
    // two paths accidentally point at the same inode.
    await copyFile(archive, output);
  } catch (err) {
    throw new Error(`cannot copy archive for corruption: ${(err as Error).message}`);
  }
  const plan = await planCorruption(archive, output);
  await flip(output, plan.bigDiagTailFlipOffset);
  return plan;
}

/** Broad corruption: big diag page plus one service page (legacy CLI mode). */
export async function corruptArchive(archive: string, output: string): Promise<CorruptionPlan> {
  await copyFile(archive, output);
  const plan = await planCorruption(archive, output);
  await flip(output, plan.bigDiagTailFlipOffset);
  await flip(
    output,
    plan.servicePageOffset + BigInt(FRAME_HEADER_SIZE + plan.serviceOffsetTableBytes + 64),
  );
  return plan;
}

async function main(): Promise<void> {
  const [archive, output] = process.argv.slice(2);
  if (!archive || !output) {
    process.stderr.write('usage: corrupt <input.lcar> <output-corrupt.lcar> [--tail-only]\n');
    process.exit(2);
  }
  const tailOnly = process.argv.includes('--tail-only');
  const plan = tailOnly
    ? await corruptDiagTailOnly(archive, output)
    : await corruptArchive(archive, output);
  process.stdout.write(
    JSON.stringify(
      {
        output,
        mode: tailOnly ? 'diag-tail-only' : 'diag-tail+service',
        flipped: [
          { column: 'diag', offset: plan.bigDiagTailFlipOffset.toString() },
          ...(tailOnly ? [] : [{ column: 'service', offset: plan.servicePageOffset.toString() }]),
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
