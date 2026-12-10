/**
 * Produce tampered copies of an LCAR archive for the reconciliation replay.
 *
 * Three attack shapes, all against an UNTOUCHED catalog:
 *   1. forgePageSwap — replace the big diagnostic page with a forged page of
 *      the SAME length and the SAME CRC-32 (content bytes flipped, then the
 *      last 4 payload bytes solved to restore the checksum). Only the
 *      catalog-bound per-page SHA-256 can detect this. Expectation: exactly
 *      that page's column segment becomes unavailable, every other row is
 *      judged normally and keeps its original diagnostic bytes.
 *   2. tamperCatalog — flip one byte inside the catalog body. The batch can
 *      no longer be confirmed against the credential. Expectation: failure
 *      receipt, zero rows.
 *   3. (replay also runs the intact archive with a FOREIGN credential to
 *      model a wholesale package swap — same fail-closed receipt.)
 */
import { copyFile, open } from 'node:fs/promises';
import { COLUMN_DIAG, FRAME_HEADER_SIZE } from './format';
import { CRC_INIT, crc32Update } from './crc';
import { crcPatchSuffix4 } from './crcforge';
import { ArchiveReader } from './reader';

export interface ForgePlan {
  archive: string;
  output: string;
  pageOffset: bigint;
  payloadLen: number;
  offsetTableBytes: number;
  originalCrc32: number;
  firstRow: number;
  rowCount: number;
}

/** Locate the big diagnostic page that the forge will replace. */
export async function planPageSwap(archive: string, output: string, credential: Buffer): Promise<ForgePlan> {
  const reader = await ArchiveReader.open(archive, credential);
  try {
    const { segments } = await reader.loadCatalog();
    const big = segments[COLUMN_DIAG]
      .slice()
      .sort((a, b) => Number(b.entry.pageLength - a.entry.pageLength))[0];
    if (!big) throw new Error('archive has no diagnostic page to swap');
    const payloadLen = Number(big.entry.pageLength) - FRAME_HEADER_SIZE;
    const offsetTableBytes = 4 * (big.entry.rowCount + 1);
    // The forge flips 16 content bytes and patches the final 4 payload bytes;
    // both must fit inside the value region without overlapping.
    if (payloadLen - offsetTableBytes < 64) {
      throw new Error('diagnostic value region too small for a safe in-place forge');
    }
    return {
      archive,
      output,
      pageOffset: big.entry.pageOffset,
      payloadLen,
      offsetTableBytes,
      originalCrc32: big.entry.pageCrc32,
      firstRow: big.entry.firstRow,
      rowCount: big.entry.rowCount,
    };
  } finally {
    await reader.close();
  }
}

async function xorBytes(path: string, offset: bigint, mask: number, count: number): Promise<void> {
  const fh = await open(path, 'r+');
  try {
    const buf = Buffer.alloc(count);
    const res = await fh.read(buf, 0, count, Number(offset));
    if (res.bytesRead !== count) throw new Error(`short read at ${offset}`);
    for (let i = 0; i < count; i++) buf[i] ^= mask;
    await fh.write(buf, 0, count, Number(offset));
  } finally {
    await fh.close();
  }
}

/**
 * Copy `archive` to `output`, then rewrite the big diagnostic page in place
 * so its payload keeps the original length and CRC-32 but carries different
 * bytes (different SHA-256). Bounded memory: one streaming pass over the
 * page to compute the running CRC of all but the last 4 bytes.
 */
export async function forgePageSwap(archive: string, output: string, credential: Buffer): Promise<ForgePlan> {
  const plan = await planPageSwap(archive, output, credential);
  await copyFile(archive, output);

  const valuesBase = plan.pageOffset + BigInt(FRAME_HEADER_SIZE + plan.offsetTableBytes);
  const valuesLen = plan.payloadLen - plan.offsetTableBytes;
  // 1. Alter real content: flip 16 bytes inside the value region, clear of
  //    the 4-byte CRC patch that lands at the very end of the payload.
  const flipAt = BigInt(Math.min(8192, valuesLen - 20));
  await xorBytes(output, valuesBase + flipAt, 0xff, 16);

  // 2. Running CRC over payload[0 .. payloadLen-4) of the modified file.
  const payloadBase = plan.pageOffset + BigInt(FRAME_HEADER_SIZE);
  const prefixLen = plan.payloadLen - 4;
  const fh = await open(output, 'r');
  let crcPrefix: number;
  try {
    const chunk = Buffer.allocUnsafe(1024 * 1024);
    let crc = CRC_INIT;
    let consumed = 0;
    while (consumed < prefixLen) {
      const want = Math.min(chunk.length, prefixLen - consumed);
      const res = await fh.read(chunk, 0, want, payloadBase + BigInt(consumed));
      if (res.bytesRead !== want) throw new Error('page truncated while forging');
      crc = crc32Update(crc, chunk.subarray(0, want));
      consumed += want;
    }
    crcPrefix = crc;
  } finally {
    await fh.close();
  }

  // 3. Solve the last 4 payload bytes so the forged page's CRC-32 equals the
  //    original — same length, same CRC, different content.
  const patch = crcPatchSuffix4(crcPrefix, plan.originalCrc32);
  const fhOut = await open(output, 'r+');
  try {
    await fhOut.write(patch, 0, 4, Number(payloadBase + BigInt(prefixLen)));
  } finally {
    await fhOut.close();
  }
  return plan;
}

/** Copy `archive` to `output` and flip one byte inside the catalog body. */
export async function tamperCatalog(archive: string, output: string, credential: Buffer): Promise<bigint> {
  const reader = await ArchiveReader.open(archive, credential);
  let catalogBodyOffset: bigint;
  try {
    // One trusted look at the catalog location before we corrupt the copy.
    const fh = await open(archive, 'r');
    try {
      const headerBuf = Buffer.alloc(64);
      await fh.read(headerBuf, 0, 64, 0);
      catalogBodyOffset = headerBuf.readBigUInt64LE(24) + BigInt(FRAME_HEADER_SIZE);
    } finally {
      await fh.close();
    }
  } finally {
    await reader.close();
  }
  await copyFile(archive, output);
  // Flip a byte a few entries into the catalog body: the credential check
  // (and the catalog CRC) must reject the whole batch.
  await xorBytes(output, catalogBodyOffset + 10n, 0xff, 1);
  return catalogBodyOffset;
}

async function main(): Promise<void> {
  const [mode, archive, output, credentialFile] = process.argv.slice(2);
  if (!mode || !archive || !output || !credentialFile) {
    process.stderr.write(
      'usage: corrupt <forge-page|tamper-catalog> <input.lcar> <output.lcar> <credential.cred>\n',
    );
    process.exit(2);
  }
  const { loadCredential } = await import('./credential');
  const credential = await loadCredential({ file: credentialFile });
  if (mode === 'forge-page') {
    const plan = await forgePageSwap(archive, output, credential);
    process.stdout.write(
      JSON.stringify(
        {
          output,
          forgedPage: {
            column: 'diag',
            firstRow: plan.firstRow,
            rowCount: plan.rowCount,
            pageOffset: plan.pageOffset.toString(),
            payloadLen: plan.payloadLen,
            crc32Preserved: plan.originalCrc32.toString(16),
          },
        },
        null,
        2,
      ) + '\n',
    );
  } else if (mode === 'tamper-catalog') {
    const at = await tamperCatalog(archive, output, credential);
    process.stdout.write(JSON.stringify({ output, catalogByteFlippedAt: at.toString() }, null, 2) + '\n');
  } else {
    process.stderr.write(`unknown mode: ${mode}\n`);
    process.exit(2);
  }
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`corrupt failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
