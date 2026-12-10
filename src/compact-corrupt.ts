/**
 * Corruption builder for compacted LCAR archives.
 *
 * Models the exact failure mode in the compaction requirement: the tail
 * section of a compacted prefix/tail diagnostic page is shortened (bytes are
 * cut from the END of the packed payload — where the per-row tail region
 * lives), and every checksum/length is repaired afterwards so that:
 *
 *   - the truncated page's frame CRC-32 matches its new payload ("页校验相符"),
 *   - the frame payloadLen / catalog pageLength / catalog CRC / header
 *     catalogCrc32 are all consistent,
 *   - the archive as a whole still opens and every OTHER page is untouched.
 *
 * A CRC-only reader would accept this page and return silently truncated
 * diagnostics. The packed codec's semantic completeness checks (see
 * packed.ts) must instead reject the whole covered segment.
 *
 * CLI: node dist/compact-corrupt.js <compact.lcar> <out-corrupt.lcar> [truncateBytes=4096]
 */
import { open } from 'node:fs/promises';
import {
  COLUMN_DIAG,
  CODEC_CATALOG,
  CODEC_PACKED_DIAG,
  FORMAT_VERSION,
  FRAME_HEADER_SIZE,
  HEADER_SIZE,
  MAGIC,
  catalogBodyLength,
  decodeCatalogEntries,
  decodeFrameHeader,
  decodeHeader,
  encodeCatalogEntry,
  encodeFrameHeader,
  encodeHeader,
  type CatalogEntry,
} from './format';
import { crc32Buffer } from './crc';
import { PACKED_HEADER_SIZE } from './packed';

export interface TailTruncationPlan {
  input: string;
  output: string;
  target: { columnId: number; firstRow: number; rowCount: number; pageOffset: bigint };
  originalPayloadLen: number;
  truncatedBytes: number;
  newPayloadLen: number;
  repairedPageCrc32: number;
}

export async function buildTailTruncatedCopy(
  inputPath: string,
  outputPath: string,
  truncateBytes = 4096,
): Promise<TailTruncationPlan> {
  if (!Number.isInteger(truncateBytes) || truncateBytes <= 0) {
    throw new Error('truncateBytes must be a positive integer');
  }

  const inFh = await open(inputPath, 'r');
  try {
    const headerBuf = Buffer.allocUnsafe(HEADER_SIZE);
    let n = await inFh.read(headerBuf, 0, HEADER_SIZE, 0);
    if (n.bytesRead !== HEADER_SIZE) throw new Error('short header read');
    const header = decodeHeader(headerBuf);

    const catLen = Number(header.catalogLength);
    const catFrame = Buffer.allocUnsafe(catLen);
    n = await inFh.read(catFrame, 0, catLen, header.catalogOffset);
    if (n.bytesRead !== catLen) throw new Error('short catalog read');
    const catHdr = decodeFrameHeader(catFrame.subarray(0, FRAME_HEADER_SIZE));
    if (catHdr.codec !== CODEC_CATALOG) throw new Error('catalog codec mismatch');
    const catBody = catFrame.subarray(FRAME_HEADER_SIZE);
    if (crc32Buffer(catBody) !== catHdr.frameCrc32) throw new Error('source catalog CRC mismatch');
    const entryCount = catBody.readUInt32LE(0);
    const entries = decodeCatalogEntries(catBody.subarray(4), entryCount);

    // Target: the largest packed diagnostic page (the 60k-row compacted page).
    const target = entries
      .filter((e) => e.columnId === COLUMN_DIAG && e.codec === CODEC_PACKED_DIAG)
      .sort((a, b) => b.rowCount - a.rowCount || Number(b.pageLength - a.pageLength))[0];
    if (!target) throw new Error('archive has no CODEC_PACKED_DIAG diagnostic page to truncate');

    const ordered = entries.slice().sort((a, b) => Number(a.pageOffset - b.pageOffset));
    const outFh = await open(outputPath, 'w');
    const frameHdr = Buffer.alloc(FRAME_HEADER_SIZE);
    const newEntries: CatalogEntry[] = [];
    let plan: TailTruncationPlan | undefined;
    let cursor = BigInt(HEADER_SIZE);

    try {
      await outFh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0);

      for (const entry of ordered) {
        const pageOffset = cursor;
        const frameBuf = Buffer.allocUnsafe(FRAME_HEADER_SIZE);
        const hr = await inFh.read(frameBuf, 0, FRAME_HEADER_SIZE, entry.pageOffset);
        if (hr.bytesRead !== FRAME_HEADER_SIZE) throw new Error('short frame header read');
        const frame = decodeFrameHeader(frameBuf);
        const payloadLen = frame.payloadLen;
        const payload = Buffer.allocUnsafe(payloadLen);
        const pr = await inFh.read(payload, 0, payloadLen, entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
        if (pr.bytesRead !== payloadLen) throw new Error('short payload read');
        if (crc32Buffer(payload) !== frame.frameCrc32) {
          throw new Error(`source page ${entry.firstRow} already has a CRC mismatch`);
        }

        let outFrame: Buffer;
        let outPayload: Buffer;
        let outCrc: number;
        let outCodec = entry.codec;

        if (entry === target || (entry.pageOffset === target.pageOffset && entry.firstRow === target.firstRow)) {
          const cut = Math.min(truncateBytes, payloadLen - PACKED_HEADER_SIZE - 1);
          if (cut <= 0) throw new Error('packed page too short to truncate');
          const newLen = payloadLen - cut;
          outPayload = payload.subarray(0, newLen);
          outCrc = crc32Buffer(outPayload); // repaired checksum over the truncated payload
          encodeFrameHeader(frameHdr, entry.columnId, CODEC_PACKED_DIAG, entry.firstRow, entry.rowCount, newLen, outCrc);
          outFrame = Buffer.from(frameHdr);
          plan = {
            input: inputPath,
            output: outputPath,
            target: {
              columnId: entry.columnId,
              firstRow: entry.firstRow,
              rowCount: entry.rowCount,
              pageOffset,
            },
            originalPayloadLen: payloadLen,
            truncatedBytes: cut,
            newPayloadLen: newLen,
            repairedPageCrc32: outCrc,
          };
        } else {
          // Untouched page: preserve its exact frame header and payload.
          outFrame = frameBuf;
          outPayload = payload;
          outCrc = frame.frameCrc32;
        }

        await outFh.write(outFrame, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await outFh.write(outPayload, 0, outPayload.length, Number(pageOffset + BigInt(FRAME_HEADER_SIZE)));
        newEntries.push({
          pageOffset,
          pageLength: BigInt(FRAME_HEADER_SIZE + outPayload.length),
          columnId: entry.columnId,
          codec: outCodec,
          firstRow: entry.firstRow,
          rowCount: entry.rowCount,
          pageCrc32: outCrc,
          reserved: 0,
        });
        cursor += BigInt(FRAME_HEADER_SIZE + outPayload.length);
      }

      const bodyLen = catalogBodyLength(newEntries.length);
      const catBody = Buffer.alloc(bodyLen);
      catBody.writeUInt32LE(newEntries.length, 0);
      for (let i = 0; i < newEntries.length; i++) encodeCatalogEntry(catBody, i, newEntries[i]);
      const catCrc = crc32Buffer(catBody);
      const catFrame = Buffer.alloc(FRAME_HEADER_SIZE + bodyLen);
      encodeFrameHeader(catFrame, 0xff, CODEC_CATALOG, 0, newEntries.length, bodyLen, catCrc);
      catBody.copy(catFrame, FRAME_HEADER_SIZE);
      const catalogOffset = cursor;
      await outFh.write(catFrame, 0, catFrame.length, Number(catalogOffset));

      const headerOut = Buffer.alloc(HEADER_SIZE, 0);
      encodeHeader(headerOut, {
        totalRows: Number(header.totalRows),
        dataStart: BigInt(HEADER_SIZE),
        catalogOffset,
        catalogLength: BigInt(catFrame.length),
        catalogCrc32: catCrc,
      });
      headerOut.writeUInt32LE(MAGIC, 0);
      headerOut.writeUInt32LE(FORMAT_VERSION, 4);
      await outFh.write(headerOut, 0, HEADER_SIZE, 0);
    } finally {
      await outFh.close();
    }

    if (!plan) throw new Error('internal: truncation target was not rewritten');
    return plan;
  } finally {
    await inFh.close();
  }
}

async function main(): Promise<void> {
  const [input, output, bytesArg] = process.argv.slice(2);
  if (!input || !output) {
    process.stderr.write('usage: compact-corrupt <compact.lcar> <out-corrupt.lcar> [truncateBytes=4096]\n');
    process.exit(2);
  }
  const bytes = bytesArg ? Number(bytesArg) : 4096;
  const plan = await buildTailTruncatedCopy(input, output, bytes);
  process.stdout.write(
    JSON.stringify(
      {
        ...plan,
        target: { ...plan.target, pageOffset: plan.target.pageOffset.toString() },
      },
      null,
      2,
    ) + '\n',
  );
  process.stderr.write(
    `tail-truncated packed page col=${plan.target.columnId} firstRow=${plan.target.firstRow} ` +
      `rows=${plan.target.rowCount}: payload ${plan.originalPayloadLen} -> ${plan.newPayloadLen} ` +
      `(-${plan.truncatedBytes} B), CRC repaired to 0x${plan.repairedPageCrc32.toString(16).padStart(8, '0')}\n`,
  );
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`compact-corrupt failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
