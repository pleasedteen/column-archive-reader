/**
 * LCAR lossless compactor.
 *
 * Rewrites any existing LCAR v1 archive into a single compacted .lcar file
 * that the standard query path (query-cli / ArchiveReader) reads directly:
 *
 *   node dist/compact.js <input.lcar> <output.lcar> [--tail-window 256]
 *
 * Strategy, per data page:
 *   - service / duration pages and non-BLOB codecs are copied byte-for-byte
 *     (their payload CRC and frame fields are preserved);
 *   - diagnostic BLOB_TABLE pages are encoded with the prefix/tail codec
 *     (CODEC_PACKED_DIAG = 4, see packed.ts) when that is smaller;
 *   - if packing would not shrink a page (e.g. incompressible random bytes),
 *     the original BLOB_TABLE payload is passed through unchanged, so the
 *     compacted archive is never larger than necessary and every value is
 *     preserved exactly.
 *
 * The file header and catalog are rebuilt with fresh offsets/lengths/CRCs;
 * the output is one self-contained LCAR file. Compaction is lossless: the
 * packer self-checks every row reconstruction before accepting a packed page.
 */
import { open, type FileHandle } from 'node:fs/promises';
import {
  COLUMN_DIAG,
  CODEC_BLOB_TABLE,
  CODEC_CATALOG,
  CODEC_INT64_TABLE,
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
import { DEFAULT_TAIL_WINDOW, packBlobPayload } from './packed';

export interface CompactPageReport {
  columnId: number;
  firstRow: number;
  rowCount: number;
  sourceCodec: number;
  outputCodec: number;
  sourcePayloadLen: number;
  outputPayloadLen: number;
  packed: boolean;
  prefixGroups?: number;
}

export interface CompactSummary {
  input: string;
  output: string;
  inputBytes: number;
  outputBytes: number;
  tailWindow: number;
  pages: number;
  packedPages: number;
  passthroughPages: number;
  ratio: number;
  pageReports: CompactPageReport[];
}

export interface CompactOptions {
  tailWindow?: number;
}

interface PlannedPage {
  columnId: number;
  codec: number;
  firstRow: number;
  rowCount: number;
  payload: Buffer;
  crc: number;
  packed: boolean;
  prefixGroups?: number;
}

async function readExactly(fh: FileHandle, size: number, offset: bigint): Promise<Buffer> {
  const buf = Buffer.allocUnsafe(size);
  const res = await fh.read(buf, 0, size, offset);
  if (res.bytesRead !== size) throw new Error(`short read at offset ${offset}`);
  return buf;
}

export async function compactArchive(
  inputPath: string,
  outputPath: string,
  options: CompactOptions = {},
): Promise<CompactSummary> {
  const tailWindow = options.tailWindow ?? DEFAULT_TAIL_WINDOW;
  if (!Number.isInteger(tailWindow) || tailWindow < 0 || tailWindow > 1 << 20) {
    throw new Error(`invalid tailWindow ${tailWindow}`);
  }

  const inFh = await open(inputPath, 'r');
  try {
    const fileSize = (await inFh.stat()).size;
    const headerBuf = await readExactly(inFh, HEADER_SIZE, 0n);
    const header = decodeHeader(headerBuf); // validates magic/version
    if (header.dataStart !== BigInt(HEADER_SIZE)) {
      throw new Error('unsupported archive layout: dataStart != 64');
    }
    const catLen = Number(header.catalogLength);
    if (catLen < FRAME_HEADER_SIZE) throw new Error('catalog frame too short');
    const catFrame = await readExactly(inFh, catLen, header.catalogOffset);
    const catHdr = decodeFrameHeader(catFrame.subarray(0, FRAME_HEADER_SIZE));
    if (catHdr.codec !== CODEC_CATALOG) throw new Error('catalog frame has wrong codec');
    const catBody = catFrame.subarray(FRAME_HEADER_SIZE);
    if (crc32Buffer(catBody) !== catHdr.frameCrc32) {
      throw new Error('source catalog CRC mismatch; refusing to compact a damaged archive');
    }
    if (catBody.length < 4) throw new Error('catalog body truncated');
    const entryCount = catBody.readUInt32LE(0);
    if (catBody.length !== catalogBodyLength(entryCount)) throw new Error('catalog length mismatch');
    const entries = decodeCatalogEntries(catBody.subarray(4), entryCount);

    // Physical page order is given by pageOffset (catalog order is not
    // guaranteed to match write order in general).
    const ordered = entries.slice().sort((a, b) => Number(a.pageOffset - b.pageOffset));

    const planned: PlannedPage[] = [];
    const reports: CompactPageReport[] = [];

    for (const entry of ordered) {
      if (entry.pageOffset < header.dataStart || entry.pageOffset + entry.pageLength > BigInt(fileSize)) {
        throw new Error(`catalog page at ${entry.pageOffset} is outside the file`);
      }
      const hdrBuf = await readExactly(inFh, FRAME_HEADER_SIZE, entry.pageOffset);
      const frame = decodeFrameHeader(hdrBuf);
      if (frame.columnId !== entry.columnId || frame.codec !== entry.codec) {
        throw new Error(`frame at ${entry.pageOffset} disagrees with catalog column/codec`);
      }
      if (frame.firstRow !== entry.firstRow || frame.rowCount !== entry.rowCount) {
        throw new Error(`frame at ${entry.pageOffset} disagrees with catalog row segment`);
      }
      if (BigInt(FRAME_HEADER_SIZE + frame.payloadLen) !== entry.pageLength) {
        throw new Error(`frame at ${entry.pageOffset} length disagrees with catalog pageLength`);
      }
      const payload = await readExactly(inFh, frame.payloadLen, entry.pageOffset + BigInt(FRAME_HEADER_SIZE));
      const payloadCrc = crc32Buffer(payload);
      if (payloadCrc !== frame.frameCrc32) {
        throw new Error(
          `source page column=${entry.columnId} firstRow=${entry.firstRow} CRC mismatch; ` +
            'refusing to compact a damaged archive',
        );
      }
      if (entry.pageCrc32 !== frame.frameCrc32) {
        throw new Error(`catalog CRC for page at ${entry.pageOffset} disagrees with frame header`);
      }

      let outPayload = payload;
      let outCodec = frame.codec;
      let packed = false;
      let prefixGroups: number | undefined;

      if (entry.columnId === COLUMN_DIAG && frame.codec === CODEC_BLOB_TABLE) {
        const packedPayload = packBlobPayload(payload, frame.rowCount, tailWindow);
        if (packedPayload.length < payload.length) {
          outPayload = packedPayload;
          outCodec = CODEC_PACKED_DIAG;
          packed = true;
          // Group count is encoded at payload offset 12.
          prefixGroups = packedPayload.readUInt32LE(12);
        }
      } else if (frame.codec === CODEC_PACKED_DIAG) {
        // Already compact: pass through (reader will validate again on query).
        outCodec = CODEC_PACKED_DIAG;
      } else if (frame.codec !== CODEC_BLOB_TABLE && frame.codec !== CODEC_INT64_TABLE) {
        throw new Error(`unsupported source codec ${frame.codec}`);
      }

      const crc = crc32Buffer(outPayload);
      planned.push({
        columnId: entry.columnId,
        codec: outCodec,
        firstRow: entry.firstRow,
        rowCount: entry.rowCount,
        payload: outPayload,
        crc,
        packed,
        prefixGroups,
      });
      reports.push({
        columnId: entry.columnId,
        firstRow: entry.firstRow,
        rowCount: entry.rowCount,
        sourceCodec: frame.codec,
        outputCodec: outCodec,
        sourcePayloadLen: payload.length,
        outputPayloadLen: outPayload.length,
        packed,
        prefixGroups,
      });
    }

    // ---- Write the compacted archive -------------------------------------
    const outFh = await open(outputPath, 'w');
    try {
      await outFh.write(Buffer.alloc(HEADER_SIZE, 0), 0, HEADER_SIZE, 0); // header placeholder
      const frameHdr = Buffer.alloc(FRAME_HEADER_SIZE);
      const newEntries: CatalogEntry[] = [];
      let cursor = BigInt(HEADER_SIZE);

      for (const p of planned) {
        const pageOffset = cursor;
        encodeFrameHeader(
          frameHdr,
          p.columnId,
          p.codec,
          p.firstRow,
          p.rowCount,
          p.payload.length,
          p.crc,
        );
        await outFh.write(frameHdr, 0, FRAME_HEADER_SIZE, Number(pageOffset));
        await outFh.write(p.payload, 0, p.payload.length, Number(pageOffset + BigInt(FRAME_HEADER_SIZE)));
        newEntries.push({
          pageOffset,
          pageLength: BigInt(FRAME_HEADER_SIZE + p.payload.length),
          columnId: p.columnId,
          codec: p.codec,
          firstRow: p.firstRow,
          rowCount: p.rowCount,
          pageCrc32: p.crc,
          reserved: 0,
        });
        cursor += BigInt(FRAME_HEADER_SIZE + p.payload.length);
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
      const outputBytes = Number(catalogOffset) + catFrame.length;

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

      const packedPages = reports.filter((r) => r.packed).length;
      const summary: CompactSummary = {
        input: inputPath,
        output: outputPath,
        inputBytes: fileSize,
        outputBytes,
        tailWindow,
        pages: planned.length,
        packedPages,
        passthroughPages: planned.length - packedPages,
        ratio: outputBytes / fileSize,
        pageReports: reports,
      };
      return summary;
    } finally {
      await outFh.close();
    }
  } finally {
    await inFh.close();
  }
}

function parseCli(argv: string[]): { input: string; output: string; tailWindow: number; help: boolean } {
  const args = argv.slice(2);
  let input = '';
  let output = '';
  let tailWindow = DEFAULT_TAIL_WINDOW;
  let help = false;
  const positionals: string[] = [];
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--input') input = args[++i] ?? '';
    else if (a === '--output') output = args[++i] ?? '';
    else if (a === '--tail-window') tailWindow = Number(args[++i]);
    else if (a === '--help' || a === '-h') help = true;
    else positionals.push(a);
  }
  if (positionals.length >= 1 && !input) input = positionals[0];
  if (positionals.length >= 2 && !output) output = positionals[1];
  return { input, output, tailWindow, help };
}

async function main(): Promise<void> {
  const params = parseCli(process.argv);
  if (params.help || !params.input || !params.output) {
    process.stderr.write(
      [
        'usage: compact <input.lcar> <output.lcar> [--tail-window 256]',
        '       compact --input <in.lcar> --output <out.lcar> [--tail-window 256]',
        '',
        'Losslessly compact an LCAR archive. Diagnostic pages whose rows share',
        'long prefixes are rewritten with the prefix/tail codec (4); other',
        'pages are copied unchanged. The output is readable by query-cli as-is.',
        '',
      ].join('\n'),
    );
    process.exit(params.help ? 0 : 2);
  }
  const t0 = Date.now();
  const summary = await compactArchive(params.input, params.output, { tailWindow: params.tailWindow });
  const mib = (b: number): string => (b / 1024 / 1024).toFixed(2) + ' MiB';
  process.stderr.write(
    `compact ${summary.input} -> ${summary.output}: ${mib(summary.inputBytes)} -> ` +
      `${mib(summary.outputBytes)} (${(summary.ratio * 100).toFixed(1)}%), ` +
      `${summary.packedPages} packed page(s), ${summary.passthroughPages} passthrough, ` +
      `${Date.now() - t0} ms\n`,
  );
  for (const r of summary.pageReports) {
    if (r.packed || r.columnId === COLUMN_DIAG) {
      process.stderr.write(
        `  col=${r.columnId} rows=${r.firstRow}+${r.rowCount}: codec ${r.sourceCodec}->${r.outputCodec} ` +
          `payload ${mib(r.sourcePayloadLen)} -> ${mib(r.outputPayloadLen)}` +
          (r.prefixGroups !== undefined ? ` groups=${r.prefixGroups}` : '') + '\n',
      );
    }
  }
  process.stdout.write(JSON.stringify(summary, null, 2) + '\n');
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`compact failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
