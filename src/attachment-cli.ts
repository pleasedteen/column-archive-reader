/**
 * One-shot attachment query / download entry point.
 *
 * Status mode (default) — same filter and row order as `/query`, but every
 * returned row is annotated with the named attachment's per-row status:
 *
 *   node dist/attachment-cli.js --archive a.lcar --service billing \
 *       --min-duration-ms 1300 --name trace.bin
 *
 * Download mode — stream one row's named member raw bytes to a file (or
 * stdout with --out -), with CRC verified before the bytes are moved:
 *
 *   node dist/attachment-cli.js --archive a.lcar --service billing \
 *       --min-duration-ms 1300 --name trace.bin --row 101 --out trace.bin
 *
 * Peak RSS is printed on stderr as peakRssKiB=<VmHWM>, matching query-cli so
 * the replay can measure each fresh process independently.
 */
import { createWriteStream } from 'node:fs';
import { ArchiveReader, AttachmentRowNotInQueryError, type AttachmentQueryResult } from './reader';
import { currentRssKiB } from './query-cli';

export interface AttachmentCliParams {
  archive: string;
  service: string;
  minDurationMs: number;
  name: string;
  row?: number;
  out?: string;
}

export function parseAttachmentArgs(argv: string[]): AttachmentCliParams {
  const args = argv.slice(2);
  const p: AttachmentCliParams = { archive: '', service: '', minDurationMs: NaN, name: '' };
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--archive') p.archive = args[++i];
    else if (a === '--service') p.service = args[++i];
    else if (a === '--min-duration-ms') p.minDurationMs = Number(args[++i]);
    else if (a === '--name' || a === '--attachment' || a === '--attachment-name') p.name = args[++i];
    else if (a === '--row' || a === '--row-number') p.row = Number(args[++i]);
    else if (a === '--out') p.out = args[++i];
  }
  if (!p.archive || !p.name) {
    process.stderr.write(
      'usage: attachment-cli --archive <file.lcar> --name <attachment> ' +
        '[--service <name> --min-duration-ms <n>] [--row <r> --out <file|->]\n',
    );
    process.exit(2);
  }
  if (p.row !== undefined && !Number.isInteger(p.row)) {
    process.stderr.write('--row must be an integer\n');
    process.exit(2);
  }
  return p;
}

function writeWithBackpressure(stream: NodeJS.WritableStream, buf: Buffer): Promise<void> {
  return new Promise((resolve, reject) => {
    const onError = (err: Error): void => {
      stream.removeListener('drain', onDrain);
      reject(err);
    };
    const onDrain = (): void => {
      stream.removeListener('error', onError);
      resolve();
    };
    stream.once('error', onError);
    let ok: boolean;
    try {
      ok = stream.write(buf);
    } catch (err) {
      stream.removeListener('error', onError);
      reject(err as Error);
      return;
    }
    if (ok) {
      stream.removeListener('error', onError);
      resolve();
    } else {
      stream.once('drain', onDrain);
    }
  });
}

async function runStatus(reader: ArchiveReader, p: AttachmentCliParams): Promise<void> {
  // Status mode requires the original filter; default to the replay scenario
  // threshold only when the caller omits the numeric filter? No: require both
  // service and threshold for filter reuse, but allow a permissive fallback
  // used by manual tooling: if omitted, use service='' (matches no service)
  // is wrong. Instead require them explicitly.
  if (!p.service || !Number.isFinite(p.minDurationMs)) {
    process.stderr.write('status mode requires --service and --min-duration-ms\n');
    process.exit(2);
  }
  const result: AttachmentQueryResult = await reader.queryAttachments(
    p.service,
    p.minDurationMs,
    p.name,
  );
  process.stdout.write(JSON.stringify(result) + '\n');
  process.stderr.write(`peakRssKiB=${currentRssKiB()}\n`);
}

async function runDownload(reader: ArchiveReader, p: AttachmentCliParams): Promise<void> {
  if (p.row === undefined) {
    process.stderr.write('download mode requires --row <r>\n');
    process.exit(2);
  }
  const target =
    p.service && Number.isFinite(p.minDurationMs)
      ? await reader.resolveAttachment(p.service, p.minDurationMs, p.row, p.name)
      : await reader.resolveAttachmentByRow(p.row, p.name);

  if (target.status !== 'present') {
    const payload = {
      row: p.row,
      name: p.name,
      status: target.status,
      reason: target.reason ?? null,
      size: target.size,
    };
    process.stdout.write(JSON.stringify(payload) + '\n');
    process.stderr.write(`peakRssKiB=${currentRssKiB()}\n`);
    process.exit(target.status === 'missing' ? 4 : 5);
  }

  const toStdout = p.out === undefined || p.out === '-';
  const out: NodeJS.WritableStream = toStdout ? process.stdout : createWriteStream(p.out!, { flags: 'w' });
  const chunk = Buffer.allocUnsafe(1024 * 1024);
  const bytes = await reader.pipeAttachment(target, chunk, (buf) => writeWithBackpressure(out, buf));
  if (!toStdout) {
    const fileOut = out as ReturnType<typeof createWriteStream>;
    await new Promise<void>((resolve, reject) => {
      fileOut.once('finish', () => resolve());
      fileOut.once('error', reject);
      fileOut.end();
    });
  }
  process.stderr.write(
    `attachmentDownloaded=${JSON.stringify({ row: p.row, name: p.name, bytes, crc32: target.crc32 })}\n`,
  );
  process.stderr.write(`peakRssKiB=${currentRssKiB()}\n`);
}

async function main(): Promise<void> {
  const p = parseAttachmentArgs(process.argv);
  const reader = await ArchiveReader.open(p.archive);
  try {
    if (p.row !== undefined) await runDownload(reader, p);
    else await runStatus(reader, p);
  } finally {
    await reader.close();
  }
}

if (require.main === module) {
  main().catch((err) => {
    if (err instanceof AttachmentRowNotInQueryError) {
      process.stderr.write(`attachment error: ${err.message}\n`);
      process.exit(3);
    }
    process.stderr.write(`attachment-cli failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
