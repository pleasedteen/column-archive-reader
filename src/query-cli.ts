/**
 * One-shot query entry point. Runs a single query, streams the JSON result on
 * stdout (diagnostic bytes base64-encoded in bounded windows, so a 224 MiB
 * value never materializes) and prints peak RSS on stderr, then exits.
 * Spawning a fresh process per query is what makes the 160 MiB peak-RSS
 * guarantee independently measurable.
 */
import { readFileSync } from 'node:fs';
import type { StreamSink } from './reader';
import { ArchiveReader, type QueryResult } from './reader';

export interface CliParams {
  archive: string;
  service: string;
  minDurationMs: number;
}

export function parseArgs(argv: string[]): CliParams {
  const args = argv.slice(2);
  let archive = '';
  let service = '';
  let minDurationMs = NaN;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--archive') archive = args[++i];
    else if (a === '--service') service = args[++i];
    else if (a === '--min-duration-ms') minDurationMs = Number(args[++i]);
    else if (a === '--params') {
      const p = JSON.parse(readFileSync(args[++i], 'utf8')) as Partial<CliParams>;
      if (p.archive) archive = p.archive;
      if (p.service) service = p.service;
      if (typeof p.minDurationMs === 'number') minDurationMs = p.minDurationMs;
    }
  }
  if (!archive || !service || !Number.isFinite(minDurationMs)) {
    process.stderr.write(
      'usage: query-cli --archive <file.lcar> --service <name> --min-duration-ms <n>\n',
    );
    process.exit(2);
  }
  return { archive, service, minDurationMs };
}

export function resultToJson(result: QueryResult): string {
  return JSON.stringify(result, (_key, value) => {
    // Diag values: zero-length stays an empty base64 string (""), while an
    // unreadable value carries readable:false and no data field at all.
    if (value && typeof value === 'object' && 'bytes' in value && 'readable' in value) {
      const v = value as { bytes: Buffer; readable: boolean };
      return v.readable ? { readable: true, dataBase64: v.bytes.toString('base64') } : { readable: false };
    }
    return value;
  });
}

export function currentRssKiB(): number {
  // VmHWM is the peak resident set size of this process so far (KiB).
  const status = readFileSync('/proc/self/status', 'utf8');
  const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
  if (!m) return 0;
  return Number(m[1]);
}

/** Back-pressured stdout sink: never buffers an unbounded answer in memory. */
export function stdoutSink(): StreamSink {
  const stdout = process.stdout;
  return {
    write(chunk: string | Buffer): Promise<void> {
      return new Promise((resolve, reject) => {
        // Attach at most one error listener for the lifetime of the stream;
        // re-adding one per write would trip the EventEmitter leak warning.
        const onError = (err: Error): void => reject(err);
        if (!stdout.listenerCount('error')) stdout.on('error', onError);
        if (stdout.write(chunk)) resolve();
        else stdout.once('drain', () => resolve());
      });
    },
  };
}

async function main(): Promise<void> {
  const params = parseArgs(process.argv);
  const reader = await ArchiveReader.open(params.archive);
  try {
    await reader.streamQueryJson(params.service, params.minDurationMs, stdoutSink());
    process.stdout.write('\n');
    process.stderr.write(`peakRssKiB=${currentRssKiB()}\n`);
  } finally {
    await reader.close();
  }
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`query failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
