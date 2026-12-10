/**
 * One-shot query entry point. Runs a single query, streams the JSON result to
 * stdout (diagnostic bytes as base64) and prints peak RSS on stderr, then
 * exits. Spawning a fresh process per query is what makes the 160 MiB
 * peak-RSS guarantee independently measurable.
 */
import { readFileSync } from 'node:fs';
import { ArchiveReader } from './reader';
import { streamResultJson, type JsonSink } from './serialize';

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

export function currentRssKiB(): number {
  // VmHWM is the peak resident set size of this process so far (KiB).
  const status = readFileSync('/proc/self/status', 'utf8');
  const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
  if (!m) return 0;
  return Number(m[1]);
}

/** Sink over process.stdout that resolves each write only once flushed. */
export const stdoutSink: JsonSink = {
  write(chunk: string | Buffer): Promise<void> {
    return new Promise((resolve, reject) => {
      process.stdout.write(chunk, (err?: Error | null) => (err ? reject(err) : resolve()));
    });
  },
};

async function main(): Promise<void> {
  const params = parseArgs(process.argv);
  const reader = await ArchiveReader.open(params.archive);
  try {
    const result = await reader.query(params.service, params.minDurationMs);
    await streamResultJson(result, reader, stdoutSink);
    await stdoutSink.write('\n');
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
