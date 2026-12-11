/**
 * One-shot query entry point. Runs a single query, streams the JSON result on
 * stdout (diagnostic bytes base64-encoded, including values larger than the
 * memory budget) and reports peak RSS on stderr, then exits.
 * Spawning a fresh process per query is what makes the 160 MiB peak-RSS
 * guarantee independently measurable.
 */
import { readFileSync } from 'node:fs';
import { ArchiveReader, type QueryResult } from './reader';
import { writeQueryJson } from './serialize';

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

/** Write to a stream, returning a promise that resolves once drained. */
function streamWriter(stream: NodeJS.WritableStream): (chunk: string) => Promise<void> {
  return (chunk: string) =>
    new Promise((resolve, reject) => {
      if (!stream.write(chunk)) {
        stream.once('drain', () => resolve());
        stream.once('error', reject);
      } else {
        resolve();
      }
    });
}

export function currentRssKiB(): number {
  // VmHWM is the peak resident set size of this process so far (KiB).
  const status = readFileSync('/proc/self/status', 'utf8');
  const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
  if (!m) return 0;
  return Number(m[1]);
}

async function main(): Promise<void> {
  const params = parseArgs(process.argv);
  const reader = await ArchiveReader.open(params.archive);
  try {
    const result: QueryResult = await reader.query(params.service, params.minDurationMs);
    await writeQueryJson(reader, result, streamWriter(process.stdout));
    await new Promise<void>((resolve, reject) =>
      process.stdout.write('\n', (err) => (err ? reject(err) : resolve())),
    );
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
