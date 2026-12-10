/**
 * One-shot query entry point. Runs a single query, streams the JSON result to
 * stdout (diagnostic bytes converted to base64 in bounded chunks) and prints
 * peak RSS on stderr, then exits. Spawning a fresh process per query is what
 * makes the 160 MiB peak-RSS guarantee independently measurable.
 */
import { readFileSync } from 'node:fs';
import { ArchiveReader } from './reader';
import { streamQueryJson } from './serialize';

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

async function main(): Promise<void> {
  const params = parseArgs(process.argv);
  const reader = await ArchiveReader.open(params.archive);
  try {
    const result = await reader.query(params.service, params.minDurationMs);
    // Stream straight to stdout: even one ~224 MiB diagnostic never sits fully
    // in memory, yet the client receives the complete base64 of the raw bytes.
    await streamQueryJson(process.stdout, reader, result);
    await new Promise<void>((resolve, reject) => {
      process.stdout.write('\n', (err) => (err ? reject(err) : resolve()));
    });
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
