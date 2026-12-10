/**
 * One-shot query entry point. Runs a single query, prints the JSON result on
 * stdout (diagnostic bytes as base64) and peak RSS on stderr, then exits.
 * Spawning a fresh process per query is what makes the 160 MiB peak-RSS
 * guarantee independently measurable.
 */
import { readFileSync } from 'node:fs';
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

async function main(): Promise<void> {
  const params = parseArgs(process.argv);
  const reader = await ArchiveReader.open(params.archive);
  try {
    const result = await reader.query(params.service, params.minDurationMs);
    process.stdout.write(resultToJson(result) + '\n');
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
