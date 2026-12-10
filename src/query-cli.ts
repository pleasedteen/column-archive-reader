/**
 * One-shot query entry point. Runs a single query, prints the JSON result on
 * stdout (diagnostic bytes as base64) and peak RSS on stderr, then exits.
 * Spawning a fresh process per query is what makes the 160 MiB peak-RSS
 * guarantee independently measurable.
 */
import { readFileSync } from 'node:fs';
import { ArchiveReader, type DiagValue, type QueryResult } from './reader';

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
    // Values too large to be resident are reported by file range; see
    // writeResultJson for the streaming form used by the service.
    if (value && typeof value === 'object' && 'bytes' in value && 'readable' in value) {
      const v = value as DiagValue;
      if (!v.readable) return { readable: false };
      if (v.range) {
        return { readable: true, range: { offset: v.range.offset.toString(), length: v.range.length } };
      }
      return { readable: true, dataBase64: v.bytes.toString('base64') };
    }
    return value;
  });
}

/** Base64 encoder that keeps 3-byte alignment across streamed chunks. */
class StreamingBase64 {
  private carry: Buffer = EMPTY_CARRY;
  encode(chunk: Buffer): string {
    if (chunk.length === 0) return '';
    let joined: Buffer = chunk;
    if (this.carry.length > 0) {
      joined = Buffer.allocUnsafe(this.carry.length + chunk.length);
      this.carry.copy(joined, 0);
      chunk.copy(joined, this.carry.length);
    }
    const usable = joined.length - (joined.length % 3);
    if (usable === joined.length) {
      this.carry = EMPTY_CARRY;
    } else {
      this.carry = Buffer.allocUnsafe(joined.length - usable);
      joined.copy(this.carry, 0, usable);
    }
    return usable === 0 ? '' : joined.toString('base64', 0, usable);
  }
  finish(): string {
    const leftover = this.carry;
    this.carry = EMPTY_CARRY;
    return leftover.length > 0 ? leftover.toString('base64') : '';
  }
}
const EMPTY_CARRY = Buffer.alloc(0);

export type WriteFn = (text: string) => Promise<void>;

/**
 * Serialize a query result as JSON, streaming large diagnostics straight from
 * the archive file. For inline values this yields the same JSON as stringifying
 * the result with `resultToJson`'s replacer; for range values it expands them
 * into the same `dataBase64` field, so a multi-hundred-MiB diagnostic never has
 * to be materialized while the client still receives all raw bytes.
 */
export async function writeResultJson(
  reader: StreamSource,
  result: QueryResult,
  write: WriteFn,
): Promise<void> {
  await write('{"service":' + JSON.stringify(result.service));
  await write(',"minDurationMs":' + JSON.stringify(result.minDurationMs));
  await write(',"totalRows":' + JSON.stringify(result.totalRows));
  await write(',"rows":[');
  for (let i = 0; i < result.rows.length; i++) {
    const row = result.rows[i];
    if (i > 0) await write(',');
    await write(
      '{"row":' + row.row +
        ',"class":' + JSON.stringify(row.class) +
        ',"serviceName":' + JSON.stringify(row.serviceName) +
        ',"durationMs":' + JSON.stringify(row.durationMs) +
        ',"diag":',
    );
    const diag = row.diag;
    if (!diag.readable) {
      await write('{"readable":false}');
    } else if (diag.range) {
      const enc = new StreamingBase64();
      await write('{"readable":true,"dataBase64":"');
      for await (const chunk of reader.streamRange(diag.range.offset, diag.range.length)) {
        const s = enc.encode(chunk);
        if (s) await write(s);
      }
      const tail = enc.finish();
      if (tail) await write(tail);
      await write('"}');
    } else if (diag.bytes.length === 0) {
      await write('{"readable":true,"dataBase64":""}');
    } else {
      await write('{"readable":true,"dataBase64":' + JSON.stringify(diag.bytes.toString('base64')) + '}');
    }
    await write('}');
  }
  await write('],"skippedRows":' + JSON.stringify(result.skippedRows));
  await write(',"poisonedPages":' + JSON.stringify(result.poisonedPages));
  await write('}');
}

/** Minimal interface needed to stream a diagnostic range. */
export interface StreamSource {
  streamRange(offset: bigint, length: number): AsyncGenerator<Buffer>;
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
    // Diagnostics larger than the inline threshold are streamed from disk so
    // the full JSON (including every raw byte) is emitted without ever holding
    // a multi-hundred-MiB value in memory.
    await writeResultJson(reader, result, (text) => {
      if (text.length === 0) return Promise.resolve();
      return new Promise<void>((resolve) => {
        if (process.stdout.write(text)) resolve();
        else process.stdout.once('drain', resolve);
      });
    });
    await new Promise<void>((resolve) => process.stdout.write('\n', () => resolve()));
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
