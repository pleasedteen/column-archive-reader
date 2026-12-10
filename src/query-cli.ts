/**
 * One-shot query entry point. Runs a single query, prints the JSON receipt
 * on stdout (diagnostic bytes as base64) and peak RSS on stderr, then exits.
 * Spawning a fresh process per query is what makes the 160 MiB peak-RSS
 * guarantee independently measurable.
 *
 * The batch credential (32 bytes, kept separately by operations) is required.
 * If the package was swapped or the catalog cannot be confirmed, stdout
 * carries a failure receipt with zero rows and the process exits with code 3
 * — the client never sees a single row from an unconfirmed batch.
 *
 * Exit codes: 0 = batch confirmed, result returned; 3 = failure receipt
 * (batch not confirmed); 1 = unexpected error; 2 = bad usage.
 */
import { readFileSync } from 'node:fs';
import { ArchiveReader, BatchConfirmationError, type QueryResult } from './reader';
import { loadCredential } from './credential';

export interface CliParams {
  archive: string;
  service: string;
  minDurationMs: number;
  credentialHex?: string;
  credentialFile?: string;
}

export function parseArgs(argv: string[]): CliParams {
  const args = argv.slice(2);
  let archive = '';
  let service = '';
  let minDurationMs = NaN;
  let credentialHex: string | undefined;
  let credentialFile: string | undefined;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--archive') archive = args[++i];
    else if (a === '--service') service = args[++i];
    else if (a === '--min-duration-ms') minDurationMs = Number(args[++i]);
    else if (a === '--credential') credentialHex = args[++i];
    else if (a === '--credential-file') credentialFile = args[++i];
    else if (a === '--params') {
      const p = JSON.parse(readFileSync(args[++i], 'utf8')) as Partial<CliParams>;
      if (p.archive) archive = p.archive;
      if (p.service) service = p.service;
      if (typeof p.minDurationMs === 'number') minDurationMs = p.minDurationMs;
      if (p.credentialHex) credentialHex = p.credentialHex;
      if (p.credentialFile) credentialFile = p.credentialFile;
    }
  }
  if (!archive || !service || !Number.isFinite(minDurationMs) || (!credentialHex && !credentialFile)) {
    process.stderr.write(
      'usage: query-cli --archive <file.lcar> --service <name> --min-duration-ms <n>\n' +
        '                (--credential <64-hex> | --credential-file <batch.cred>)\n',
    );
    process.exit(2);
  }
  return { archive, service, minDurationMs, credentialHex, credentialFile };
}

function diagReplacer(_key: string, value: unknown): unknown {
  // Diag values: zero-length stays an empty base64 string (""), while an
  // unreadable value carries readable:false and no data field at all.
  if (value && typeof value === 'object' && 'bytes' in value && 'readable' in value) {
    const v = value as { bytes: Buffer; readable: boolean };
    return v.readable ? { readable: true, dataBase64: v.bytes.toString('base64') } : { readable: false };
  }
  return value;
}

export function resultToJson(result: QueryResult): string {
  return JSON.stringify(result, diagReplacer);
}

/** Success receipt: the confirmed batch's query result. */
export function successReceipt(result: QueryResult): string {
  return JSON.stringify({ ok: true, batch: 'confirmed', ...result }, diagReplacer);
}

/** Failure receipt: explicit, and carries no rows at all. */
export function failureReceipt(err: BatchConfirmationError): string {
  return JSON.stringify({
    ok: false,
    batch: 'rejected',
    error: { code: err.code, message: err.message },
    rows: [],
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
  const credential = await loadCredential({ hex: params.credentialHex, file: params.credentialFile });
  const reader = await ArchiveReader.open(params.archive, credential);
  try {
    const result = await reader.query(params.service, params.minDurationMs);
    process.stdout.write(successReceipt(result) + '\n');
    process.stderr.write(`peakRssKiB=${currentRssKiB()}\n`);
  } catch (err) {
    if (err instanceof BatchConfirmationError) {
      // Fail closed: the client gets a receipt and not a single row.
      process.stdout.write(failureReceipt(err) + '\n');
      process.stderr.write(`batch not confirmed: ${err.message}\npeakRssKiB=${currentRssKiB()}\n`);
      process.exitCode = 3;
    } else {
      throw err;
    }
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
