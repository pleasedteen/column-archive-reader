/**
 * Offline verifier for one JSON response file produced by the LCAR HTTP/CLI
 * interface. Used by `replay.ts` for the intact round, where the giant row's
 * base64 document is hundreds of MiB: this short-lived checker parses the
 * response, decodes every diagnostic and compares SHA-256 against the
 * scenario meta recorded at generation time.
 *
 * Usage: node dist/response-check.js <response.json> <scenario-meta.json>
 *
 * Emits a small JSON report on stdout and exits 1 when any comparison fails.
 */
import { readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';

interface ExpectedDiag {
  bytes: number;
  sha256: string;
}

interface ScenarioMeta {
  giantRow: number;
  giantBytes: number;
  giantSha256: string;
  hitRows: number[];
  expectedDiag: Record<string, ExpectedDiag>;
}

interface DiagJson {
  readable: boolean;
  dataBase64?: string;
}

interface RowJson {
  row: number;
  class: 'hit' | 'review';
  serviceName: string | null;
  durationMs: number | null;
  diag: DiagJson;
}

interface QueryJson {
  totalRows: number;
  skippedRows: number;
  rows: RowJson[];
  poisonedPages: unknown[];
}

export interface CheckRowReport {
  row: number;
  class: string;
  serviceName: string | null;
  durationMs: number | null;
  readable: boolean;
  bytes: number;
  sha256: string | null;
}

function sha256(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

async function main(): Promise<void> {
  const [responsePath, metaPath] = process.argv.slice(2);
  if (!responsePath || !metaPath) {
    process.stderr.write('usage: response-check <response.json> <scenario-meta.json>\n');
    process.exit(2);
  }
  const [responseRaw, metaRaw] = await Promise.all([
    readFile(responsePath, 'utf8'),
    readFile(metaPath, 'utf8'),
  ]);
  const query = JSON.parse(responseRaw) as QueryJson;
  const meta = JSON.parse(metaRaw) as ScenarioMeta;

  const rows: CheckRowReport[] = query.rows.map((r) => {
    let bytes = 0;
    let digest: string | null = null;
    if (r.diag.readable && typeof r.diag.dataBase64 === 'string') {
      const decoded = Buffer.from(r.diag.dataBase64, 'base64');
      bytes = decoded.length;
      digest = sha256(decoded);
    }
    return {
      row: r.row,
      class: r.class,
      serviceName: r.serviceName,
      durationMs: r.durationMs,
      readable: r.diag.readable,
      bytes,
      sha256: digest,
    };
  });
  const byRow = new Map(rows.map((r) => [r.row, r]));

  const comparisons: { row: number; ok: boolean; problems: string[] }[] = [];
  for (const [key, expected] of Object.entries(meta.expectedDiag)) {
    const row = Number(key);
    const got = byRow.get(row);
    const problems: string[] = [];
    if (!got) {
      problems.push('row missing from response');
    } else {
      if (!got.readable) problems.push('diagnostic marked unreadable');
      if (got.bytes !== expected.bytes) problems.push(`decoded bytes ${got.bytes} != expected ${expected.bytes}`);
      if (got.sha256 !== expected.sha256) problems.push('diagnostic SHA-256 mismatch');
      if (got.class !== 'hit') problems.push(`class ${got.class} != hit`);
    }
    comparisons.push({ row, ok: problems.length === 0, problems });
  }

  const sortedUnique = rows.every((r, i) => i === 0 || rows[i - 1].row < r.row);
  const giant = byRow.get(meta.giantRow) ?? null;
  const giantOk =
    !!giant &&
    giant.readable &&
    giant.bytes === meta.giantBytes &&
    giant.sha256 === meta.giantSha256;
  const allComparisonsOk = comparisons.every((c) => c.ok);
  const ok = allComparisonsOk && giantOk && sortedUnique && rows.length > 0;

  process.stdout.write(
    JSON.stringify(
      {
        ok,
        sortedUnique,
        rowCount: rows.length,
        skippedRows: query.skippedRows,
        poisonedPages: query.poisonedPages,
        giantOk,
        giant: giant ? { row: giant.row, bytes: giant.bytes, sha256: giant.sha256 } : null,
        comparisons,
        rows,
      },
      null,
      2,
    ) + '\n',
  );
  if (!ok) process.exit(1);
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`response-check failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
