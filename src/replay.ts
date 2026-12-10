/**
 * One-command reconciliation replay.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Steps:
 *   1. generate the 66k-row LCAR archive (one 224 MiB diagnostic page) and
 *      move the 32-byte batch credential into separate "ops custody",
 *   2. build a forged-page copy (big diagnostic page swapped for one with
 *      the SAME length and SAME CRC-32 but different bytes) and a
 *      catalog-tampered copy,
 *   3. run the SAME query in fresh, short-lived Node processes:
 *        round A — intact archive, correct credential        (完好轮)
 *        round B — forged-page archive, correct credential   (换页轮)
 *        round C — intact archive, FOREIGN credential        (整包被换)
 *        round D — catalog-tampered archive, correct cred    (目录无法确认)
 *   4. reconcile A and B row by row in original row order; C and D must be
 *      failure receipts carrying zero rows,
 *   5. report each round's peak RSS and the total replay wall time, failing
 *      if round A or B exceeds 160 MiB peak RSS or the replay exceeds 80 s.
 */
import { spawn } from 'node:child_process';
import { copyFile, mkdir, readFile, rm } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { DEFAULT_OPTIONS, generateArchive } from './generator';
import { forgePageSwap, tamperCatalog } from './corrupt';
import { loadCredential } from './credential';

const RSS_LIMIT_KIB = 160 * 1024;
const TIME_LIMIT_MS = 80_000;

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
  ok: boolean;
  batch: 'confirmed' | 'rejected';
  error?: { code: string; message: string };
  totalRows?: number;
  skippedRows?: number;
  rows: RowJson[];
  poisonedPages?: { columnId: number; firstRow: number; rowCount: number; reason: string }[];
}

interface RunOutcome {
  label: string;
  archive: string;
  result: QueryJson;
  selfPeakKiB: number;
  sampledPeakKiB: number;
  elapsedMs: number;
  exitCode: number;
}

function parseArgs(): { dataDir: string; keep: boolean } {
  const args = process.argv.slice(2);
  let dataDir = path.join(process.cwd(), 'lcar-data');
  let keep = false;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--data-dir') dataDir = args[++i];
    else if (args[i] === '--keep') keep = true;
  }
  return { dataDir, keep };
}

/** Read /proc/<pid>/status VmRSS (current resident set, KiB). */
async function readVmRssKib(pid: number): Promise<number> {
  try {
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const m = status.match(/^VmRSS:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

interface QuerySpec {
  label: string;
  archive: string;
  service: string;
  minDurationMs: number;
  credentialFile?: string;
  credentialHex?: string;
}

function runQuery(spec: QuerySpec): Promise<RunOutcome> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const args = [
      path.join(__dirname, 'query-cli.js'),
      '--archive',
      spec.archive,
      '--service',
      spec.service,
      '--min-duration-ms',
      String(spec.minDurationMs),
    ];
    if (spec.credentialFile) args.push('--credential-file', spec.credentialFile);
    if (spec.credentialHex) args.push('--credential', spec.credentialHex);
    const child = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    let sampledPeak = 0;
    const poll = setInterval(() => {
      void readVmRssKib(child.pid ?? -1).then((rss) => {
        if (rss > sampledPeak) sampledPeak = rss;
      });
    }, 20);

    child.stdout.on('data', (d: Buffer) => (stdout += d.toString('utf8')));
    child.stderr.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
    child.on('error', (err) => {
      clearInterval(poll);
      reject(err);
    });
    child.on('close', (code) => {
      clearInterval(poll);
      const elapsedMs = Date.now() - started;
      let result: QueryJson;
      try {
        result = JSON.parse(stdout) as QueryJson;
      } catch (err) {
        reject(new Error(`${spec.label}: cannot parse query output: ${(err as Error).message}\nstderr: ${stderr}`));
        return;
      }
      const peakLine = stderr.match(/peakRssKiB=(\d+)/);
      resolve({
        label: spec.label,
        archive: spec.archive,
        result,
        selfPeakKiB: peakLine ? Number(peakLine[1]) : 0,
        sampledPeakKiB: sampledPeak,
        elapsedMs,
        exitCode: code ?? -1,
      });
    });
  });
}

function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
}

function check(condition: boolean, failures: string[], message: string): void {
  if (!condition) failures.push(message);
}

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir, keep } = parseArgs();
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'archive.lcar');
  const forged = path.join(dataDir, 'archive-forged-page.lcar');
  const catalogTampered = path.join(dataDir, 'archive-catalog-tampered.lcar');
  // The credential lives apart from the archive package: operations' custody.
  const custodyDir = path.join(dataDir, 'ops-custody');
  const custodyCred = path.join(custodyDir, 'batch.cred');

  process.stdout.write('=== LCAR reconciliation replay (authenticated batch) ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  let credentialHex: string;
  if (!existsSync(intact) || !existsSync(custodyCred)) {
    process.stdout.write('[1/5] generating archive ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, DEFAULT_OPTIONS);
    await mkdir(custodyDir, { recursive: true });
    await copyFile(summary.credentialFile, custodyCred);
    await rm(summary.credentialFile, { force: true }); // package ships without the credential
    credentialHex = summary.credentialHex;
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB ` +
        `pages=${summary.pages} bigDiagRaw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `(${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/5] reusing existing archive\n');
    credentialHex = (await loadCredential({ file: custodyCred })).toString('hex');
  }
  const credential = await loadCredential({ file: custodyCred });
  process.stdout.write(`      batch credential (ops custody, ${credential.length} B <= 64 B): ${credentialHex}\n`);

  process.stdout.write('[2/5] building forged-page copy (same length, same CRC-32) ...\n');
  const tForge = Date.now();
  const plan = await forgePageSwap(intact, forged, credential);
  process.stdout.write(
    `      diag page rows ${plan.firstRow}..${plan.firstRow + plan.rowCount - 1} swapped; ` +
      `payload ${plan.payloadLen} bytes, CRC-32 0x${plan.originalCrc32.toString(16)} preserved (${Date.now() - tForge} ms)\n`,
  );

  process.stdout.write('[3/5] building catalog-tampered copy ...\n');
  await tamperCatalog(intact, catalogTampered, credential);

  process.stdout.write('[4/5] running identical query in four fresh processes ...\n');
  const q = { service: DEFAULT_OPTIONS.targetService, minDurationMs: DEFAULT_OPTIONS.minDurationMs };
  const roundA = await runQuery({ label: 'A intact', archive: intact, credentialFile: custodyCred, ...q });
  const roundB = await runQuery({ label: 'B forged-page', archive: forged, credentialFile: custodyCred, ...q });
  // Wholesale package swap, from the client's point of view: the package does
  // not match the credential operations kept. Foreign = deterministically
  // derived stand-in for a different batch's credential.
  const foreignHex = createHash('sha256').update('foreign-batch-credential').digest('hex');
  const roundC = await runQuery({ label: 'C package-swapped', archive: intact, credentialHex: foreignHex, ...q });
  const roundD = await runQuery({ label: 'D catalog-tampered', archive: catalogTampered, credentialFile: custodyCred, ...q });

  process.stdout.write('[5/5] reconciling rows ...\n\n');
  const failures: string[] = [];

  // ---- Structural checks on every round -----------------------------------
  for (const r of [roundA, roundB]) {
    check(r.exitCode === 0, failures, `${r.label}: query exited with ${r.exitCode}, want 0`);
    check(r.result.ok === true && r.result.batch === 'confirmed', failures, `${r.label}: batch not confirmed`);
    const rows = r.result.rows;
    const sorted = rows.every((row, i) => i === 0 || rows[i - 1].row < row.row);
    check(sorted, failures, `${r.label}: rows are not unique and in original row order`);
  }
  for (const r of [roundC, roundD]) {
    check(r.exitCode === 3, failures, `${r.label}: query exited with ${r.exitCode}, want 3 (failure receipt)`);
    check(r.result.ok === false && r.result.batch === 'rejected', failures, `${r.label}: expected a rejection receipt`);
    check(
      r.result.error?.code === 'BATCH_NOT_CONFIRMED',
      failures,
      `${r.label}: expected BATCH_NOT_CONFIRMED, got ${JSON.stringify(r.result.error)}`,
    );
    check(r.result.rows.length === 0, failures, `${r.label}: failure receipt must carry zero rows`);
  }

  // ---- Round A: intact ------------------------------------------------------
  check(roundA.result.poisonedPages?.length === 0, failures, 'intact archive reported poisoned pages');
  check(
    roundA.result.rows.every((row) => row.diag.readable),
    failures,
    'intact round must have every returned diagnostic readable',
  );

  // ---- Round B: forged page swaps exactly one segment -----------------------
  const poisonB = roundB.result.poisonedPages ?? [];
  check(
    poisonB.length === 1 &&
      poisonB[0].columnId === 2 &&
      poisonB[0].firstRow === plan.firstRow &&
      poisonB[0].rowCount === plan.rowCount &&
      /SHA-256/.test(poisonB[0].reason),
    failures,
    `forged round should poison exactly the swapped diag page via SHA-256, got ${JSON.stringify(poisonB)}`,
  );

  const mapA = new Map(roundA.result.rows.map((r) => [r.row, r]));
  const mapB = new Map(roundB.result.rows.map((r) => [r.row, r]));
  check(
    roundA.result.rows.length === roundB.result.rows.length &&
      roundA.result.rows.every((r) => mapB.has(r.row)),
    failures,
    'forged round must return exactly the same row set as the intact round',
  );
  check(
    roundA.result.skippedRows === roundB.result.skippedRows,
    failures,
    `skipped row count drifted: A=${roundA.result.skippedRows} B=${roundB.result.skippedRows}`,
  );

  const forgedFirst = plan.firstRow;
  const forgedEnd = plan.firstRow + plan.rowCount; // exclusive
  let bReadable = 0;
  let bUnreadable = 0;
  let forgedCovered = 0;

  process.stdout.write('row      | A class / diag        | B class / diag        | note\n');
  process.stdout.write('---------+-----------------------+-----------------------+------------------------------\n');
  const allRows = [...mapA.keys()].sort((a, b) => a - b);
  for (const row of allRows) {
    const a = mapA.get(row)!;
    const b = mapB.get(row);
    const inForged = row >= forgedFirst && row < forgedEnd;
    let note = '';
    if (!b) {
      note = 'DROPPED IN B';
      check(false, failures, `row ${row}: missing in forged round`);
    } else {
      if (a.class !== b.class) {
        note = `class ${a.class} -> ${b.class}`;
        check(false, failures, `row ${row}: classification changed ${a.class} -> ${b.class}`);
      }
      if (inForged) {
        forgedCovered++;
        if (b.diag.readable) {
          note = 'forged bytes leaked!';
          check(false, failures, `row ${row}: diagnostic from the forged page was served`);
        } else {
          bUnreadable++;
          note = 'diag unavailable (swapped page)';
        }
      } else if (!b.diag.readable) {
        note = 'unexpected loss';
        check(false, failures, `row ${row}: diagnostic outside the swapped page became unreadable`);
      } else {
        bReadable++;
        if (b.diag.dataBase64 !== a.diag.dataBase64) {
          note = 'diag drifted';
          check(false, failures, `row ${row}: diagnostic bytes differ from the intact round`);
        } else {
          note = row === 0 && b.diag.dataBase64 === '' ? 'empty 0B readable' : 'original diag intact';
        }
      }
    }
    const fmt = (x: RowJson | undefined): string => {
      if (!x) return 'absent';
      const d = x.diag.readable
        ? `ok ${x.diag.dataBase64 === '' ? '0B' : Buffer.from(x.diag.dataBase64!, 'base64').length + 'B'}`
        : 'UNREADABLE';
      return `${x.class.padEnd(6)} / ${d}`;
    };
    process.stdout.write(
      String(row).padStart(7) + ' | ' + fmt(a).padEnd(21) + ' | ' + fmt(b).padEnd(21) + ' | ' + note + '\n',
    );
  }

  // The swapped page covers rows firstRow..firstRow+rowCount-1; row 0's anchor
  // page and the tail page must keep their original diagnostics.
  const row0B = mapB.get(0);
  check(
    !!row0B && row0B.diag.readable && row0B.diag.dataBase64 === '',
    failures,
    'row 0: empty diag must stay readable as 0 bytes after the page swap',
  );
  check(bReadable > 0, failures, 'forged round: no readable diagnostics survived (page isolation broken)');
  check(
    forgedCovered > 0 && forgedCovered === bUnreadable,
    failures,
    'every unreadable diagnostic must be explained by the swapped page',
  );

  // ---- Resource and shape limits --------------------------------------------
  const totalMs = Date.now() - replayStart;
  const peakOf = (r: RunOutcome): number => Math.max(r.selfPeakKiB, r.sampledPeakKiB);
  const peakA = peakOf(roundA);
  const peakB = peakOf(roundB);

  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A (intact):         rows=${roundA.result.rows.length} skipped=${roundA.result.skippedRows} ` +
      `query=${roundA.elapsedMs} ms peak=${mib(peakA)}\n`,
  );
  process.stdout.write(
    `round B (forged page):    rows=${roundB.result.rows.length} diag readable=${bReadable} unavailable=${bUnreadable} ` +
      `query=${roundB.elapsedMs} ms peak=${mib(peakB)}\n`,
  );
  process.stdout.write(
    `round C (package swapped): ok=${roundC.result.ok} rows=${roundC.result.rows.length} ` +
      `exit=${roundC.exitCode} query=${roundC.elapsedMs} ms peak=${mib(peakOf(roundC))}\n`,
  );
  process.stdout.write(
    `round D (catalog edited):  ok=${roundD.result.ok} rows=${roundD.result.rows.length} ` +
      `exit=${roundD.exitCode} query=${roundD.elapsedMs} ms peak=${mib(peakOf(roundD))}\n`,
  );
  process.stdout.write(`B poisoned pages: ${JSON.stringify(roundB.result.poisonedPages)}\n`);
  process.stdout.write(
    `peak RSS: A self=${mib(roundA.selfPeakKiB)} sampled=${mib(roundA.sampledPeakKiB)} | ` +
      `B self=${mib(roundB.selfPeakKiB)} sampled=${mib(roundB.sampledPeakKiB)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);

  check(peakA <= RSS_LIMIT_KIB, failures, `round A peak RSS ${mib(peakA)} exceeds 160 MiB`);
  check(peakB <= RSS_LIMIT_KIB, failures, `round B peak RSS ${mib(peakB)} exceeds 160 MiB`);
  check(totalMs <= TIME_LIMIT_MS, failures, `replay took ${totalMs} ms, exceeds 80 s`);
  check(
    roundA.result.rows.length >= 10 && roundA.result.rows.length <= 99,
    failures,
    `intact round expected tens of returned rows, got ${roundA.result.rows.length}`,
  );

  if (!keep) {
    await rm(forged, { force: true });
    await rm(catalogTampered, { force: true });
  }

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write(
    '\nREPLAY PASSED: batch confirmation, forged-page isolation, fail-closed receipts, RSS and time limits all OK\n',
  );
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
