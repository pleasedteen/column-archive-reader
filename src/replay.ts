/**
 * One-command reconciliation replay.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Steps:
 *   1. generate the 66k-row LCAR archive (one 224 MiB diagnostic page),
 *   2. copy it and corrupt the big diagnostic page + one service page,
 *   3. run the SAME query in two fresh, short-lived Node processes:
 *        round A against the intact archive,
 *        round B against the corrupted archive,
 *   4. reconcile the two answers row by row in original row order,
 *   5. report each round's peak RSS and the total replay wall time,
 *      failing if either peak exceeds 160 MiB or the replay exceeds 80 s.
 */
import { spawn } from 'node:child_process';
import { mkdir, readFile, rm } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { DEFAULT_OPTIONS, generateArchive } from './generator';
import { corruptArchive } from './corrupt';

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
  totalRows: number;
  skippedRows: number;
  rows: RowJson[];
  poisonedPages: { columnId: number; firstRow: number; rowCount: number; reason: string }[];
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

function runQuery(label: string, archive: string, service: string, minDurationMs: number): Promise<RunOutcome> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const child = spawn(
      process.execPath,
      [
        path.join(__dirname, 'query-cli.js'),
        '--archive',
        archive,
        '--service',
        service,
        '--min-duration-ms',
        String(minDurationMs),
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let stderr = '';
    let sampledPeak = 0;
    let poll: NodeJS.Timeout | undefined;
    const pollOnce = async (): Promise<void> => {
      const rss = await readVmRssKib(child.pid ?? -1);
      if (rss > sampledPeak) sampledPeak = rss;
    };
    poll = setInterval(() => void pollOnce(), 20);

    child.stdout.on('data', (d: Buffer) => (stdout += d.toString('utf8')));
    child.stderr.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
    child.on('error', (err) => {
      if (poll) clearInterval(poll);
      reject(err);
    });
    child.on('close', (code) => {
      if (poll) clearInterval(poll);
      const elapsedMs = Date.now() - started;
      let result: QueryJson;
      try {
        result = JSON.parse(stdout) as QueryJson;
      } catch (err) {
        reject(new Error(`${label}: cannot parse query output: ${(err as Error).message}\nstderr: ${stderr}`));
        return;
      }
      const peakLine = stderr.match(/peakRssKiB=(\d+)/);
      resolve({
        label,
        archive,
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
  const corrupt = path.join(dataDir, 'archive-corrupt.lcar');

  process.stdout.write('=== LCAR reconciliation replay ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  if (!existsSync(intact)) {
    process.stdout.write('[1/4] generating archive ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, DEFAULT_OPTIONS);
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB ` +
        `pages=${summary.pages} bigDiagRaw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `(${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/4] reusing existing archive\n');
  }

  process.stdout.write('[2/4] building corrupted copy ...\n');
  const plan = await corruptArchive(intact, corrupt);
  process.stdout.write(
    `      flipped diag page @${plan.bigDiagPageOffset} and service page @${plan.servicePageOffset}\n`,
  );

  process.stdout.write('[3/4] running identical query in two fresh processes ...\n');
  const roundA = await runQuery('A intact', intact, DEFAULT_OPTIONS.targetService, DEFAULT_OPTIONS.minDurationMs);
  const roundB = await runQuery('B corrupt', corrupt, DEFAULT_OPTIONS.targetService, DEFAULT_OPTIONS.minDurationMs);

  process.stdout.write('[4/4] reconciling rows ...\n\n');
  const failures: string[] = [];

  for (const r of [roundA, roundB]) {
    check(r.exitCode === 0, failures, `${r.label}: query exited with ${r.exitCode}`);
    const rows = r.result.rows;
    const sorted = rows.every((row, i) => i === 0 || rows[i - 1].row < row.row);
    check(sorted, failures, `${r.label}: rows are not unique and in original row order`);
  }

  const mapA = new Map(roundA.result.rows.map((r) => [r.row, r]));
  const mapB = new Map(roundB.result.rows.map((r) => [r.row, r]));
  const allRows = [...new Set([...mapA.keys(), ...mapB.keys()])].sort((a, b) => a - b);

  let bReadable = 0;
  let bUnreadable = 0;
  let classChanges = 0;
  let bHits = 0;
  let bReviews = 0;
  const sampleDiffs: string[] = [];

  process.stdout.write('row      | A class / diag        | B class / diag        | note\n');
  process.stdout.write('---------+-----------------------+-----------------------+--------------------\n');
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    if (a) check(a.diag.readable, failures, `row ${row}: intact round must have a readable diagnostic`);
    if (b) {
      if (b.diag.readable) bReadable++;
      else bUnreadable++;
      if (b.class === 'hit') bHits++;
      else bReviews++;
    }
    if (a && b && a.class !== b.class) classChanges++;

    const fmt = (x: RowJson | undefined): string => {
      if (!x) return 'absent';
      const d = x.diag.readable
        ? `ok ${x.diag.dataBase64 === '' ? '0B' : Buffer.from(x.diag.dataBase64!, 'base64').length + 'B'}`
        : 'UNREADABLE';
      return `${x.class.padEnd(6)} / ${d}`;
    };
    let note = '';
    if (a && b && a.class !== b.class) note = `class ${a.class} -> ${b.class}`;
    else if (a && !b) note = 'dropped in B';
    else if (!a && b) note = 'added in B';
    else if (b && !b.diag.readable) note = 'diagnostic poisoned';
    else if (row === 0 && b?.diag.readable && b.diag.dataBase64 === '') note = 'empty 0B readable';
    if (note) sampleDiffs.push(String(row).padStart(6) + '  ' + note);
    process.stdout.write(
      String(row).padStart(7) +
        ' | ' +
        fmt(a).padEnd(21) +
        ' | ' +
        fmt(b).padEnd(21) +
        ' | ' +
        note +
        '\n',
    );
  }

  // Empty (zero-byte) diagnostic must remain distinct from "unreadable".
  const row0A = mapA.get(0);
  const row0B = mapB.get(0);
  check(!!row0A && row0A.diag.readable && row0A.diag.dataBase64 === '', failures, 'row 0: empty diag not readable as 0 bytes in A');
  check(!!row0B && row0B.diag.readable && row0B.diag.dataBase64 === '', failures, 'row 0: empty diag confused with unreadable in B');

  // Intact round: no poisoned pages; corrupted round: the target service page
  // and the big diag page. The row-0 anchor diag page must stay healthy.
  check(roundA.result.poisonedPages.length === 0, failures, 'intact archive reported poisoned pages');
  const poisonedCols = roundB.result.poisonedPages.map((p) => p.columnId).sort();
  check(
    roundB.result.poisonedPages.length === 2 && poisonedCols[0] === 0 && poisonedCols[1] === 2,
    failures,
    `corrupted round should poison one service + one diag page, got ${JSON.stringify(roundB.result.poisonedPages)}`,
  );
  check(
    !roundB.result.poisonedPages.some((p) => p.columnId === 2 && p.firstRow === 0),
    failures,
    'row-0 anchor diagnostic page must remain readable after big-page corruption',
  );
  // Other pages stay usable: small diagnostic page rows must remain readable.
  check(bReadable > 0, failures, 'corrupted round: no readable diagnostics survived (page isolation broken)');

  // Classes are only allowed to change hit -> review (never the reverse).
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    if (a && b) check(!(a.class === 'review' && b.class === 'hit'), failures, `row ${row}: review became hit`);
  }

  const totalMs = Date.now() - replayStart;
  const peakA = Math.max(roundA.selfPeakKiB, roundA.sampledPeakKiB);
  const peakB = Math.max(roundB.selfPeakKiB, roundB.sampledPeakKiB);

  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A (intact):   rows=${roundA.result.rows.length} hits=${roundA.result.rows.filter((r) => r.class === 'hit').length} ` +
      `reviews=${roundA.result.rows.filter((r) => r.class === 'review').length} skipped=${roundA.result.skippedRows} ` +
      `query=${roundA.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `round B (corrupt):  rows=${roundB.result.rows.length} hits=${bHits} reviews=${bReviews} ` +
      `diag readable=${bReadable} unreadable=${bUnreadable} class changes=${classChanges} ` +
      `skipped=${roundB.result.skippedRows} query=${roundB.elapsedMs} ms\n`,
  );
  process.stdout.write(`B poisoned pages: ${JSON.stringify(roundB.result.poisonedPages, null, 2)}\n`);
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
  check(
    roundB.result.rows.length >= 10 && roundB.result.rows.length <= 199,
    failures,
    `corrupt round expected tens of returned rows, got ${roundB.result.rows.length}`,
  );

  if (!keep) await rm(corrupt, { force: true });

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write('\nREPLAY PASSED: row reconciliation, page isolation, RSS and time limits all OK\n');
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
