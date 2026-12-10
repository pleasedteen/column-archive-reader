/**
 * One-command reconciliation replay for the equal-length old-page replacement
 * fix.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Steps (all inside the 80 s budget):
 *   1. build the deterministic 66k-row scenario: a 224 MiB diagnostic page
 *      almost entirely owned by one billing@1300 hit row;
 *   2. build the replaced copy: the big diag frame is swapped for an
 *      equal-length self-consistent old page while the trusted catalog keeps
 *      the original CRC;
 *   3. start the REAL HTTP service (`dist/server.js`) twice in fresh
 *      processes — intact round A and replaced round B — and fetch
 *      /query?service=billing&minDurationMs=1300, streaming each JSON body to
 *      a file (the 308 MiB intact response is never buffered in the driver);
 *   4. verify round A row-by-row against generation digests (the giant row's
 *      complete original bytes over the JSON interface), and reconcile round
 *      B: every returned row of the catalog-mismatched page is
 *      diag.unreadable, classification and later intact pages stay correct;
 *   5. assert each service process peak RSS <= 160 MiB (polled VmRSS plus
 *      VmHWM read before shutdown and the server's own VmHWM line) and the
 *      whole command wall time <= 80 s.
 *
 * Exits non-zero with a `REPLAY FAILED` list on any assertion failure.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { mkdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';
import { buildGiantScenario, buildReplacedCopy, SCENARIO } from './scenario';

const RSS_LIMIT_KIB = 160 * 1024;
const TIME_LIMIT_MS = 80_000;
const HEALTH_TIMEOUT_MS = 15_000;
const QUERY_TIMEOUT_MS = 60_000;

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

interface CheckRowReport {
  row: number;
  class: string;
  serviceName: string | null;
  durationMs: number | null;
  readable: boolean;
  bytes: number;
  sha256: string | null;
}
interface CheckReport {
  ok: boolean;
  sortedUnique: boolean;
  rowCount: number;
  skippedRows: number;
  poisonedPages: QueryJson['poisonedPages'];
  giantOk: boolean;
  giant: { row: number; bytes: number; sha256: string | null } | null;
  comparisons: { row: number; ok: boolean; problems: string[] }[];
  rows: CheckRowReport[];
}

interface RoundOutcome {
  label: string;
  archive: string;
  outFile: string;
  exitCode: number | null;
  sampledPeakKiB: number;
  hwmKiB: number;
  stderrHwmKiB: number;
  peakKiB: number;
  queryMs: number;
  elapsedMs: number;
  stderrTail: string;
}

function parseArgs(): { dataDir: string } {
  const args = process.argv.slice(2);
  let dataDir = path.join(process.cwd(), 'lcar-data');
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--data-dir') dataDir = args[++i];
    else if (args[i] === '--keep') {
      // Artifacts are retained by default; flag accepted for compatibility.
    }
  }
  return { dataDir };
}

async function readProcStatusKib(pid: number, field: 'VmRSS' | 'VmHWM'): Promise<number> {
  try {
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const m = status.match(new RegExp(`^${field}:\\s+(\\d+)\\s+kB`, 'm'));
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

async function waitForHealth(port: number): Promise<void> {
  const deadline = Date.now() + HEALTH_TIMEOUT_MS;
  let lastErr = '';
  while (Date.now() < deadline) {
    try {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), 2000);
      const res = await fetch(`http://127.0.0.1:${port}/health`, { signal: ctrl.signal });
      clearTimeout(timer);
      if (res.ok) return;
      lastErr = `health HTTP ${res.status}`;
    } catch (err) {
      lastErr = (err as Error).message;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`server on port ${port} never became healthy: ${lastErr}`);
}

/** Spawn one HTTP service round, run the query, stream the body to `outFile`. */
function runHttpRound(label: string, archive: string, outFile: string): Promise<RoundOutcome> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const child: ChildProcess = spawn(
      process.execPath,
      [path.join(__dirname, 'server.js'), '--archive', archive, '--port', '0'],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let stderr = '';
    let port = 0;
    let settled = false;
    let sampledPeak = 0;
    const poll = setInterval(() => {
      void readProcStatusKib(child.pid ?? -1, 'VmRSS').then((rss) => {
        if (rss > sampledPeak) sampledPeak = rss;
      });
    }, 10);

    const cleanup = (): void => {
      clearInterval(poll);
    };

    child.stdout?.on('data', (d: Buffer) => {
      stdout += d.toString('utf8');
      if (!port) {
        const m = stdout.match(/listening on http:\/\/127\.0\.0\.1:(\d+)/);
        if (m) port = Number(m[1]);
      }
    });
    child.stderr?.on('data', (d: Buffer) => {
      stderr += d.toString('utf8');
    });
    child.on('error', (err) => {
      cleanup();
      if (!settled) {
        settled = true;
        reject(err);
      }
    });

    let queryElapsed = 0;
    let hwmKiB = 0;

    const finish = async (exitCode: number | null): Promise<void> => {
      if (settled) return;
      settled = true;
      cleanup();
      const hwmLine = stderr.match(/peakRssKiB=(\d+)/);
      const stderrHwm = hwmLine ? Number(hwmLine[1]) : 0;
      resolve({
        label,
        archive,
        outFile,
        exitCode,
        sampledPeakKiB: sampledPeak,
        hwmKiB,
        stderrHwmKiB: stderrHwm,
        peakKiB: Math.max(sampledPeak, hwmKiB, stderrHwm),
        queryMs: queryElapsed,
        elapsedMs: Date.now() - started,
        stderrTail: stderr.trim().slice(-300),
      });
    };

    void (async () => {
      try {
        // Wait for the listening line (the port is assigned by the OS).
        const portDeadline = Date.now() + HEALTH_TIMEOUT_MS;
        while (!port && Date.now() < portDeadline) {
          if (child.exitCode !== null) throw new Error(`server exited early: ${stderr.slice(-500)}`);
          await new Promise((r) => setTimeout(r, 20));
        }
        if (!port) throw new Error('server did not report a listening port');
        await waitForHealth(port);

        const qStart = Date.now();
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), QUERY_TIMEOUT_MS);
        const url =
          `http://127.0.0.1:${port}/query?service=${encodeURIComponent(SCENARIO.targetService)}` +
          `&minDurationMs=${SCENARIO.minDurationMs}`;
        const res = await fetch(url, { signal: ctrl.signal });
        clearTimeout(timer);
        if (!res.ok || !res.body) throw new Error(`query HTTP ${res.status}`);
        await pipeline(Readable.fromWeb(res.body as Parameters<typeof Readable.fromWeb>[0]), createWriteStream(outFile));
        queryElapsed = Date.now() - qStart;

        // Exact lifetime peak via VmHWM while the process is still alive.
        await new Promise((r) => setTimeout(r, 50));
        hwmKiB = await readProcStatusKib(child.pid ?? -1, 'VmHWM');
        child.kill('SIGTERM');
        const exitCode = await new Promise<number | null>((resClose) => {
          const t = setTimeout(() => {
            child.kill('SIGKILL');
            resClose(child.exitCode);
          }, 4000);
          child.once('close', (code) => {
            clearTimeout(t);
            resClose(code);
          });
        });
        await finish(exitCode);
      } catch (err) {
        cleanup();
        child.kill('SIGKILL');
        if (!settled) {
          settled = true;
          reject(new Error(`${label}: ${(err as Error).message}\nstderr: ${stderr.slice(-800)}`));
        }
      }
    })();
  });
}

/** Run the response-check helper and parse its report. */
function runChecker(responseFile: string, metaFile: string): Promise<CheckReport> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(__dirname, 'response-check.js'), responseFile, metaFile], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d: Buffer) => (stdout += d.toString('utf8')));
    child.stderr.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
    child.on('error', reject);
    child.on('close', (code) => {
      try {
        const report = JSON.parse(stdout) as CheckReport;
        // The checker exits 1 when comparisons fail; still return the report so
        // the replay can list every mismatch.
        resolve(report);
        if (code !== 0 && !report.ok) return;
        if (code !== 0) reject(new Error(`response-check exited ${code}: ${stderr.slice(-500)}`));
      } catch (err) {
        reject(new Error(`cannot parse response-check output: ${(err as Error).message}\nstderr: ${stderr}\nstdout head: ${stdout.slice(0, 500)}`));
      }
    });
  });
}

function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
}

function check(condition: boolean, failures: string[], message: string): void {
  if (!condition) failures.push(message);
}

function formatBytes(n: number): string {
  if (n === 0) return '0B';
  if (n < 1024) return `${n}B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)}KiB`;
  return `${(n / 1024 / 1024).toFixed(2)}MiB`;
}

function diagSummary(row: RowJson | CheckRowReport | undefined, fromChecker: boolean): string {
  if (!row) return 'absent';
  if (fromChecker) {
    const r = row as CheckRowReport;
    return r.readable ? `ok ${formatBytes(r.bytes)}` : 'UNREADABLE';
  }
  const r = row as RowJson;
  if (!r.diag.readable) return 'UNREADABLE';
  const b64 = r.diag.dataBase64 ?? '';
  if (b64 === '') return 'ok 0B';
  return `ok ${formatBytes(Buffer.from(b64, 'base64').length)}`;
}

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir } = parseArgs();
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'scenario.lcar');
  const replaced = path.join(dataDir, 'scenario-replaced.lcar');
  const metaFile = path.join(dataDir, 'scenario.scenario-meta.json');
  const roundAFile = path.join(dataDir, 'round-A-intact.json');
  const roundBFile = path.join(dataDir, 'round-B-replaced.json');

  process.stdout.write('=== LCAR replacement-page reconciliation replay ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);
  process.stdout.write(
    `scenario: rows=${SCENARIO.rows} service=${SCENARIO.targetService} minDurationMs=${SCENARIO.minDurationMs} ` +
      `bigPage=${SCENARIO.bigRawBytes / 1024 / 1024}MiB (rows ${SCENARIO.bigFirstRow}..${SCENARIO.bigFirstRow + SCENARIO.bigRowCount - 1}), ` +
      `giantRow=${SCENARIO.giantRow}\n\n`,
  );

  process.stdout.write('[1/5] building giant-row scenario archive ...\n');
  const tBuild = Date.now();
  const summary = await buildGiantScenario(intact);
  process.stdout.write(
    `      ${path.basename(intact)} hitRows=${summary.hitRows.length} giantBytes=${(summary.giantBytes / 1024 / 1024).toFixed(1)}MiB ` +
      `giantSha=${summary.giantSha256.slice(0, 16)} (${Date.now() - tBuild} ms)\n`,
  );

  process.stdout.write('[2/5] building equal-length old-page replacement copy ...\n');
  const tRepl = Date.now();
  const plan = await buildReplacedCopy(intact, replaced);
  process.stdout.write(
    `      ${path.basename(replaced)} bigFrame @${plan.pageOffset} len=${plan.pageLength} ` +
      `catalogCrc=0x${plan.catalogCrc32.toString(16)} replacementCrc=0x${plan.replacementCrc32.toString(16)} ` +
      `(${Date.now() - tRepl} ms)\n\n`,
  );

  process.stdout.write('[3/5] round A: HTTP service over the intact archive ...\n');
  const roundA = await runHttpRound('A intact', intact, roundAFile);
  process.stdout.write(
    `      exit=${roundA.exitCode} query=${roundA.queryMs}ms peakRSS=${mib(roundA.peakKiB)} ` +
      `(sampled=${mib(roundA.sampledPeakKiB)} hwm=${mib(roundA.hwmKiB)} stderr=${mib(roundA.stderrHwmKiB)})\n`,
  );

  process.stdout.write('[4/5] round B: HTTP service over the replaced archive ...\n');
  const roundB = await runHttpRound('B replaced', replaced, roundBFile);
  process.stdout.write(
    `      exit=${roundB.exitCode} query=${roundB.queryMs}ms peakRSS=${mib(roundB.peakKiB)} ` +
      `(sampled=${mib(roundB.sampledPeakKiB)} hwm=${mib(roundB.hwmKiB)} stderr=${mib(roundB.stderrHwmKiB)})\n\n`,
  );

  process.stdout.write('[5/5] reconciling JSON responses ...\n\n');
  const failures: string[] = [];

  check(roundA.exitCode === 0, failures, `round A server exited with ${roundA.exitCode}: ${roundA.stderrTail}`);
  check(roundB.exitCode === 0, failures, `round B server exited with ${roundB.exitCode}: ${roundB.stderrTail}`);
  check(roundA.peakKiB <= RSS_LIMIT_KIB, failures, `round A peak RSS ${mib(roundA.peakKiB)} exceeds 160 MiB`);
  check(roundB.peakKiB <= RSS_LIMIT_KIB, failures, `round B peak RSS ${mib(roundB.peakKiB)} exceeds 160 MiB`);

  // Round A: full row-by-row digest verification through the JSON interface.
  const reportA = await runChecker(roundAFile, metaFile);
  check(reportA.ok, failures, `round A content verification failed: ${JSON.stringify(reportA.comparisons.filter((c) => !c.ok))}`);
  check(reportA.giantOk, failures, 'round A giant row did not return the complete original bytes (SHA-256)');
  check(
    reportA.rowCount >= 10 && reportA.rowCount <= 199,
    failures,
    `intact round expected dozens of returned rows, got ${reportA.rowCount}`,
  );
  check(reportA.sortedUnique, failures, 'round A rows are not unique and in original row order');

  // Round B: parse the small response directly.
  const queryB = JSON.parse(await readFile(roundBFile, 'utf8')) as QueryJson;
  const mapA = new Map(reportA.rows.map((r) => [r.row, r]));
  const mapB = new Map(queryB.rows.map((r) => [r.row, r]));
  const allRows = [...new Set([...mapA.keys(), ...mapB.keys()])].sort((a, b) => a - b);

  const bigStart = SCENARIO.bigFirstRow;
  const bigEnd = SCENARIO.bigFirstRow + SCENARIO.bigRowCount - 1;
  let bBigUnreadable = 0;
  let bOtherReadable = 0;
  let bClassChanges = 0;
  const bReadableRows: number[] = [];

  process.stdout.write('row      | A intact (JSON)       | B replaced (JSON)     | note\n');
  process.stdout.write('---------+-----------------------+-----------------------+--------------------\n');
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    if (a && b && a.class !== b.class) bClassChanges++;

    let note = '';
    if (a && !b) note = 'dropped in B';
    else if (!a && b) note = 'added in B';
    else if (b) {
      if (row >= bigStart && row <= bigEnd) {
        if (!b.diag.readable) {
          bBigUnreadable++;
          note = 'catalog/page mismatch -> diag unreadable';
        } else {
          note = 'ERROR: replaced page row still readable';
        }
      } else if (b.diag.readable) {
        bOtherReadable++;
        bReadableRows.push(row);
        if (row === 0 && b.diag.dataBase64 === '') note = 'anchor 0B readable';
        else note = 'later intact page readable';
      } else {
        note = 'ERROR: intact later page became unreadable';
      }
      if (a && b && a.class !== b.class) note += `; class ${a.class}->${b.class}`;
    }
    const aText = diagSummary(a, true).padEnd(21);
    const bText = diagSummary(b, false).padEnd(21);
    process.stdout.write(`${String(row).padStart(7)} | ${aText} | ${bText} | ${note}\n`);
  }

  // Structural reconciliation between rounds.
  check(
    reportA.rowCount === queryB.rows.length,
    failures,
    `round row counts differ: A=${reportA.rowCount} B=${queryB.rows.length}`,
  );
  check(
    allRows.length === reportA.rowCount && mapB.size === reportA.rowCount,
    failures,
    'round B returned a different row set than round A',
  );
  check(bClassChanges === 0, failures, `${bClassChanges} rows changed classification between rounds`);

  // The replaced big page: exactly one poisoned page entry covering its segment.
  const bigFaults = queryB.poisonedPages.filter(
    (p) => p.columnId === 2 && p.firstRow === SCENARIO.bigFirstRow && p.rowCount === SCENARIO.bigRowCount,
  );
  check(
    queryB.poisonedPages.length === 1 && bigFaults.length === 1,
    failures,
    `round B should report exactly the replaced big diag page, got ${JSON.stringify(queryB.poisonedPages)}`,
  );
  check(
    /CRC|catalog|mismatch|disagree/i.test(bigFaults[0]?.reason ?? ''),
    failures,
    `round B fault reason should explain catalog/page checksum disagreement: ${bigFaults[0]?.reason}`,
  );
  check(
    bBigUnreadable === reportA.rows.filter((r) => r.row >= bigStart && r.row <= bigEnd).length,
    failures,
    `not every returned row of the replaced page is unreadable (${bBigUnreadable})`,
  );
  check(
    !queryB.poisonedPages.some((p) => p.columnId === 2 && p.firstRow === 0),
    failures,
    'row-0 anchor diag page must remain healthy',
  );

  // Row 0 stays an explicit zero-byte readable value in B (distinct from unreadable).
  const row0B = mapB.get(0);
  check(!!row0B && row0B.diag.readable && row0B.diag.dataBase64 === '', failures, 'row 0: empty diag not readable as 0 bytes in B');

  // Later intact pages keep returning exact original bytes.
  for (const row of bReadableRows) {
    const meta = summary.expectedDiag[row];
    const bRow = mapB.get(row)!;
    check(!!meta, failures, `B readable row ${row} has no generation meta`);
    if (meta && bRow.diag.readable && typeof bRow.diag.dataBase64 === 'string') {
      const buf = Buffer.from(bRow.diag.dataBase64, 'base64');
      const sha = createHash('sha256').update(buf).digest('hex');
      check(buf.length === meta.bytes && sha === meta.sha256, failures, `B row ${row} later-page diagnostic content mismatch`);
    }
  }
  check(bOtherReadable >= 2, failures, `later intact pages should keep several readable rows, got ${bOtherReadable}`);

  // The replacement must never surface old bytes: big-segment B rows carry no data.
  check(
    queryB.rows.every((r) => !(r.row >= bigStart && r.row <= bigEnd) || !r.diag.readable),
    failures,
    'a replaced-page row was returned with readable diagnostic bytes',
  );

  const totalMs = Date.now() - replayStart;
  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A (intact HTTP): rows=${reportA.rowCount} giant=${reportA.giant?.bytes ?? 0}B ` +
      `giantSha=${(reportA.giant?.sha256 ?? '').slice(0, 16)} checkerOk=${reportA.ok} query=${roundA.queryMs} ms\n`,
  );
  process.stdout.write(
    `round B (replaced HTTP): rows=${queryB.rows.length} bigPageRowsUnreadable=${bBigUnreadable} ` +
      `otherReadable=${bOtherReadable} classChanges=${bClassChanges} skipped=${queryB.skippedRows} query=${roundB.queryMs} ms\n`,
  );
  process.stdout.write(`B poisoned pages: ${JSON.stringify(queryB.poisonedPages)}\n`);
  process.stdout.write(
    `peak RSS: A=${mib(roundA.peakKiB)} (sampled ${mib(roundA.sampledPeakKiB)}, VmHWM ${mib(roundA.hwmKiB)}, stderr ${mib(roundA.stderrHwmKiB)}) | ` +
      `B=${mib(roundB.peakKiB)} (sampled ${mib(roundB.sampledPeakKiB)}, VmHWM ${mib(roundB.hwmKiB)}, stderr ${mib(roundB.stderrHwmKiB)}) (limit 160.0 MiB)\n`,
  );
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);
  process.stdout.write(`artifacts: ${intact}\n           ${replaced}\n           ${roundAFile}\n           ${roundBFile}\n`);

  check(totalMs <= TIME_LIMIT_MS, failures, `replay took ${totalMs} ms, exceeds 80 s`);

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write(
    '\nREPLAY PASSED: catalog-anchored replacement rejection, full giant original via JSON, ' +
      'row classification and later pages correct, RSS and 80 s limits OK\n',
  );
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
