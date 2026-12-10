/**
 * One-command reconciliation replay.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Two rounds, each driven through the HTTP service (a fresh short-lived
 * server process per round, so peak RSS is independently measurable):
 *
 *   round A (intact)  - the 192 MiB diagnostic hit row comes back in full:
 *                       the client receives complete JSON and all raw bytes.
 *   round B (tail)    - only the big diag page's LAST value is corrupted. The
 *                       page CRC fails, so every hit on that page (including
 *                       the oversized one) returns "unreadable", while row 0's
 *                       empty diagnostic and all tail-page diagnostics stay
 *                       readable.
 *
 * Each round's response is validated as a byte stream against the generator's
 * deterministic dataset (base64 decoded and compared byte for byte, including
 * the 192 MiB value), without ever parsing the 256 MiB JSON string. Peak RSS is
 * measured two ways (the server reads its own VmHWM, the replay polls VmRSS)
 * and the run fails if either round exceeds 160 MiB or takes over 80 s total.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, readFile, rm } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { DEFAULT_OPTIONS, deriveDataset, generateArchive } from './generator';
import { corruptDiagTailOnly } from './corrupt';
import { validateResponse, type ValidationStats } from './validate';

const RSS_LIMIT_KIB = 160 * 1024;
const TIME_LIMIT_MS = 80_000;

interface RoundOutcome {
  label: string;
  archive: string;
  stats: ValidationStats;
  selfPeakKiB: number;
  sampledPeakKiB: number;
  elapsedMs: number;
  bytesReceived: number;
  statusCode: number;
}

function parseArgs(): { dataDir: string; keep: boolean; port: number } {
  const args = process.argv.slice(2);
  let dataDir = path.join(process.cwd(), 'lcar-data');
  let keep = false;
  let port = 0;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--data-dir') dataDir = args[++i];
    else if (args[i] === '--keep') keep = true;
    else if (args[i] === '--port') port = Number(args[++i]);
  }
  return { dataDir, keep, port };
}

async function readVmRssKib(pid: number): Promise<number> {
  try {
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const m = status.match(/^VmRSS:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

async function readVmHwmKib(pid: number): Promise<number> {
  try {
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

/** Wait until the server writes its listening line (or exits). */
function waitForReady(child: ChildProcess): Promise<void> {
  return new Promise((resolve, reject) => {
    let out = '';
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        reject(new Error('server did not become ready in time'));
      }
    }, 60_000);
    child.stdout?.on('data', (d: Buffer) => {
      out += d.toString('utf8');
      if (!settled && /listening on/.test(out)) {
        settled = true;
        clearTimeout(timer);
        resolve();
      }
    });
    child.on('error', (err) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(err);
      }
    });
    child.on('exit', (code) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`server exited early with code ${code}`));
      }
    });
  });
}

function pickPort(preferred: number): number {
  return preferred > 0 ? preferred : 20000 + Math.floor(Math.random() * 20000);
}

/**
 * Run one round: start a fresh server, fetch the query once through an HTTP
 * client, and validate the streamed response. The client deliberately does not
 * buffer the body: it feeds chunks straight into the streaming validator.
 */
async function runRound(label: string, archive: string, port: number, corrupted: boolean): Promise<RoundOutcome> {
  const ds = deriveDataset(DEFAULT_OPTIONS);
  const started = Date.now();
  const child = spawn(
    process.execPath,
    [path.join(__dirname, 'server.js'), '--archive', archive, '--port', String(port)],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  let sampledPeak = 0;
  let poll: NodeJS.Timeout | undefined;
  const pollOnce = async (): Promise<void> => {
    const rss = await readVmRssKib(child.pid ?? -1);
    if (rss > sampledPeak) sampledPeak = rss;
  };
  poll = setInterval(() => void pollOnce(), 20);

  try {
    await waitForReady(child);
    const selfPeakKiB = await readVmHwmKib(child.pid ?? -1);

    let bytesReceived = 0;
    const result = await new Promise<{ stats: ValidationStats; statusCode: number }>((resolve, reject) => {
      const req = http.get(
        {
          host: '127.0.0.1',
          port,
          path: `/query?service=${encodeURIComponent(ds.targetService)}&minDurationMs=${ds.minDurationMs}`,
          headers: { accept: 'application/json' },
        },
        (res) => {
          const statusCode = res.statusCode ?? 0;
          if (statusCode !== 200) {
            let body = '';
            res.on('data', (d: Buffer) => (body += d.toString('utf8')));
            res.on('end', () => reject(new Error(`${label}: HTTP ${statusCode}: ${body.slice(0, 300)}`)));
            return;
          }
          const source = (async function* (): AsyncGenerator<Buffer> {
            for await (const chunk of res as AsyncIterable<Buffer>) {
              bytesReceived += chunk.length;
              yield chunk;
            }
          })();
          validateResponse(source, ds, corrupted).then(
            (stats) => resolve({ stats, statusCode }),
            reject,
          );
        },
      );
      req.on('error', reject);
    });

    // Let the server record its own peak after streaming before we read it.
    await new Promise((r) => setTimeout(r, 150));
    const serverHwm = await readVmHwmKib(child.pid ?? -1);
    return {
      label,
      archive,
      stats: result.stats,
      selfPeakKiB: Math.max(selfPeakKiB, serverHwm),
      sampledPeakKiB: sampledPeak,
      elapsedMs: Date.now() - started,
      bytesReceived,
      statusCode: result.statusCode,
    };
  } finally {
    if (poll) clearInterval(poll);
    if (child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise<void>((resolve) => child.once('exit', () => resolve()));
    }
  }
}

const mib = (kib: number): string => (kib / 1024).toFixed(1) + ' MiB';

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir, keep, port } = parseArgs();
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'archive.lcar');
  const corrupt = path.join(dataDir, 'archive-corrupt.lcar');
  const ds = deriveDataset(DEFAULT_OPTIONS);

  process.stdout.write('=== LCAR reconciliation replay ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  if (!existsSync(intact)) {
    process.stdout.write('[1/4] generating archive ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, DEFAULT_OPTIONS);
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB ` +
        `pages=${summary.pages} bigDiagRaw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `oversizedRow=${summary.bigDiagPage.bigRow} (${(summary.bigDiagPage.bigRowBytes / 1024 / 1024).toFixed(1)} MiB) ` +
        `(${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/4] reusing existing archive\n');
  }

  process.stdout.write('[2/4] building corrupted copy (big diag page tail only) ...\n');
  const plan = await corruptDiagTailOnly(intact, corrupt);
  process.stdout.write(`      flipped diag page @${plan.bigDiagPageOffset} at ${plan.bigDiagTailFlipOffset}\n`);

  process.stdout.write('[3/4] replaying the query through fresh HTTP service processes ...\n');
  const roundA = await runRound('A intact', intact, pickPort(port), false);
  const roundB = await runRound('B tail-corrupt', corrupt, pickPort(port), true);

  process.stdout.write('[4/4] checking row reconciliation, isolation, RSS and time ...\n\n');
  const failures: string[] = [];
  const check = (cond: boolean, message: string): void => {
    if (!cond) failures.push(message);
  };

  for (const r of [roundA, roundB]) {
    const peak = Math.max(r.selfPeakKiB, r.sampledPeakKiB);
    check(r.statusCode === 200, `${r.label}: HTTP status ${r.statusCode}`);
    check(peak <= RSS_LIMIT_KIB, `${r.label}: peak RSS ${mib(peak)} exceeds 160 MiB`);
  }
  check(roundA.stats.returnedRows >= 10 && roundA.stats.returnedRows <= 99,
    `intact round expected tens of returned rows, got ${roundA.stats.returnedRows}`);
  check(roundA.stats.bigRowRawBytes === ds.bigHitRawBytes,
    `intact round oversized diagnostic ${roundA.stats.bigRowRawBytes} != ${ds.bigHitRawBytes}`);
  check(roundB.stats.unreadableDiags > 0, 'tail-corrupt round: no unreadable hit diagnostics');
  check(roundB.stats.readableDiags > 0, 'tail-corrupt round: no readable diagnostics survived isolation');
  check(roundA.stats.emptyDiags === 1 && roundB.stats.emptyDiags === 1,
    'zero-byte diagnostic must stay readable in both rounds');
  check(roundA.stats.poisonedPages === 0, 'intact round reported poisoned pages');
  check(roundB.stats.poisonedPages === 1, 'tail-corrupt round should report exactly one poisoned page');

  const totalMs = Date.now() - replayStart;
  check(totalMs <= TIME_LIMIT_MS, `replay took ${totalMs} ms, exceeds 80 s`);

  process.stdout.write('--- summary ---\n');
  for (const r of [roundA, roundB]) {
    process.stdout.write(
      `${r.label.padEnd(16)} rows=${r.stats.returnedRows} hits=${r.stats.hits} ` +
        `diag readable=${r.stats.readableDiags} unreadable=${r.stats.unreadableDiags} ` +
        `empty=${r.stats.emptyDiags} oversizedDiag=${(r.stats.bigRowRawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `bytesReceived=${(r.bytesReceived / 1024 / 1024).toFixed(1)} MiB ` +
        `query=${r.elapsedMs} ms\n`,
    );
    process.stdout.write(
      `                 peak RSS self=${mib(r.selfPeakKiB)} sampled=${mib(r.sampledPeakKiB)} ` +
        `(limit 160.0 MiB)\n`,
    );
  }
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);

  if (!keep) await rm(corrupt, { force: true });

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write('\nREPLAY PASSED: full oversized payload, tail-only isolation, RSS and time limits all OK\n');
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
