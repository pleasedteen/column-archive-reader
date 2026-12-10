/**
 * One-command reconciliation replay.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Steps:
 *   1. generate the 66k-row LCAR archive (one 224 MiB diagnostic page whose
 *      largest single row value is ~192 MiB),
 *   2. copy it and corrupt the big diagnostic page (the LAST byte of another
 *      row's value) plus one service page,
 *   3. run the SAME query against the HTTP service in two fresh server
 *      processes (round A intact, round B corrupt), streaming each response
 *      body — ~270 MiB in round A — to a temp file,
 *   4. reconcile the two answers row by row in original row order, verifying
 *      every readable diagnostic byte against the deterministic generation
 *      model (no 192 MiB value is ever held in memory here either),
 *   5. report each server process's start-to-exit peak RSS and the total
 *      replay wall time, failing if a peak exceeds 160 MiB or the replay
 *      exceeds 80 s.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, open, readFile, rm, writeFile } from 'node:fs/promises';
import { createWriteStream, existsSync } from 'node:fs';
import { get as httpGet } from 'node:http';
import { StringDecoder } from 'node:string_decoder';
import path from 'node:path';
import {
  DEFAULT_OPTIONS,
  DIAG_MODEL_VERSION,
  bigRowIndex,
  createDiagFill,
  diagSizeOfRow,
  fillDiagChunk,
  generateArchive,
  type DiagFill,
  type GenerateOptions,
} from './generator';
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

interface RoundOutcome {
  label: string;
  archive: string;
  jsonPath: string;
  selfPeakKiB: number;
  sampledPeakKiB: number;
  elapsedMs: number;
  exitCode: number;
}

interface DiagCheck {
  length: number;
  ok: boolean;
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

function waitClose(child: ChildProcess): Promise<number> {
  return new Promise((resolve) => child.once('close', (code) => resolve(code ?? -1)));
}

/** Wait until the server's stdout announces its (possibly ephemeral) port. */
function waitForPort(child: ChildProcess, getStdout: () => string): Promise<number> {
  return new Promise((resolve, reject) => {
    const finish = (fn: () => void): void => {
      clearInterval(timer);
      clearTimeout(timeout);
      child.removeListener('exit', onExit);
      fn();
    };
    const onExit = (code: number | null): void =>
      finish(() => reject(new Error(`server exited early with code ${code}`)));
    const timer = setInterval(() => {
      const m = getStdout().match(/listening on http:\/\/127\.0\.0\.1:(\d+)/);
      if (m) finish(() => resolve(Number(m[1])));
    }, 10);
    const timeout = setTimeout(
      () => finish(() => reject(new Error('server did not announce its port in time'))),
      20_000,
    );
    child.once('exit', onExit);
  });
}

/** GET the query endpoint and stream the (possibly ~270 MiB) body to a file. */
function httpGetToFile(
  port: number,
  service: string,
  minDurationMs: number,
  outPath: string,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const req = httpGet(
      {
        host: '127.0.0.1',
        port,
        path: `/query?service=${encodeURIComponent(service)}&minDurationMs=${minDurationMs}`,
        agent: false,
      },
      (res) => {
        if (res.statusCode !== 200) {
          let body = '';
          res.on('data', (d: Buffer) => (body += d.toString('utf8')));
          res.on('end', () => reject(new Error(`HTTP ${res.statusCode}: ${body}`)));
          return;
        }
        const ws = createWriteStream(outPath);
        res.pipe(ws);
        res.on('error', reject);
        ws.on('error', reject);
        ws.on('finish', () => resolve());
      },
    );
    req.on('error', reject);
    req.end();
  });
}

/**
 * Run one round: boot a fresh server on the archive, stream the query
 * response to `outPath`, stop the server, and report its start-to-exit peak
 * RSS (max of the parent's VmRSS sampling and the server's own VmHWM report).
 */
async function runServerRound(
  label: string,
  archive: string,
  service: string,
  minDurationMs: number,
  outPath: string,
): Promise<RoundOutcome> {
  const started = Date.now();
  const child = spawn(
    process.execPath,
    [path.join(__dirname, 'server.js'), '--archive', archive, '--port', '0'],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  let stdout = '';
  let stderr = '';
  let sampledPeak = 0;
  child.stdout.on('data', (d: Buffer) => (stdout += d.toString('utf8')));
  child.stderr.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
  const poll = setInterval(() => {
    void (async () => {
      const rss = await readVmRssKib(child.pid ?? -1);
      if (rss > sampledPeak) sampledPeak = rss;
    })();
  }, 20);

  let failure: Error | null = null;
  try {
    const port = await waitForPort(child, () => stdout);
    await httpGetToFile(port, service, minDurationMs, outPath);
  } catch (err) {
    failure = err as Error;
  } finally {
    child.kill('SIGTERM');
  }
  // Belt and braces: never let a stuck server hang the replay.
  const killTimer = setTimeout(() => child.kill('SIGKILL'), 5_000);
  const exitCode = await waitClose(child);
  clearTimeout(killTimer);
  clearInterval(poll);
  const elapsedMs = Date.now() - started;

  if (failure) {
    throw new Error(`${label}: ${failure.message}\nserver stderr: ${stderr}`);
  }
  const peakLine = stderr.match(/peakRssKiB=(\d+)/);
  return {
    label,
    archive,
    jsonPath: outPath,
    selfPeakKiB: peakLine ? Number(peakLine[1]) : 0,
    sampledPeakKiB: sampledPeak,
    elapsedMs,
    exitCode,
  };
}

/**
 * Stream-scan a query JSON file. Every dataBase64 value is decoded and
 * checked byte-by-byte against the deterministic generation model as it
 * flows past; the value itself is replaced in the parsed skeleton by a small
 * placeholder, so the ~256 MiB of base64 never occupies memory.
 */
async function verifyQueryFile(
  jsonPath: string,
  opts: GenerateOptions,
  label: string,
): Promise<{ result: QueryJson; diagInfo: Map<number, DiagCheck> }> {
  const skeletonParts: string[] = [];
  const diagInfo = new Map<number, DiagCheck>();
  const NEEDLE = '"dataBase64":"';
  const decoder = new StringDecoder('utf8');

  let text = ''; // pending text that may end with a partial needle
  let inB64 = false;
  let b64Pending = ''; // undecoded chars; the final group is held back for padding
  let curRow = -1;
  let expectedSize = 0;
  let fill: DiagFill | null = null;
  let valueOk = true;
  let decodedLen = 0;
  const scratch = Buffer.allocUnsafe(1 << 20);

  const consumeDecoded = (decoded: Buffer): void => {
    if (valueOk && fill) {
      let done = 0;
      while (done < decoded.length) {
        const take = Math.min(scratch.length, decoded.length - done);
        fillDiagChunk(fill, scratch, take);
        if (!scratch.subarray(0, take).equals(decoded.subarray(done, done + take))) {
          valueOk = false;
          fill = null;
          break;
        }
        done += take;
      }
    }
    decodedLen += decoded.length;
  };

  const startValue = (): void => {
    const sk = skeletonParts.join('');
    let lastRow = -1;
    for (const m of sk.matchAll(/"row":(\d+)/g)) lastRow = Number(m[1]);
    curRow = lastRow;
    expectedSize = curRow >= 0 ? diagSizeOfRow(curRow, opts) : -1;
    fill = curRow >= 0 ? createDiagFill(curRow, expectedSize, opts.seed) : null;
    valueOk = curRow >= 0;
    decodedLen = 0;
    b64Pending = '';
    inB64 = true;
  };

  const finishValue = (): void => {
    if (b64Pending.length > 0) {
      consumeDecoded(Buffer.from(b64Pending, 'base64'));
      b64Pending = '';
    }
    const ok = valueOk && decodedLen === expectedSize;
    diagInfo.set(curRow, { length: decodedLen, ok });
    // The skeleton already ends at the value's OPENING quote (it is part of
    // the needle), so append only the replacement chars plus closing quote.
    const literal = decodedLen === 0 ? '' : `#b64:${decodedLen}:${ok ? 'ok' : 'BAD'}`;
    skeletonParts.push(JSON.stringify(literal).slice(1));
    inB64 = false;
  };

  const processB64 = (s: string): void => {
    b64Pending += s;
    // Decode every complete 4-char group except one held-back final group
    // (padding can only appear in the very last group of the whole value).
    if (b64Pending.length > 4) {
      const decLen = Math.floor((b64Pending.length - 4) / 4) * 4;
      if (decLen > 0) {
        consumeDecoded(Buffer.from(b64Pending.slice(0, decLen), 'base64'));
        b64Pending = b64Pending.slice(decLen);
      }
    }
  };

  const fh = await open(jsonPath, 'r');
  try {
    const buf = Buffer.allocUnsafe(4 * 1024 * 1024);
    let pos = 0n;
    for (;;) {
      const { bytesRead } = await fh.read(buf, 0, buf.length, pos);
      if (bytesRead === 0) break;
      pos += BigInt(bytesRead);
      let s: string = decoder.write(buf.subarray(0, bytesRead));
      while (s.length > 0) {
        if (!inB64) {
          s = text + s;
          text = '';
          const i = s.indexOf(NEEDLE);
          if (i === -1) {
            const keep = NEEDLE.length - 1;
            if (s.length > keep) {
              skeletonParts.push(s.slice(0, s.length - keep));
              text = s.slice(s.length - keep);
            } else {
              text = s;
            }
            break;
          }
          skeletonParts.push(s.slice(0, i + NEEDLE.length));
          s = s.slice(i + NEEDLE.length);
          startValue();
        } else {
          const q = s.indexOf('"');
          if (q === -1) {
            processB64(s);
            break;
          }
          processB64(s.slice(0, q));
          finishValue();
          s = s.slice(q + 1);
        }
      }
    }
    const tail = decoder.end();
    if (inB64) throw new Error(`${label}: unterminated dataBase64 value`);
    if (tail) text += tail;
    if (text) skeletonParts.push(text);
  } finally {
    await fh.close();
  }
  return { result: JSON.parse(skeletonParts.join('')) as QueryJson, diagInfo };
}

function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
}

function check(condition: boolean, failures: string[], message: string): void {
  if (!condition) failures.push(message);
}

function modelDescriptor(opts: GenerateOptions): string {
  return JSON.stringify({
    model: DIAG_MODEL_VERSION,
    rows: opts.rows,
    seed: opts.seed,
    bigPageBytes: opts.bigPageBytes,
    targetService: opts.targetService,
    minDurationMs: opts.minDurationMs,
  });
}

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir, keep } = parseArgs();
  const opts = DEFAULT_OPTIONS;
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'archive.lcar');
  const corrupt = path.join(dataDir, 'archive-corrupt.lcar');
  const modelFile = path.join(dataDir, 'archive.model.json');
  const roundAJson = path.join(dataDir, 'round-a.json');
  const roundBJson = path.join(dataDir, 'round-b.json');

  process.stdout.write('=== LCAR reconciliation replay ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  let reuse = false;
  if (existsSync(intact) && existsSync(modelFile)) {
    try {
      reuse = (await readFile(modelFile, 'utf8')) === modelDescriptor(opts);
    } catch {
      reuse = false;
    }
  }
  if (!reuse) {
    process.stdout.write('[1/4] generating archive ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, opts);
    await writeFile(modelFile, modelDescriptor(opts));
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB ` +
        `pages=${summary.pages} bigDiagRaw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `bigRow=${summary.bigRow} bigRowBytes=${(summary.bigRowBytes / 1024 / 1024).toFixed(2)} MiB ` +
        `(${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/4] reusing existing archive (model descriptor matches)\n');
  }

  process.stdout.write('[2/4] building corrupted copy ...\n');
  const plan = await corruptArchive(intact, corrupt);
  process.stdout.write(
    `      flipped last value byte of row ${plan.victimRow} on big diag page @${plan.bigDiagPageOffset} ` +
      `(huge row ${plan.bigRow} untouched) and service page @${plan.servicePageOffset}\n`,
  );

  process.stdout.write('[3/4] running identical query against two fresh server processes ...\n');
  const roundA = await runServerRound('A intact', intact, opts.targetService, opts.minDurationMs, roundAJson);
  const roundB = await runServerRound('B corrupt', corrupt, opts.targetService, opts.minDurationMs, roundBJson);

  process.stdout.write('[4/4] verifying bytes and reconciling rows ...\n\n');
  const failures: string[] = [];
  const a = await verifyQueryFile(roundA.jsonPath, opts, 'A intact');
  const b = await verifyQueryFile(roundB.jsonPath, opts, 'B corrupt');

  const bigRow = bigRowIndex(opts);
  const bigDiagRows = Math.min(60_000, opts.rows - 1);
  const bigRowBytes = diagSizeOfRow(bigRow, opts);

  for (const r of [roundA, roundB]) {
    check(r.exitCode === 0, failures, `${r.label}: server exited with ${r.exitCode}`);
  }
  for (const [label, res] of [
    ['A intact', a.result],
    ['B corrupt', b.result],
  ] as const) {
    const rows = res.rows;
    const sorted = rows.every((row, i) => i === 0 || rows[i - 1].row < row.row);
    check(sorted, failures, `${label}: rows are not unique and in original row order`);
    check(res.totalRows === opts.rows, failures, `${label}: totalRows ${res.totalRows} != ${opts.rows}`);
    for (const row of rows) {
      if (!row.diag.readable) {
        check(
          !('dataBase64' in row.diag),
          failures,
          `${label}: row ${row.row} unreadable diag must not carry a data field`,
        );
      }
    }
  }

  // ---- Round A: every returned diagnostic is byte-exact vs the model ------
  check(a.result.poisonedPages.length === 0, failures, 'intact archive reported poisoned pages');
  for (const row of a.result.rows) {
    check(row.diag.readable, failures, `A: row ${row.row} must have a readable diagnostic`);
    const info = a.diagInfo.get(row.row);
    check(
      !!info && info.ok && info.length === diagSizeOfRow(row.row, opts),
      failures,
      `A: row ${row.row} diagnostic bytes do not match the generation model ` +
        `(got ${info ? `${info.length} bytes ok=${info.ok}` : 'nothing'})`,
    );
  }
  const bigA = a.result.rows.find((r) => r.row === bigRow);
  const bigAInfo = a.diagInfo.get(bigRow);
  check(
    !!bigA && bigA.class === 'hit' && bigA.diag.readable,
    failures,
    `A: big row ${bigRow} must be returned as a readable hit`,
  );
  check(
    !!bigAInfo && bigAInfo.ok && bigAInfo.length === bigRowBytes && bigRowBytes > 192 * 1024 * 1024,
    failures,
    `A: big row ${bigRow} must deliver its full ${bigRowBytes} bytes (>192 MiB) intact`,
  );

  // ---- Round B: page-level poisoning with page isolation ------------------
  const poisonedCols = b.result.poisonedPages.map((p) => p.columnId).sort();
  check(
    b.result.poisonedPages.length === 2 && poisonedCols[0] === 0 && poisonedCols[1] === 2,
    failures,
    `B: expected one service + one diag page poisoned, got ${JSON.stringify(b.result.poisonedPages)}`,
  );
  check(
    !b.result.poisonedPages.some((p) => p.columnId === 2 && p.firstRow === 0),
    failures,
    'B: row-0 anchor diagnostic page must remain readable after big-page corruption',
  );
  // The corruption was a single byte at the END of another row's value on the
  // big page: every returned row of that page must still lose its diagnostic.
  for (const row of b.result.rows) {
    if (row.row >= 1 && row.row <= bigDiagRows) {
      check(
        !row.diag.readable,
        failures,
        `B: row ${row.row} sits on the poisoned big page and must be unreadable`,
      );
    }
  }
  const bigB = b.result.rows.find((r) => r.row === bigRow);
  check(
    !!bigB && bigB.class === 'hit' && !bigB.diag.readable,
    failures,
    `B: big row ${bigRow} must remain a hit but with an unreadable diagnostic`,
  );
  // Other pages are unaffected: anchor row 0 and tail-page rows stay readable
  // and byte-exact, in original row order.
  const row0B = b.result.rows.find((r) => r.row === 0);
  check(
    !!row0B && row0B.diag.readable && row0B.diag.dataBase64 === '',
    failures,
    'B: row 0 empty diag confused with unreadable',
  );
  let tailReadable = 0;
  for (const row of b.result.rows) {
    if (row.row > bigDiagRows && row.diag.readable) {
      const info = b.diagInfo.get(row.row);
      check(
        !!info && info.ok && info.length === diagSizeOfRow(row.row, opts),
        failures,
        `B: tail-page row ${row.row} diagnostic bytes do not match the generation model`,
      );
      tailReadable++;
    }
  }
  check(tailReadable > 0, failures, 'B: no readable tail-page diagnostics survived (page isolation broken)');
  // Any readable row in B must be byte-exact too.
  for (const row of b.result.rows) {
    if (row.diag.readable) {
      const info = b.diagInfo.get(row.row);
      check(!!info && info.ok, failures, `B: row ${row.row} readable diagnostic failed byte check`);
    }
  }

  // ---- Cross-round reconciliation ------------------------------------------
  const mapA = new Map(a.result.rows.map((r) => [r.row, r]));
  const mapB = new Map(b.result.rows.map((r) => [r.row, r]));
  const allRows = [...new Set([...mapA.keys(), ...mapB.keys()])].sort((x, y) => x - y);

  let classChanges = 0;
  let bHits = 0;
  let bReviews = 0;
  let bReadable = 0;
  let bUnreadable = 0;

  process.stdout.write('row      | A class / diag        | B class / diag        | note\n');
  process.stdout.write('---------+-----------------------+-----------------------+--------------------\n');
  for (const row of allRows) {
    const ra = mapA.get(row);
    const rb = mapB.get(row);
    if (ra && rb && ra.class !== rb.class) classChanges++;
    if (rb) {
      if (rb.diag.readable) bReadable++;
      else bUnreadable++;
      if (rb.class === 'hit') bHits++;
      else bReviews++;
    }
    const fmt = (x: RowJson | undefined, info: Map<number, DiagCheck>): string => {
      if (!x) return 'absent';
      if (!x.diag.readable) return `${x.class.padEnd(6)} / UNREADABLE`;
      const d = info.get(x.row);
      const len = d ? d.length : 0;
      return `${x.class.padEnd(6)} / ok ${len === 0 ? '0B' : len + 'B'}`;
    };
    let note = '';
    if (ra && rb && ra.class !== rb.class) note = `class ${ra.class} -> ${rb.class}`;
    else if (ra && !rb) note = 'dropped in B';
    else if (!ra && rb) note = 'added in B';
    else if (rb && !rb.diag.readable) note = 'diagnostic poisoned';
    else if (row === 0 && rb?.diag.readable) note = 'empty 0B readable';
    if (row === bigRow) note += (note ? '; ' : '') + `huge row (${(bigRowBytes / 1024 / 1024).toFixed(2)} MiB)`;
    process.stdout.write(
      String(row).padStart(7) +
        ' | ' +
        fmt(ra, a.diagInfo).padEnd(21) +
        ' | ' +
        fmt(rb, b.diagInfo).padEnd(21) +
        ' | ' +
        note +
        '\n',
    );
  }

  const row0A = mapA.get(0);
  check(
    !!row0A && row0A.diag.readable && row0A.diag.dataBase64 === '',
    failures,
    'A: row 0 empty diag not readable as 0 bytes',
  );
  for (const row of allRows) {
    const ra = mapA.get(row);
    const rb = mapB.get(row);
    if (ra && rb) check(!(ra.class === 'review' && rb.class === 'hit'), failures, `row ${row}: review became hit`);
  }

  const totalMs = Date.now() - replayStart;
  const peakA = Math.max(roundA.selfPeakKiB, roundA.sampledPeakKiB);
  const peakB = Math.max(roundB.selfPeakKiB, roundB.sampledPeakKiB);

  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A (intact):   rows=${a.result.rows.length} hits=${a.result.rows.filter((r) => r.class === 'hit').length} ` +
      `reviews=${a.result.rows.filter((r) => r.class === 'review').length} skipped=${a.result.skippedRows} ` +
      `round=${roundA.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `round B (corrupt):  rows=${b.result.rows.length} hits=${bHits} reviews=${bReviews} ` +
      `diag readable=${bReadable} unreadable=${bUnreadable} class changes=${classChanges} ` +
      `skipped=${b.result.skippedRows} round=${roundB.elapsedMs} ms\n`,
  );
  process.stdout.write(`B poisoned pages: ${JSON.stringify(b.result.poisonedPages, null, 2)}\n`);
  process.stdout.write(
    `peak RSS (server, start-to-exit): A self=${mib(roundA.selfPeakKiB)} sampled=${mib(roundA.sampledPeakKiB)} | ` +
      `B self=${mib(roundB.selfPeakKiB)} sampled=${mib(roundB.sampledPeakKiB)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);

  check(peakA <= RSS_LIMIT_KIB, failures, `round A server peak RSS ${mib(peakA)} exceeds 160 MiB`);
  check(peakB <= RSS_LIMIT_KIB, failures, `round B server peak RSS ${mib(peakB)} exceeds 160 MiB`);
  check(totalMs <= TIME_LIMIT_MS, failures, `replay took ${totalMs} ms, exceeds 80 s`);
  check(
    a.result.rows.length >= 10 && a.result.rows.length <= 99,
    failures,
    `intact round expected tens of returned rows, got ${a.result.rows.length}`,
  );
  check(
    b.result.rows.length >= 10 && b.result.rows.length <= 199,
    failures,
    `corrupt round expected tens of returned rows, got ${b.result.rows.length}`,
  );

  if (!keep) {
    await rm(corrupt, { force: true });
    await rm(roundAJson, { force: true });
    await rm(roundBJson, { force: true });
  }

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write(
    '\nREPLAY PASSED: byte-exact retrieval, page isolation under last-byte corruption, ' +
      'RSS and time limits all OK\n',
  );
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
