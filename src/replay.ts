/**
 * One-command reconciliation replay for LCAR + ZIP attachments.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Phases (all inside the single 80 s budget):
 *   1. generate the 66k-row / 224 MiB-page ZIP scenario (one returned row
 *      carries a 192 MiB `trace.bin`; four extra rows exercise empty / missing
 *      / truncated-ZIP / corrupt-member statuses), reusing a matching sidecar
 *      manifest when the archive already exists;
 *   2. build the corrupted copy (one service page + the big diag page flipped,
 *      catalog untouched);
 *   3. round A ("intact pages"): fresh attachment-cli process queries
 *      `trace.bin` over the intact archive — per-row statuses, order, RSS;
 *   4. round B ("bad page"): the same fresh process against the corrupted
 *      copy — big-page rows unreadable, anchor + later tail rows still served;
 *   5. HTTP round A: start the long-running server on the intact archive,
 *      fetch the manifest, download the 192 MiB attachment through
 *      `/attachment` with SHA-256 + length verification, exercise empty /
 *      missing / truncated / corrupt rows and filter enforcement, then stop
 *      the server and read its lifetime VmHWM;
 *   6. HTTP round B: server on the corrupted copy — poisoned giant fetch
 *      returns no bytes with an unreadable status; a later intact tail row
 *      still downloads;
 *   7. reconcile and assert every result; fail non-zero on any mismatch,
 *      any peak RSS > 160 MiB (CLI processes AND both server lifetimes), or
 *      total wall time > 80 s.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, readFile, rm, stat } from 'node:fs/promises';
import { createWriteStream, existsSync } from 'node:fs';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { Transform } from 'node:stream';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import {
  DEFAULT_OPTIONS,
  FIXTURE_EXPECTATIONS,
  GIANT_ATTACHMENT_BYTES,
  GIANT_ROW,
  SCENARIO_VERSION,
  CANONICAL_ATTACHMENT,
  generateArchive,
  type SourceManifest,
} from './generator';
import { corruptArchive } from './corrupt';

const RSS_LIMIT_KIB = 160 * 1024;
const TIME_LIMIT_MS = 80_000;
const HEALTH_TIMEOUT_MS = 15_000;
const SERVER_STOP_TIMEOUT_MS = 10_000;

interface AttInfo {
  status: 'present' | 'empty' | 'missing' | 'unreadable';
  name: string;
  size?: number;
  crc32?: number;
  reason?: string;
}
interface AttRow {
  row: number;
  class: 'hit' | 'review';
  serviceName: string | null;
  durationMs: number | null;
  attachment: AttInfo;
}
interface AttJson {
  service: string;
  minDurationMs: number;
  attachment: string;
  totalRows: number;
  skippedRows: number;
  rows: AttRow[];
  poisonedPages: { columnId: number; firstRow: number; rowCount: number; reason: string }[];
}

interface CliOutcome {
  label: string;
  archive: string;
  result: AttJson;
  selfPeakKiB: number;
  sampledPeakKiB: number;
  elapsedMs: number;
  exitCode: number;
}

interface ServerHandle {
  port: number;
  sampledPeakKiB: number;
  stop: () => Promise<{ selfPeakKiB: number; sampledPeakKiB: number; exitCode: number | null; stderr: string }>;
}

function parseArgs(): { dataDir: string } {
  const args = process.argv.slice(2);
  let dataDir = path.join(process.cwd(), 'lcar-data');
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--data-dir') dataDir = args[++i];
  }
  return { dataDir };
}

function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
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

/** Run the attachment status CLI in a fresh short-lived process. */
function runAttachmentCli(label: string, archive: string): Promise<CliOutcome> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const child = spawn(
      process.execPath,
      [
        path.join(__dirname, 'attachment-cli.js'),
        '--archive',
        archive,
        '--service',
        DEFAULT_OPTIONS.targetService,
        '--min-duration-ms',
        String(DEFAULT_OPTIONS.minDurationMs),
        '--name',
        CANONICAL_ATTACHMENT,
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let stderr = '';
    let sampledPeak = 0;
    const poll = setInterval(() => void readVmRssKib(child.pid ?? -1).then((rss) => {
      if (rss > sampledPeak) sampledPeak = rss;
    }), 20);
    poll.unref?.();

    child.stdout.on('data', (d: Buffer) => (stdout += d.toString('utf8')));
    child.stderr.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
    child.on('error', (err) => {
      clearInterval(poll);
      reject(err);
    });
    child.on('close', (code) => {
      clearInterval(poll);
      const elapsedMs = Date.now() - started;
      let result: AttJson;
      try {
        result = JSON.parse(stdout) as AttJson;
      } catch (err) {
        reject(new Error(`${label}: cannot parse attachment CLI output: ${(err as Error).message}\nstderr: ${stderr}\nstdout head: ${stdout.slice(0, 500)}`));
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

async function waitForHealth(port: number, deadlineMs: number): Promise<boolean> {
  const deadline = Date.now() + deadlineMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/health`);
      if (res.ok) return true;
    } catch {
      /* server still starting */
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  return false;
}

/** Start the HTTP server on an OS-assigned port; resolve once /health answers. */
function startServer(label: string, archive: string): Promise<ServerHandle> {
  return new Promise((resolve, reject) => {
    const child: ChildProcess = spawn(
      process.execPath,
      [path.join(__dirname, 'server.js'), '--archive', archive, '--port', '0'],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let stderr = '';
    let port = 0;
    let sampledPeak = 0;
    let settled = false;
    const poll = setInterval(() => void readVmRssKib(child.pid ?? -1).then((rss) => {
      if (rss > sampledPeak) sampledPeak = rss;
    }), 20);
    poll.unref?.();

    child.stdout!.on('data', (d: Buffer) => {
      stdout += d.toString('utf8');
      const m = stdout.match(/listening on http:\/\/127\.0\.0\.1:(\d+)/);
      if (m) port = Number(m[1]);
    });
    child.stderr!.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
    child.on('error', (err) => {
      if (settled) return;
      settled = true;
      clearInterval(poll);
      reject(err);
    });
    child.on('exit', (code, signal) => {
      if (!settled) {
        settled = true;
        clearInterval(poll);
        reject(new Error(`${label}: server exited early (code=${code}, signal=${signal})\nstderr: ${stderr}`));
      }
    });

    const startedAt = Date.now();
    const readyTimer = setInterval(() => {
      if (port > 0) {
        void waitForHealth(port, Math.max(0, HEALTH_TIMEOUT_MS - (Date.now() - startedAt))).then((ok) => {
          clearInterval(readyTimer);
          if (!ok) {
            if (!settled) {
              settled = true;
              clearInterval(poll);
              reject(new Error(`${label}: server health check failed\nstderr: ${stderr}`));
            }
            return;
          }
          if (settled) return;
          settled = true;
          resolve({
            port,
            get sampledPeakKiB() {
              return sampledPeak;
            },
            stop: () =>
              new Promise((resolveStop) => {
                clearInterval(poll);
                let done = false;
                const finish = (exitCode: number | null): void => {
                  if (done) return;
                  done = true;
                  const m = stderr.match(/serverPeakRssKiB=(\d+)/);
                  resolveStop({
                    selfPeakKiB: m ? Number(m[1]) : 0,
                    sampledPeakKiB: sampledPeak,
                    exitCode,
                    stderr,
                  });
                };
                const timer = setTimeout(() => {
                  child.kill('SIGKILL');
                  finish(child.exitCode);
                }, SERVER_STOP_TIMEOUT_MS);
                timer.unref?.();
                child.once('close', (code) => {
                  clearTimeout(timer);
                  finish(code);
                });
                child.kill('SIGTERM');
              }),
          });
        });
      } else if (Date.now() - startedAt > HEALTH_TIMEOUT_MS) {
        clearInterval(readyTimer);
        if (!settled) {
          settled = true;
          clearInterval(poll);
          reject(new Error(`${label}: server did not announce a port\nstderr: ${stderr}`));
        }
      }
    }, 50);
    readyTimer.unref?.();
  });
}

async function fetchManifest(port: number, extraQuery?: Record<string, string>): Promise<{ status: number; json: AttJson | null; raw: string }> {
  const q = new URLSearchParams({
    service: DEFAULT_OPTIONS.targetService,
    minDurationMs: String(DEFAULT_OPTIONS.minDurationMs),
    name: CANONICAL_ATTACHMENT,
    ...(extraQuery ?? {}),
  });
  const res = await fetch(`http://127.0.0.1:${port}/attachments?${q.toString()}`);
  const raw = await res.text();
  let json: AttJson | null = null;
  try {
    json = JSON.parse(raw) as AttJson;
  } catch {
    /* caller reports */
  }
  return { status: res.status, json, raw };
}

async function fetchAttachmentJson(port: number, row: number, name: string): Promise<{ status: number; body: any; headers: Headers }> {
  const q = new URLSearchParams({
    service: DEFAULT_OPTIONS.targetService,
    minDurationMs: String(DEFAULT_OPTIONS.minDurationMs),
    row: String(row),
    name,
  });
  const res = await fetch(`http://127.0.0.1:${port}/attachment?${q.toString()}`);
  const text = await res.text();
  let body: any = null;
  try {
    body = JSON.parse(text);
  } catch {
    body = { rawHead: text.slice(0, 120) };
  }
  return { status: res.status, body, headers: res.headers };
}

/** Stream an attachment to a file while hashing SHA-256; bounded memory. */
async function downloadAttachment(
  port: number,
  row: number,
  name: string,
  dest: string,
): Promise<{ status: number; bytes: number; sha256: string; contentLength: string | null; crcHeader: string | null; errorText?: string }> {
  const q = new URLSearchParams({
    service: DEFAULT_OPTIONS.targetService,
    minDurationMs: String(DEFAULT_OPTIONS.minDurationMs),
    row: String(row),
    name,
  });
  const res = await fetch(`http://127.0.0.1:${port}/attachment?${q.toString()}`);
  if (!res.ok || !res.body) {
    return {
      status: res.status,
      bytes: 0,
      sha256: '',
      contentLength: res.headers.get('content-length'),
      crcHeader: res.headers.get('x-attachment-crc32'),
      errorText: await res.text(),
    };
  }
  const hash = createHash('sha256');
  const hasher = new Transform({
    transform(chunk: Buffer, _encoding: BufferEncoding, callback: (err?: Error | null, out?: Buffer) => void) {
      hash.update(chunk);
      callback(null, chunk);
    },
  });
  const out = createWriteStream(dest);
  await pipeline(Readable.fromWeb(res.body as unknown as import('node:stream/web').ReadableStream<Uint8Array>), hasher, out);
  const st = await stat(dest);
  return {
    status: res.status,
    bytes: st.size,
    sha256: hash.digest('hex'),
    contentLength: res.headers.get('content-length'),
    crcHeader: res.headers.get('x-attachment-crc32'),
  };
}

function fmtAtt(a: AttInfo | undefined): string {
  if (!a) return 'absent';
  switch (a.status) {
    case 'present': {
      const s = a.size ?? 0;
      return `ok ${s >= 1024 * 1024 ? (s / 1024 / 1024).toFixed(1) + 'MiB' : s + 'B'}`;
    }
    case 'empty':
      return 'EMPTY 0B';
    case 'missing':
      return 'missing';
    case 'unreadable':
      return 'BAD ' + (a.reason ?? '?').replace(/\s+/g, ' ').slice(0, 30);
  }
}

async function loadManifestSidecar(dataDir: string): Promise<SourceManifest | null> {
  const sidecar = path.join(dataDir, 'archive.lcar.source.json');
  if (!existsSync(sidecar)) return null;
  try {
    return JSON.parse(await readFile(sidecar, 'utf8')) as SourceManifest;
  } catch {
    return null;
  }
}

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir } = parseArgs();
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'archive.lcar');
  const corrupt = path.join(dataDir, 'archive-corrupt.lcar');
  const giantDest = path.join(dataDir, 'giant-download.tmp');

  process.stdout.write('=== LCAR + ZIP attachment reconciliation replay ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  const failures: string[] = [];
  const check = (cond: boolean, msg: string): void => checkCondition(cond, failures, msg);

  // ---- [1/6] ensure the scenario archive -----------------------------------
  let manifest = await loadManifestSidecar(dataDir);
  if (!manifest || manifest.version !== SCENARIO_VERSION || !manifest.giant || manifest.giant.size !== GIANT_ATTACHMENT_BYTES) {
    process.stdout.write('[1/6] generating ZIP scenario archive (66k rows, 224 MiB page, 192 MiB attachment) ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, DEFAULT_OPTIONS);
    manifest = summary.manifest;
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB pages=${summary.pages} ` +
        `bigPage=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB giant=${(summary.manifest.giant?.size ?? 0) / 1024 / 1024} MiB ` +
        `(${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/6] reusing existing scenario archive + source manifest\n');
  }
  check(!!manifest.giant && manifest.giant.sha256.length === 64, 'source manifest must record the giant SHA-256');
  const expectedGiantSha = manifest.giant?.sha256 ?? '';
  const expectedGiantCrc = manifest.giant?.crc32 ?? 0;

  // ---- [2/6] corrupted copy ------------------------------------------------
  process.stdout.write('[2/6] building corrupted copy (big diag page + one service page) ...\n');
  const plan = await corruptArchive(intact, corrupt);
  process.stdout.write(
    `      flipped diag page @${plan.bigDiagPageOffset} and service page @${plan.servicePageOffset}\n`,
  );

  // ---- [3/6] round A: fresh CLI against intact archive ---------------------
  process.stdout.write('[3/6] round A (intact pages): attachment status query in fresh process ...\n');
  const roundA = await runAttachmentCli('A intact', intact);
  check(roundA.exitCode === 0, `round A attachment CLI exited ${roundA.exitCode}`);
  check(!!roundA.result.rows, 'round A produced parseable attachment JSON');
  const mapA = new Map<number, AttRow>(roundA.result?.rows?.map((r) => [r.row, r]) ?? []);

  // ---- [4/6] round B: fresh CLI against corrupted copy ---------------------
  process.stdout.write('[4/6] round B (bad page): same query against corrupted copy ...\n');
  const roundB = await runAttachmentCli('B corrupt', corrupt);
  check(roundB.exitCode === 0, `round B attachment CLI exited ${roundB.exitCode}`);
  check(!!roundB.result.rows, 'round B produced parseable attachment JSON');
  const mapB = new Map<number, AttRow>(roundB.result?.rows?.map((r) => [r.row, r]) ?? []);

  for (const [label, outcome] of [['A', roundA], ['B', roundB]] as const) {
    const rows = outcome.result?.rows ?? [];
    const sorted = rows.every((row, i) => i === 0 || rows[i - 1].row < row.row);
    check(sorted, `round ${label}: attachment rows not unique/in original row order`);
    check(rows.length >= 30 && rows.length <= 200, `round ${label}: expected dozens of rows, got ${rows.length}`);
  }

  // Fixture expectations in the intact round (all LCAR pages healthy).
  for (const exp of FIXTURE_EXPECTATIONS) {
    const row = mapA.get(exp.row);
    check(!!row, `A: fixture row ${exp.row} missing from attachment result`);
    if (!row) continue;
    const a = row.attachment;
    check(a.status === exp.status, `A row ${exp.row}: expected ${exp.status}, got ${a.status} (${a.reason ?? ''})`);
    if (exp.size !== undefined) check(a.size === exp.size, `A row ${exp.row}: size ${a.size} != ${exp.size}`);
    if (exp.reasonIncludes) {
      check(new RegExp(exp.reasonIncludes, 'i').test(a.reason ?? ''), `A row ${exp.row}: reason "${a.reason}" missing /${exp.reasonIncludes}/`);
    }
  }
  const anchorA = mapA.get(0);
  check(!!anchorA && anchorA.attachment.status === 'missing', 'A row 0: zero-byte raw anchor has no trace member -> missing (not unreadable)');
  check(roundA.result.poisonedPages.length === 0, 'A: intact LCAR pages reported poisoned pages');
  const giantRowsA = roundA.result.rows.filter((r) => r.attachment.status === 'present' && r.attachment.size === GIANT_ATTACHMENT_BYTES);
  check(giantRowsA.length === 1 && giantRowsA[0].row === GIANT_ROW, `A: exactly one ${GIANT_ATTACHMENT_BYTES}-byte attachment (row ${GIANT_ROW}), got ${giantRowsA.length}`);
  const unreadableA = roundA.result.rows.filter((r) => r.attachment.status === 'unreadable').map((r) => r.row).sort((a, b) => a - b);
  check(JSON.stringify(unreadableA) === JSON.stringify([104, 105]), `A: only the two baked ZIP-damage rows are unreadable, got [${unreadableA.join(',')}]`);
  check(roundA.result.rows.every((r) => r.class === 'hit'), 'A: healthy columns classify every returned row as hit');

  // Corrupted round: page-level isolation.
  const poisonedCols = roundB.result.poisonedPages.map((p) => p.columnId).sort();
  check(
    roundB.result.poisonedPages.length === 2 && poisonedCols[0] === 0 && poisonedCols[1] === 2,
    `B: expected one service + one diag page fault, got ${JSON.stringify(roundB.result.poisonedPages)}`,
  );
  const diagFault = roundB.result.poisonedPages.find((p) => p.columnId === 2);
  check(!!diagFault && diagFault.firstRow === 1 && diagFault.rowCount === 60000, 'B: big diag page (rows 1..60000) is the poisoned diag page');
  for (const exp of FIXTURE_EXPECTATIONS) {
    const row = mapB.get(exp.row);
    check(!!row && row.attachment.status === 'unreadable', `B fixture row ${exp.row}: must be unreadable after big-page corruption`);
  }
  const anchorB = mapB.get(0);
  check(!!anchorB && anchorB.attachment.status === 'missing', 'B row 0: anchor diag page survives and stays empty-package missing');
  const bigRangeLeak = roundB.result.rows.filter((r) => r.row >= 1 && r.row <= 60000 && r.attachment.status !== 'unreadable');
  check(bigRangeLeak.length === 0, `B: ${bigRangeLeak.length} rows on the poisoned big diag page still delivered attachments`);
  const tailPresentB = roundB.result.rows.filter((r) => r.row > 60000 && r.attachment.status === 'present');
  check(tailPresentB.length >= 1, 'B: later intact tail-page rows still return readable attachments');
  // Class monotonicity across rounds: hit can only become review.
  for (const [r, a] of mapA) {
    const b = mapB.get(r);
    if (a && b) check(!(a.class === 'review' && b.class === 'hit'), `row ${r}: review became hit between rounds`);
  }

  // ---- [5/6] HTTP server round A: manifest + 192 MiB streaming ------------
  process.stdout.write('[5/6] HTTP round A: server on intact archive, manifest + 192 MiB streaming fetch ...\n');
  const serverA = await startServer('A server', intact);
  const httpA = await fetchManifest(serverA.port);
  check(httpA.status === 200 && !!httpA.json, `A HTTP /attachments status ${httpA.status}`);
  const httpMapA = new Map<number, AttRow>((httpA.json?.rows ?? []).map((r) => [r.row, r]));
  check(httpA.json?.rows.length === roundA.result.rows.length, 'A HTTP manifest row count matches CLI round');
  check(
    (httpA.json?.rows ?? []).every((row, i, arr) => i === 0 || arr[i - 1].row < row.row),
    'A HTTP manifest preserves original row order',
  );
  for (const exp of FIXTURE_EXPECTATIONS) {
    const a = httpMapA.get(exp.row)?.attachment;
    check(!!a && a.status === exp.status, `A HTTP fixture row ${exp.row}: expected ${exp.status}, got ${a?.status} (${a?.reason ?? ''})`);
  }

  // The overloaded /query?attachment= route must speak the same manifest.
  const aliasQ = new URLSearchParams({
    service: DEFAULT_OPTIONS.targetService,
    minDurationMs: String(DEFAULT_OPTIONS.minDurationMs),
    attachment: CANONICAL_ATTACHMENT,
  });
  const aliasRes = await fetch(`http://127.0.0.1:${serverA.port}/query?${aliasQ.toString()}`);
  const aliasJson = (await aliasRes.json()) as AttJson;
  check(aliasRes.ok && aliasJson.attachment === CANONICAL_ATTACHMENT && aliasJson.rows.some((r) => r.row === GIANT_ROW && r.attachment.status === 'present'),
    'A HTTP /query?attachment=name returns the attachment manifest');

  // The critical 192 MiB streamed fetch, verified by length + SHA-256.
  const giantDl = await downloadAttachment(serverA.port, GIANT_ROW, CANONICAL_ATTACHMENT, giantDest);
  check(giantDl.status === 200, `A giant download HTTP status ${giantDl.status} ${giantDl.errorText ?? ''}`);
  check(giantDl.bytes === GIANT_ATTACHMENT_BYTES, `A giant download bytes ${giantDl.bytes} != ${GIANT_ATTACHMENT_BYTES}`);
  check(giantDl.contentLength === String(GIANT_ATTACHMENT_BYTES), `A giant Content-Length ${giantDl.contentLength}`);
  check(giantDl.crcHeader === (expectedGiantCrc >>> 0).toString(16).padStart(8, '0'), 'A giant X-Attachment-CRC32 matches manifest');
  check(giantDl.sha256 === expectedGiantSha && expectedGiantSha !== '', `A giant SHA-256 mismatch: ${giantDl.sha256}`);
  process.stdout.write(
    `      giant fetch: ${mib(giantDl.bytes / 1024)} streamed, sha256=${giantDl.sha256.slice(0, 16)}... OK\n`,
  );

  // Empty member: 200 with zero bytes.
  const emptyRes = await fetch(`http://127.0.0.1:${serverA.port}/attachment?${new URLSearchParams({
    service: DEFAULT_OPTIONS.targetService, minDurationMs: String(DEFAULT_OPTIONS.minDurationMs), row: '102', name: CANONICAL_ATTACHMENT,
  })}`);
  const emptyBuf = Buffer.from(await emptyRes.arrayBuffer());
  check(emptyRes.status === 200 && Number(emptyRes.headers.get('content-length')) === 0 && emptyBuf.length === 0, 'A HTTP empty attachment delivers 200 + 0 bytes');

  // Missing name -> 404 JSON status missing, no bytes.
  const missingHttp = await fetchAttachmentJson(serverA.port, 103, CANONICAL_ATTACHMENT);
  check(missingHttp.status === 404 && missingHttp.body?.status === 'missing', `A HTTP missing attachment -> 404/missing, got ${missingHttp.status} ${JSON.stringify(missingHttp.body)}`);

  // Truncated / corrupt rows -> 409 unreadable, no member bytes.
  const truncHttp = await fetchAttachmentJson(serverA.port, 104, CANONICAL_ATTACHMENT);
  check(truncHttp.status === 409 && truncHttp.body?.status === 'unreadable' && /truncat/i.test(truncHttp.body?.error ?? ''),
    `A HTTP truncated ZIP row -> 409 unreadable, got ${truncHttp.status} ${JSON.stringify(truncHttp.body)}`);
  const corruptHttp = await fetchAttachmentJson(serverA.port, 105, CANONICAL_ATTACHMENT);
  check(corruptHttp.status === 409 && corruptHttp.body?.status === 'unreadable' && /CRC/i.test(corruptHttp.body?.error ?? ''),
    `A HTTP corrupt member row -> 409 unreadable CRC, got ${corruptHttp.status} ${JSON.stringify(corruptHttp.body)}`);

  // A normal small present row: bytes exactly match the manifest size + CRC.
  const normal = (httpA.json?.rows ?? []).find((r) => r.attachment.status === 'present' && r.row !== GIANT_ROW && (r.attachment.size ?? 0) <= 2 * 1024 * 1024);
  check(!!normal, 'A HTTP: a small present row available for byte cross-check');
  if (normal) {
    const res = await fetch(`http://127.0.0.1:${serverA.port}/attachment?${new URLSearchParams({
      service: DEFAULT_OPTIONS.targetService, minDurationMs: String(DEFAULT_OPTIONS.minDurationMs), row: String(normal.row), name: CANONICAL_ATTACHMENT,
    })}`);
    const buf = Buffer.from(await res.arrayBuffer());
    check(res.status === 200 && buf.length === normal.attachment.size, `A HTTP row ${normal.row} byte length ${buf.length} != ${normal.attachment.size}`);
    const { crc32Buffer } = await import('./crc');
    check((crc32Buffer(buf) >>> 0) === (normal.attachment.crc32 ?? -1) >>> 0, `A HTTP row ${normal.row} member CRC matches manifest`);
  }

  // Filter enforcement on the byte route.
  const forbidden = await fetch(`http://127.0.0.1:${serverA.port}/attachment?${new URLSearchParams({
    service: 'auth', minDurationMs: String(DEFAULT_OPTIONS.minDurationMs), row: String(GIANT_ROW), name: CANONICAL_ATTACHMENT,
  })}`);
  check(forbidden.status === 404, `A HTTP byte route re-applies the filter (auth vs row ${GIANT_ROW} -> 404), got ${forbidden.status}`);

  const serverAStop = await serverA.stop();
  const peakServerA = Math.max(serverAStop.selfPeakKiB, serverAStop.sampledPeakKiB);
  check(serverAStop.exitCode === 0 || serverAStop.exitCode === null, `A server stopped cleanly (code=${serverAStop.exitCode})`);

  // ---- [6/6] HTTP round B: corrupted server + later intact tail row --------
  process.stdout.write('[6/6] HTTP round B: server on corrupted copy (bad page isolation over HTTP) ...\n');
  const serverB = await startServer('B server', corrupt);
  const httpB = await fetchManifest(serverB.port);
  check(httpB.status === 200 && !!httpB.json, `B HTTP /attachments status ${httpB.status}`);
  const httpMapB = new Map<number, AttRow>((httpB.json?.rows ?? []).map((r) => [r.row, r]));
  check(httpMapB.get(GIANT_ROW)?.attachment.status === 'unreadable', 'B HTTP giant row unreadable via bad page');
  const giantBad = await fetchAttachmentJson(serverB.port, GIANT_ROW, CANONICAL_ATTACHMENT);
  check(giantBad.status === 409 && giantBad.body?.status === 'unreadable', `B HTTP poisoned giant fetch denied bytes: ${giantBad.status} ${JSON.stringify(giantBad.body)}`);
  const tailHttp = (httpB.json?.rows ?? []).filter((r) => r.row > 60000 && r.attachment.status === 'present').sort((a, b) => a.row - b.row)[0];
  check(!!tailHttp, 'B HTTP: an intact tail row exists for the follow-up fetch');
  if (tailHttp) {
    const res = await fetch(`http://127.0.0.1:${serverB.port}/attachment?${new URLSearchParams({
      service: DEFAULT_OPTIONS.targetService, minDurationMs: String(DEFAULT_OPTIONS.minDurationMs), row: String(tailHttp.row), name: CANONICAL_ATTACHMENT,
    })}`);
    const buf = Buffer.from(await res.arrayBuffer());
    check(res.status === 200 && buf.length === tailHttp.attachment.size, `B HTTP tail row ${tailHttp.row} delivered ${buf.length} bytes (expected ${tailHttp.attachment.size})`);
  }
  const serverBStop = await serverB.stop();
  const peakServerB = Math.max(serverBStop.selfPeakKiB, serverBStop.sampledPeakKiB);

  await rm(giantDest, { force: true });

  // ---- reconciliation table (original row order, one line per row) ----------
  const allRows = [...new Set([...mapA.keys(), ...mapB.keys()])].sort((a, b) => a - b);
  process.stdout.write('\nrow      | A attachment            | B attachment            | note\n');
  process.stdout.write('---------+------------------------+------------------------+--------------------\n');
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    let note = '';
    if (row === 0) note = 'empty raw anchor';
    else if (row === GIANT_ROW) note = '192 MiB streamed';
    else if (row === 102) note = 'empty member';
    else if (row === 103) note = 'name missing';
    else if (row === 104) note = 'truncated ZIP';
    else if (row === 105) note = 'member CRC corrupt';
    else if (a && b && a.attachment.status === 'present' && b.attachment.status === 'unreadable') note = 'page poisoned in B';
    else if (!a && b) note = 'added in B (service page fault -> review)';
    process.stdout.write(
      String(row).padStart(7) + ' | ' + fmtAtt(a?.attachment).padEnd(22) + ' | ' + fmtAtt(b?.attachment).padEnd(22) + ' | ' + note + '\n',
    );
  }

  // ---- summary + hard gates ------------------------------------------------
  const peakA = Math.max(roundA.selfPeakKiB, roundA.sampledPeakKiB);
  const peakB = Math.max(roundB.selfPeakKiB, roundB.sampledPeakKiB);
  const totalMs = Date.now() - replayStart;

  const countStatus = (rows: AttRow[], s: AttInfo['status']): number => rows.filter((r) => r.attachment.status === s).length;
  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A CLI (intact): rows=${roundA.result.rows.length} present=${countStatus(roundA.result.rows, 'present')} ` +
      `empty=${countStatus(roundA.result.rows, 'empty')} missing=${countStatus(roundA.result.rows, 'missing')} ` +
      `unreadable=${countStatus(roundA.result.rows, 'unreadable')} poisoned=${roundA.result.poisonedPages.length} ` +
      `process=${roundA.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `round B CLI (corrupt): rows=${roundB.result.rows.length} present=${countStatus(roundB.result.rows, 'present')} ` +
      `empty=${countStatus(roundB.result.rows, 'empty')} missing=${countStatus(roundB.result.rows, 'missing')} ` +
      `unreadable=${countStatus(roundB.result.rows, 'unreadable')} poisoned=${roundB.result.poisonedPages.length} ` +
      `process=${roundB.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `HTTP server A (intact, 192 MiB fetch): peak RSS self=${mib(serverAStop.selfPeakKiB)} sampled=${mib(serverAStop.sampledPeakKiB)} -> max ${mib(peakServerA)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(
    `HTTP server B (corrupt): peak RSS self=${mib(serverBStop.selfPeakKiB)} sampled=${mib(serverBStop.sampledPeakKiB)} -> max ${mib(peakServerB)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(
    `CLI peak RSS: A self=${mib(roundA.selfPeakKiB)} sampled=${mib(roundA.sampledPeakKiB)} max=${mib(peakA)} | ` +
      `B self=${mib(roundB.selfPeakKiB)} sampled=${mib(roundB.sampledPeakKiB)} max=${mib(peakB)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);

  check(peakA <= RSS_LIMIT_KIB, `round A CLI peak RSS ${mib(peakA)} exceeds 160 MiB`);
  check(peakB <= RSS_LIMIT_KIB, `round B CLI peak RSS ${mib(peakB)} exceeds 160 MiB`);
  check(peakServerA <= RSS_LIMIT_KIB, `server A (192 MiB attachment) peak RSS ${mib(peakServerA)} exceeds 160 MiB`);
  check(peakServerB <= RSS_LIMIT_KIB, `server B peak RSS ${mib(peakServerB)} exceeds 160 MiB`);
  check(totalMs <= TIME_LIMIT_MS, `replay took ${totalMs} ms, exceeds 80 s`);

  if (failures.length > 0) {
    process.stdout.write(`\nREPLAY FAILED (${failures.length} check(s)):\n - ` + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write('\nATTACHMENT REPLAY PASSED: four statuses, per-row ZIP isolation, page isolation, ' +
    '192 MiB HTTP stream hash, server/CLI RSS and 80 s time limit all OK\n');
}

function checkCondition(condition: boolean, failures: string[], message: string): void {
  if (!condition) failures.push(message);
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
