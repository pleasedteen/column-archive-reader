/**
 * One-command reconciliation replay over the HTTP service.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Steps:
 *   1. generate the 66k-row LCAR archive (one 224 MiB diagnostic page holding
 *      a single 200 MiB value, itself larger than the 160 MiB memory budget),
 *   2. copy it and corrupt the TAIL of the big diagnostic page + one service
 *      page (catalog untouched),
 *   3. for each round, spawn a FRESH short-lived server process, wait for
 *      /health, issue the same GET /query with a deliberately slow client
 *      (socket backpressure), then shut the server down and confirm it exits:
 *        round A against the intact archive,
 *        round B against the corrupted archive,
 *   4. reconcile the streamed JSON row by row in original row order, decoding
 *      and hashing base64 incrementally (the 200 MiB value is never resident),
 *   5. report each round's peak RSS (VmHWM self + parent VmRSS sampling) and
 *      the total wall time, failing on > 160 MiB RSS or > 80 s total.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, readFile, rm } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import {
  DEFAULT_OPTIONS,
  GIANT_DIAG_ROW,
  computeDiagSizes,
  expectedDiagSha256,
  generateArchive,
  type GenerateOptions,
} from './generator';
import { corruptArchive } from './corrupt';

const RSS_LIMIT_KIB = 160 * 1024;
const TIME_LIMIT_MS = 80_000;

/** Client pacing: read at most this many response bytes before a tiny pause. */
const SLOW_READ_BYTES = 64 * 1024;
const SLOW_PAUSE_MS = 1;

interface RowRec {
  row: number;
  cls: string;
  readable: boolean;
  length: number;
  sha256: string;
}

interface RoundResult {
  label: string;
  statusCode: number;
  totalBytes: number;
  rows: Map<number, RowRec>;
  orderedRows: number[];
  totalRows: number | null;
  skippedRows: number | null;
  poisoned: { columnId: number; firstRow: number; rowCount: number; reason: string }[];
  selfPeakKiB: number;
  sampledPeakKiB: number;
  elapsedMs: number;
  exitCode: number | null;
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

async function readProcField(pid: number, field: 'VmRSS' | 'VmHWM'): Promise<number> {
  try {
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const m = status.match(new RegExp(`^${field}:\\s+(\\d+)\\s+kB`, 'm'));
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
}

function check(condition: boolean, failures: string[], message: string): void {
  if (!condition) failures.push(message);
}

/**
 * Incremental, bounded-memory verifier for the streamed /query JSON.
 *
 * A strictly sequential, prefix-anchored state machine: every state only ever
 * inspects the START of the small `pending` tail, and fully-consumed bytes are
 * discarded immediately. It never searches backwards, so arbitrary chunk
 * boundaries (including 1-byte chunks) cannot desync it and total work is
 * linear in the response size. Each dataBase64 payload is fed through an
 * aligned base64 decoder into a streaming SHA-256: verifying a 200 MiB value
 * retains only a few pending base64 bytes plus the hash state, never the
 * decoded value as a whole.
 */
type VerifierState =
  | 'seekRow'
  | 'rowNumber'
  | 'rowClass'
  | 'diagSeek'
  | 'diagFlag'
  | 'b64Payload'
  | 'b64Stream'
  | 'totalRows'
  | 'skippedRows'
  | 'poisonEntry';

const ROW_MARK = '"row":'; // unique to row objects (digits follow immediately)
const CLASS_PREFIX = ',"class":"';
const DIAG_PREFIX = ',"diag":{"readable":';
const B64_PREFIX = ',"dataBase64":"';
const TOTAL_PREFIX = '"totalRows":';
const SKIP_PREFIX = '"skippedRows":';
const POISON_PREFIX = '{"columnId":';

class StreamingVerifier {
  private pending = '';
  private state: VerifierState = 'seekRow';
  private cur: RowRec | null = null;
  private hash = createHash('sha256');
  private decodedBytes = 0;
  private pendingB64 = '';
  private carry = { digits: '' }; // reusable scratch for readNumber
  private poisonStage = 0;
  private poisonScratchReason = '';
  private awaitingRowBrace = false;
  private poisonScratch: { columnId: number; firstRow: number; rowCount: number } = {
    columnId: 0,
    firstRow: 0,
    rowCount: 0,
  };
  readonly rows = new Map<number, RowRec>();
  readonly orderedRows: number[] = [];
  totalRows: number | null = null;
  skippedRows: number | null = null;
  poisoned: RoundResult['poisoned'] = [];

  push(chunk: Buffer): void {
    this.pending += chunk.toString('latin1');
    this.process();
  }

  /** Discard the first `n` bytes once fully consumed. */
  private drop(n: number): void {
    if (n > 0) this.pending = this.pending.slice(n);
  }

  private feedB64(text: string): void {
    this.pendingB64 += text;
    const rem = this.pendingB64.length % 4;
    const alignedLen = this.pendingB64.length - rem;
    if (alignedLen > 0) {
      const bin = Buffer.from(this.pendingB64.slice(0, alignedLen), 'base64');
      this.hash.update(bin);
      this.decodedBytes += bin.length;
      this.pendingB64 = this.pendingB64.slice(alignedLen);
    }
  }

  private finishB64Row(): void {
    if (this.pendingB64.length > 0) {
      const bin = Buffer.from(this.pendingB64, 'base64');
      this.hash.update(bin);
      this.decodedBytes += bin.length;
      this.pendingB64 = '';
    }
    if (this.cur) {
      this.cur.length = this.decodedBytes;
      this.cur.sha256 = this.hash.digest('hex');
      this.rows.set(this.cur.row, this.cur);
      this.orderedRows.push(this.cur.row);
      this.cur = null;
    }
  }

  /** Consume a literal that must sit at the pending head; null if split. */
  private takePrefix(lit: string): boolean {
    if (this.pending.startsWith(lit)) {
      this.drop(lit.length);
      return true;
    }
    return false;
  }

  /**
   * Read a non-negative integer at the pending head, robust to any chunk
   * boundary. Returns:
   *   { done: true, value }  – the number and its terminator are fully present,
   *   { done: false }        – digits (or their terminator) are still arriving.
   * Internally accumulates split digits in a local carry so the caller simply
   * retries on the next push without losing any bytes.
   */
  private readNumber(carry: { digits: string }): { done: boolean; value?: number } {
    let j = 0;
    while (j < this.pending.length && this.pending[j] >= '0' && this.pending[j] <= '9') j++;
    if (j > 0) {
      carry.digits += this.pending.slice(0, j);
      this.drop(j);
    }
    if (this.pending.length === 0) return { done: false }; // terminator pending
    if (carry.digits === '') return { done: false }; // not at a digit yet
    const value = Number(carry.digits);
    carry.digits = '';
    return { done: true, value };
  }

  /** Keep at most the longest marker-length tail while searching for a marker. */
  private trimTail(): void {
    const limit = DIAG_PREFIX.length;
    if (this.pending.length > limit) this.pending = this.pending.slice(this.pending.length - limit);
  }

  private process(): void {
    let progressed = true;
    while (progressed) {
      progressed = false;
      switch (this.state) {
        case 'seekRow': {
          // Find the earliest of any structural marker anywhere in the
          // pending buffer; everything before it is ignorable separators or
          // the rows-array opening. Markers cannot occur inside another token
          // we still need (base64 has no quotes/braces; numbers carry none),
          // so the earliest match is always the real next event.
          type Mark = { at: number; kind: VerifierState };
          const marks: Mark[] = [];
          const rowAt = this.pending.indexOf(ROW_MARK);
          if (rowAt >= 0) marks.push({ at: rowAt, kind: 'rowNumber' });
          const totalAt = this.pending.indexOf(TOTAL_PREFIX);
          if (totalAt >= 0) marks.push({ at: totalAt, kind: 'totalRows' });
          const skipAt = this.pending.indexOf(SKIP_PREFIX);
          if (skipAt >= 0) marks.push({ at: skipAt, kind: 'skippedRows' });
          const poisonAt = this.pending.indexOf(POISON_PREFIX);
          if (poisonAt >= 0) marks.push({ at: poisonAt, kind: 'poisonEntry' });
          if (marks.length === 0) {
            // Retain only a tail long enough to hold a split marker.
            this.trimTail();
            return;
          }
          marks.sort((a, b) => a.at - b.at);
          const next = marks[0];
          this.carry.digits = ''; // fresh number parse at every marker
          if (next.kind === 'poisonEntry') this.poisonStage = 0;
          this.drop(next.at);
          if (next.kind === 'rowNumber') {
            this.drop(ROW_MARK.length);
            this.cur = { row: -1, cls: '', readable: false, length: 0, sha256: '' };
          } else if (next.kind === 'totalRows') {
            this.drop(TOTAL_PREFIX.length);
          } else if (next.kind === 'skippedRows') {
            this.drop(SKIP_PREFIX.length);
          } else {
            this.drop(POISON_PREFIX.length);
          }
          this.state = next.kind;
          progressed = true;
          break;
        }
        case 'rowNumber': {
          // Read the number exactly once; after it resolves only the class
          // prefix is awaited, so later non-digit bytes must not re-enter
          // readNumber and stall the state.
          if (this.cur && this.cur.row < 0) {
            const r = this.readNumber(this.carry);
            if (!r.done) return;
            this.cur.row = r.value!;
          }
          if (!this.takePrefix(CLASS_PREFIX)) return;
          this.state = 'rowClass';
          progressed = true;
          break;
        }
        case 'rowClass': {
          const close = this.pending.indexOf('"');
          if (close < 0) return;
          if (this.cur) this.cur.cls = this.pending.slice(0, close);
          this.drop(close + 1);
          this.state = 'diagSeek';
          progressed = true;
          break;
        }
        case 'diagSeek': {
          // Skip serviceName/durationMs fields (if present) up to the diag
          // flag. Consume through the colon so the true/false literal is next.
          const at = this.pending.indexOf(DIAG_PREFIX);
          if (at < 0) {
            this.trimTail();
            return;
          }
          this.drop(at + DIAG_PREFIX.length);
          this.state = 'diagFlag';
          progressed = true;
          break;
        }
        case 'diagFlag': {
          if (this.pending.startsWith('true')) {
            if (this.cur) this.cur.readable = true;
            this.drop(4);
          } else if (this.pending.startsWith('false')) {
            if (this.cur) this.cur.readable = false;
            this.drop(5);
          } else {
            if (this.pending.length < 5) return;
            this.state = 'seekRow'; // unexpected; resync
            break;
          }
          this.state = 'b64Payload';
          progressed = true;
          break;
        }
        case 'b64Payload': {
          // After the readable flag there are exactly two legal shapes:
          //   readable true  -> ,"dataBase64":"...."  (B64_PREFIX first)
          //   readable false -> }}  (diag brace then row brace, possibly split)
          if (this.awaitingRowBrace) {
            if (!this.pending.startsWith('}')) return; // row brace still arriving
            this.drop(1);
            if (this.cur) {
              this.rows.set(this.cur.row, this.cur);
              this.orderedRows.push(this.cur.row);
              this.cur = null;
            }
            this.awaitingRowBrace = false;
            this.state = 'seekRow';
            progressed = true;
            break;
          }
          if (this.pending.startsWith('}')) {
            // Unreadable diag: consume its closing brace, then await the row's.
            this.drop(1);
            this.awaitingRowBrace = true;
            // If the row's closing brace is already buffered, fall through to
            // the awaitingRowBrace branch on the next loop iteration.
            progressed = true;
            break;
          }
          if (this.takePrefix(B64_PREFIX)) {
            this.hash = createHash('sha256');
            this.decodedBytes = 0;
            this.pendingB64 = '';
            this.state = 'b64Stream';
            progressed = true;
            break;
          }
          // Neither complete continuation yet: keep waiting (partial bytes
          // are retained at the head; both shapes start with either ',' or
          // '}', so no valid input is ever dropped here).
          return;
        }
        case 'b64Stream': {
          // base64 alphabet has no quote/brace, so the first '"}' is the close.
          const boundary = this.pending.indexOf('"}');
          if (boundary < 0) {
            // The boundary is two bytes; feed all but the final byte as
            // payload and retain that one byte in case the boundary is split.
            const keep = 1;
            const payloadLen = this.pending.length - keep;
            if (payloadLen > 0) {
              this.feedB64(this.pending.slice(0, payloadLen));
              this.drop(payloadLen);
            }
            return;
          }
          this.feedB64(this.pending.slice(0, boundary));
          this.drop(boundary + 2); // payload + '"}' (diag and row close)
          this.finishB64Row();
          this.state = 'seekRow';
          progressed = true;
          break;
        }
        case 'totalRows': {
          if (this.totalRows === null) {
            const r = this.readNumber(this.carry);
            if (!r.done) return;
            this.totalRows = r.value!;
          }
          this.state = 'seekRow';
          progressed = true;
          break;
        }
        case 'skippedRows': {
          if (this.skippedRows === null) {
            const r = this.readNumber(this.carry);
            if (!r.done) return;
            this.skippedRows = r.value!;
          }
          this.state = 'seekRow';
          progressed = true;
          break;
        }
        case 'poisonEntry': {
          // Explicit stages, separating every prefix wait from its number
          // read so a number split across chunks never re-runs a prefix check
          // that already succeeded:
          //   0 read columnId -> 1
          //   1 await firstRow prefix, then read its number -> 2
          //   2 await rowCount prefix, then read its number -> 3
          //   3 await reason prefix -> 4
          //   4 read reason body and closing brace
          switch (this.poisonStage) {
            case 0: {
              const r = this.readNumber(this.carry);
              if (!r.done) return;
              this.poisonScratch.columnId = r.value!;
              this.poisonStage = 1;
              break;
            }
            case 1: {
              if (!this.takePrefix(',"firstRow":')) return;
              const r = this.readNumber(this.carry);
              if (!r.done) {
                this.poisonStage = 10; // number in flight for firstRow
                return;
              }
              this.poisonScratch.firstRow = r.value!;
              this.poisonStage = 2;
              break;
            }
            case 10: {
              const r = this.readNumber(this.carry);
              if (!r.done) return;
              this.poisonScratch.firstRow = r.value!;
              this.poisonStage = 2;
              break;
            }
            case 2: {
              if (!this.takePrefix(',"rowCount":')) return;
              const r = this.readNumber(this.carry);
              if (!r.done) {
                this.poisonStage = 20; // number in flight for rowCount
                return;
              }
              this.poisonScratch.rowCount = r.value!;
              this.poisonStage = 3;
              break;
            }
            case 20: {
              const r = this.readNumber(this.carry);
              if (!r.done) return;
              this.poisonScratch.rowCount = r.value!;
              this.poisonStage = 3;
              break;
            }
            case 3: {
              if (!this.takePrefix(',"reason":"')) return;
              this.poisonStage = 4;
              break;
            }
            case 4: {
              const close = this.pending.indexOf('"');
              if (close < 0) return;
              const reason = this.pending.slice(0, close);
              this.drop(close + 1);
              this.poisonScratchReason = reason;
              this.poisonStage = 40; // reason captured; await entry's '}'
              break;
            }
            case 40: {
              if (!this.takePrefix('}')) return;
              this.poisoned.push({ ...this.poisonScratch, reason: this.poisonScratchReason });
              this.poisonScratchReason = '';
              this.poisonStage = 0;
              this.state = 'seekRow';
              progressed = true; // re-enter seekRow for any following entry
              break;
            }
          }
          progressed = true;
          break;
        }
      }
    }
  }

  /**
   * True once every row and all envelope/poison tokens have been consumed.
   * The state machine only returns to seekRow after a token fully completes,
   * so being in seekRow with no in-flight row, base64 or number means the
   * document ended cleanly regardless of structural tail bytes still buffered.
   */
  finish(): boolean {
    return (
      this.state === 'seekRow' &&
      this.cur === null &&
      this.pendingB64 === '' &&
      this.carry.digits === '' &&
      this.poisonStage === 0 &&
      !this.awaitingRowBrace
    );
  }
}

interface ServerHandle {
  child: ChildProcess;
  port: number;
  stop: () => Promise<void>;
}

async function startServer(archive: string): Promise<ServerHandle> {
  const port = 10_000 + Math.floor(Math.random() * 40_000);
  const child = spawn(
    process.execPath,
    [path.join(__dirname, 'server.js'), '--archive', archive, '--port', String(port)],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  child.stderr?.on('data', () => {});
  let started = false;
  const ready = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('server did not start within 15 s')), 15_000);
    const onOut = (d: Buffer): void => {
      if (d.toString('utf8').includes('listening')) {
        started = true;
        clearTimeout(timer);
        resolve();
      }
    };
    child.stdout?.on('data', onOut);
    child.on('exit', (code) => {
      clearTimeout(timer);
      if (!started) reject(new Error(`server exited early with code ${code}`));
    });
  });
  await ready;

  // Confirm /health before trusting the port.
  await new Promise<void>((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port, path: '/health', timeout: 5000 }, (res) => {
      res.resume();
      res.on('end', resolve);
    });
    req.on('timeout', () => req.destroy(new Error('health timeout')));
    req.on('error', reject);
  });

  const stop = (): Promise<void> =>
    new Promise((resolve) => {
      const timer = setTimeout(() => {
        child.kill('SIGKILL');
      }, 5000);
      child.on('exit', () => {
        clearTimeout(timer);
        resolve();
      });
      child.kill('SIGTERM');
    });

  return { child, port, stop };
}

/**
 * Issue GET /query against a running server with a deliberately slow client.
 * The socket is paused every SLOW_READ_BYTES so the server must honor
 * backpressure; the response is verified incrementally as it arrives.
 */
function slowQuery(
  port: number,
  service: string,
  minDurationMs: number,
): Promise<{ statusCode: number; totalBytes: number; verifier: StreamingVerifier }> {
  return new Promise((resolve, reject) => {
    const verifier = new StreamingVerifier();
    let totalBytes = 0;
    let sincePause = 0;
    let paused = false;
    const req = http.get(
      {
        host: '127.0.0.1',
        port,
        path: `/query?service=${encodeURIComponent(service)}&minDurationMs=${minDurationMs}`,
        headers: { connection: 'close' },
      },
      (res) => {
        const statusCode = res.statusCode ?? 0;
        res.on('data', (chunk: Buffer) => {
          totalBytes += chunk.length;
          verifier.push(chunk);
          sincePause += chunk.length;
          if (sincePause >= SLOW_READ_BYTES && !paused) {
            sincePause = 0;
            paused = true;
            res.pause();
            setTimeout(() => {
              paused = false;
              res.resume();
            }, SLOW_PAUSE_MS);
          }
        });
        res.on('end', () => {
          if (!verifier.finish()) reject(new Error('response ended in the middle of a JSON value'));
          else resolve({ statusCode, totalBytes, verifier });
        });
        res.on('error', reject);
      },
    );
    req.on('error', reject);
  });
}

async function runRound(
  label: string,
  archive: string,
  service: string,
  minDurationMs: number,
): Promise<RoundResult> {
  const started = Date.now();
  const handle = await startServer(archive);
  let sampledPeak = 0;
  const poll = setInterval(() => {
    void readProcField(handle.child.pid ?? -1, 'VmRSS').then((rss) => {
      if (rss > sampledPeak) sampledPeak = rss;
    });
  }, 20);

  let statusCode = 0;
  let totalBytes = 0;
  let verifier: StreamingVerifier | null = null;
  try {
    const out = await slowQuery(handle.port, service, minDurationMs);
    statusCode = out.statusCode;
    totalBytes = out.totalBytes;
    verifier = out.verifier;
  } finally {
    clearInterval(poll);
  }
  // Capture the server's own high-water mark while it is still alive.
  const selfPeak = await readProcField(handle.child.pid ?? -1, 'VmHWM');
  await handle.stop();

  return {
    label,
    statusCode,
    totalBytes,
    rows: verifier?.rows ?? new Map(),
    orderedRows: verifier?.orderedRows ?? [],
    totalRows: verifier?.totalRows ?? null,
    skippedRows: verifier?.skippedRows ?? null,
    poisoned: verifier?.poisoned ?? [],
    selfPeakKiB: selfPeak,
    sampledPeakKiB: sampledPeak,
    elapsedMs: Date.now() - started,
    exitCode: handle.child.exitCode,
  };
}

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir, keep } = parseArgs();
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'archive.lcar');
  const corrupt = path.join(dataDir, 'archive-corrupt.lcar');
  const opts: GenerateOptions = DEFAULT_OPTIONS;

  process.stdout.write('=== LCAR HTTP reconciliation replay ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  if (!existsSync(intact)) {
    process.stdout.write('[1/4] generating archive ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, opts);
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB ` +
        `pages=${summary.pages} bigDiagRaw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `giantRow=${GIANT_DIAG_ROW} giant=${(computeDiagSizes(opts)[GIANT_DIAG_ROW] / 1024 / 1024).toFixed(1)} MiB ` +
        `(${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/4] reusing existing archive\n');
  }

  process.stdout.write('[2/4] building corrupted copy (tail flip on big diag page) ...\n');
  const plan = await corruptArchive(intact, corrupt);
  process.stdout.write(
    `      flipped diag page @${plan.bigDiagPageOffset} tail and service page @${plan.servicePageOffset}\n`,
  );

  process.stdout.write('[3/4] two fresh server processes, identical query, slow client ...\n');
  const roundA = await runRound('A intact', intact, opts.targetService, opts.minDurationMs);
  const roundB = await runRound('B corrupt', corrupt, opts.targetService, opts.minDurationMs);

  process.stdout.write('[4/4] reconciling streamed rows ...\n\n');
  const failures: string[] = [];

  const expectedSizes = computeDiagSizes(opts);
  const giantExpectedSize = expectedSizes[GIANT_DIAG_ROW];
  const giantExpectedHash = await expectedDiagSha256(opts, GIANT_DIAG_ROW);

  for (const r of [roundA, roundB]) {
    check(r.statusCode === 200, failures, `${r.label}: HTTP status ${r.statusCode}, expected 200`);
    check(r.exitCode === 0, failures, `${r.label}: server exited with ${r.exitCode}, expected 0`);
    check(r.totalRows === opts.rows, failures, `${r.label}: totalRows=${r.totalRows}, expected ${opts.rows}`);
    const sorted = r.orderedRows.every((row, i) => i === 0 || r.orderedRows[i - 1] < row);
    check(sorted, failures, `${r.label}: rows are not unique and in original row order`);
  }
  // Only the intact round carries the oversized value in full; its response
  // must therefore exceed the raw giant size (base64 inflates it further).
  check(
    roundA.totalBytes > giantExpectedSize,
    failures,
    `intact round response ${roundA.totalBytes} B smaller than the ${giantExpectedSize} B giant value`,
  );

  const mapA = roundA.rows;
  const mapB = roundB.rows;
  const allRows = [...new Set([...mapA.keys(), ...mapB.keys()])].sort((a, b) => a - b);

  let bReadable = 0;
  let bUnreadable = 0;
  let bHits = 0;
  let bReviews = 0;
  let classChanges = 0;

  process.stdout.write('row      | A class / diag        | B class / diag        | note\n');
  process.stdout.write('---------+-----------------------+-----------------------+--------------------\n');
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    if (a) {
      check(a.readable, failures, `row ${row}: intact round must have a readable diagnostic`);
      check(
        a.length === expectedSizes[row],
        failures,
        `row ${row}: A decoded ${a.length} bytes, expected ${expectedSizes[row]}`,
      );
      if (a.length > 0 && a.length <= 16 * 1024) {
        // Spot-check small values against the deterministic generator output.
        const want = await expectedDiagSha256(opts, row);
        check(a.sha256 === want, failures, `row ${row}: A diag bytes do not match generator content`);
      }
    }
    if (b) {
      if (b.readable) bReadable++;
      else bUnreadable++;
      if (b.cls === 'hit') bHits++;
      else bReviews++;
      if (b.readable) {
        check(
          b.length === expectedSizes[row],
          failures,
          `row ${row}: B decoded ${b.length} bytes, expected ${expectedSizes[row]}`,
        );
      }
    }
    if (a && b && a.cls !== b.cls) classChanges++;

    const fmt = (x: RowRec | undefined): string => {
      if (!x) return 'absent';
      const d = x.readable ? `ok ${x.length}B` : 'UNREADABLE';
      return `${x.cls.padEnd(6)} / ${d}`;
    };
    let note = '';
    if (a && b && a.cls !== b.cls) note = `class ${a.cls} -> ${b.cls}`;
    else if (a && !b) note = 'dropped in B';
    else if (!a && b) note = 'added in B';
    else if (b && !b.readable) note = 'diagnostic poisoned';
    else if (row === 0 && b?.readable && b.length === 0) note = 'empty 0B readable';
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

  // The oversized single value: full content on the intact archive, and the
  // whole poisoned page (including this row) unreadable after the tail flip.
  const giantA = mapA.get(GIANT_DIAG_ROW);
  const giantB = mapB.get(GIANT_DIAG_ROW);
  check(!!giantA && giantA.readable, failures, `giant row ${GIANT_DIAG_ROW}: not readable in intact round`);
  check(
    !!giantA && giantA.length === giantExpectedSize,
    failures,
    `giant row: expected all ${giantExpectedSize} bytes, got ${giantA?.length}`,
  );
  check(
    !!giantA && giantA.sha256 === giantExpectedHash,
    failures,
    'giant row: streamed base64 decodes to different bytes than the generator wrote',
  );
  check(
    !!giantB && !giantB.readable,
    failures,
    `giant row ${GIANT_DIAG_ROW}: must be unreadable once its page tail is corrupt`,
  );

  // Empty (zero-byte) diagnostic must remain distinct from "unreadable".
  const row0A = mapA.get(0);
  const row0B = mapB.get(0);
  check(!!row0A && row0A.readable && row0A.length === 0, failures, 'row 0: empty diag not readable as 0 bytes in A');
  check(!!row0B && row0B.readable && row0B.length === 0, failures, 'row 0: empty diag confused with unreadable in B');

  // Poisoned-page bookkeeping and page-level isolation.
  check(roundA.poisoned.length === 0, failures, 'intact archive reported poisoned pages');
  const poisonedCols = roundB.poisoned.map((p) => p.columnId).sort();
  check(
    roundB.poisoned.length === 2 && poisonedCols[0] === 0 && poisonedCols[1] === 2,
    failures,
    `corrupted round should poison one service + one diag page, got ${JSON.stringify(roundB.poisoned)}`,
  );
  check(
    !roundB.poisoned.some((p) => p.columnId === 2 && p.firstRow === 0),
    failures,
    'row-0 anchor diagnostic page must remain readable after big-page corruption',
  );
  check(bReadable > 0, failures, 'corrupted round: no readable diagnostics survived (page isolation broken)');

  // Per the hit/review/skip semantics, corruption can only ADD rows to the
  // answer (rows that used to be provably excluded become undecidable) and can
  // only move a class hit -> review, never the reverse. Every intact-round row
  // must still be present in B, with its diagnostic readable iff its page is
  // healthy, and B may additionally introduce review rows.
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    if (a) check(!!b, failures, `row ${row}: intact-round row vanished after corruption`);
    if (a && b) check(!(a.cls === 'review' && b.cls === 'hit'), failures, `row ${row}: review became hit`);
  }

  check(roundA.rows.size >= 10, failures, `intact round expected at least tens of rows, got ${roundA.rows.size}`);
  check(roundB.rows.size >= 10, failures, `corrupted round expected at least tens of rows, got ${roundB.rows.size}`);

  const totalMs = Date.now() - replayStart;
  const peakA = Math.max(roundA.selfPeakKiB, roundA.sampledPeakKiB);
  const peakB = Math.max(roundB.selfPeakKiB, roundB.sampledPeakKiB);

  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A (intact):   rows=${roundA.rows.size} hits=${[...roundA.rows.values()].filter((r) => r.cls === 'hit').length} ` +
      `reviews=${[...roundA.rows.values()].filter((r) => r.cls === 'review').length} skipped=${roundA.skippedRows} ` +
      `response=${(roundA.totalBytes / 1024 / 1024).toFixed(1)} MiB round=${roundA.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `round B (corrupt):  rows=${roundB.rows.size} hits=${bHits} reviews=${bReviews} ` +
      `diag readable=${bReadable} unreadable=${bUnreadable} class changes=${classChanges} ` +
      `skipped=${roundB.skippedRows} response=${(roundB.totalBytes / 1024 / 1024).toFixed(1)} MiB round=${roundB.elapsedMs} ms\n`,
  );
  process.stdout.write(`B poisoned pages: ${JSON.stringify(roundB.poisoned, null, 2)}\n`);
  process.stdout.write(
    `peak RSS: A self=${mib(roundA.selfPeakKiB)} sampled=${mib(roundA.sampledPeakKiB)} | ` +
      `B self=${mib(roundB.selfPeakKiB)} sampled=${mib(roundB.sampledPeakKiB)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);

  check(peakA <= RSS_LIMIT_KIB, failures, `round A peak RSS ${mib(peakA)} exceeds 160 MiB`);
  check(peakB <= RSS_LIMIT_KIB, failures, `round B peak RSS ${mib(peakB)} exceeds 160 MiB`);
  check(totalMs <= TIME_LIMIT_MS, failures, `replay took ${totalMs} ms, exceeds 80 s`);

  if (!keep) await rm(corrupt, { force: true });

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write('\nREPLAY PASSED: giant value, page-tail isolation, slow-client streaming, RSS and time limits all OK\n');
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
