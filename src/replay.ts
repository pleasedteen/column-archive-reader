/**
 * One-command reconciliation replay over the long-running HTTP service.
 *
 *   npm run replay -- --data-dir <dir>
 *
 * Steps:
 *   1. generate the 66k-row LCAR archive (one 224 MiB single-row diagnostic),
 *   2. copy it and mix a same-position FOREIGN service page into the copy
 *      (catalog untouched; the page is self-consistent but its CRC no longer
 *      matches the trusted catalog entry),
 *   3. for each of the two archives, spawn a FRESH short-lived HTTP server
 *      process, run the identical query against it, terminate the server, and
 *      measure that process's peak RSS from launch to exit:
 *        round A against the intact archive,
 *        round B against the foreign-page archive,
 *   4. reconcile both streaming answers row by row in original row order,
 *      verifying the 224 MiB value byte-for-byte without holding it in memory,
 *   5. fail if either process's peak RSS exceeds 160 MiB or the whole replay
 *      exceeds 80 s.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, readFile, rm } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { DEFAULT_OPTIONS, GIANT_ROW, SCRATCH_SIZE as GENERATOR_SCRATCH, fillDiag } from './generator';
import { mixForeignServicePage } from './corrupt';
import { crc32Update, CRC_INIT } from './crc';

const RSS_LIMIT_KIB = 160 * 1024;
const TIME_LIMIT_MS = 80_000;

interface RoundStats {
  rows: number;
  hits: number;
  reviews: number;
  readable: number;
  unreadable: number;
  skippedRows: number;
  totalRows: number;
  rowNumbers: number[];
  poisonedColumnIds: number[];
  giant?: { present: boolean; readable: boolean; rawBytes: number; crcOk: boolean };
}

interface RunOutcome {
  label: string;
  archive: string;
  stats: RoundStats;
  records: { row: number; cls: string; readable: boolean; rawBytes: number }[];
  selfPeakKiB: number;
  sampledPeakKiB: number;
  elapsedMs: number;
  exitCode: number;
}

interface GiantExpectation {
  row: number;
  rawBytes: number;
  expectedCrc: number;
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

/** Incremental standard base64 decoder feeding CRC-32 without retaining bytes. */
class Base64CheckStream {
  private static DECODE: Int8Array = (() => {
    const t = new Int8Array(256).fill(-1);
    const alpha = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
    for (let i = 0; i < alpha.length; i++) t[alpha.charCodeAt(i)] = i;
    return t;
  })();
  private acc = 0;
  private bits = 0;
  private crc = CRC_INIT;
  private out = Buffer.allocUnsafe(3);
  private outLen = 0;
  bytes = 0;

  /** Feed one raw response byte (base64 alphabet or padding) directly. */
  pushByte(code: number): void {
    if (code === 61 /* '=' */) return; // padding: no further data bits
    const six = Base64CheckStream.DECODE[code];
    if (six < 0) return; // tolerate whitespace/stray separators
    this.acc = (this.acc << 6) | six;
    this.bits += 6;
    if (this.bits >= 8) {
      this.bits -= 8;
      this.out[this.outLen++] = (this.acc >> this.bits) & 0xff;
      if (this.outLen === 3) {
        this.crc = crc32Update(this.crc, this.out.subarray(0, 3));
        this.bytes += 3;
        this.outLen = 0;
      }
    }
  }

  push(text: string): void {
    for (let i = 0; i < text.length; i++) this.pushByte(text.charCodeAt(i));
  }

  finish(): { bytes: number; crc: number } {
    // Any fully formed trailing byte (1 or 2 output bytes from the tail group).
    if (this.outLen > 0) {
      this.crc = crc32Update(this.crc, this.out.subarray(0, this.outLen));
      this.bytes += this.outLen;
      this.outLen = 0;
    }
    return { bytes: this.bytes, crc: this.crc >>> 0 };
  }
}

/**
 * Streaming answer verifier. Rows are delimited while bytes arrive; only the
 * small non-base64 header of each row is buffered. The diag base64 payload is
 * decoded/checked incrementally, so the 224 MiB answer never lands in memory.
 */
class AnswerVerifier {
  readonly stats: RoundStats = {
    rows: 0,
    hits: 0,
    reviews: 0,
    readable: 0,
    unreadable: 0,
    skippedRows: -1,
    totalRows: -1,
    rowNumbers: [],
    poisonedColumnIds: [],
  };
  readonly records: { row: number; cls: string; readable: boolean; rawBytes: number }[] = [];
  // Scanner state.
  private depth = 0;
  private rowDepth = -1;
  private inString = false;
  private escaped = false;
  private stringBytes: number[] = [];
  private lastKey = '';
  private sawRowsArray = false;
  private bracketDepth = 0;
  private rowsBracketDepth = 0;
  private inDiagString = false;
  private diagEscaped = false;
  private awaitDiagValue = false;
  private headerBytes: number[] = [];
  private tailBytes: number[] = [];
  private decoder: Base64CheckStream | null = null;
  private lastRow = -1;

  constructor(
    private readonly expectGiant: { row: number; rawBytes: number; expectedCrc: number } | null,
  ) {}

  private headerText(): string {
    return Buffer.from(this.headerBytes).toString('utf8');
  }

  private tailText(): string {
    return Buffer.from(this.tailBytes).toString('utf8');
  }

  private finishRow(): void {
    const header = this.headerText();
    const rowM = header.match(/"row":(\d+)/);
    const clsM = header.match(/"class":"(\w+)"/);
    const readable = /"readable":true/.test(header);
    if (!rowM || !clsM) throw new Error(`malformed streamed row: ${header.slice(0, 120)}`);
    const row = Number(rowM[1]);
    if (row <= this.lastRow) throw new Error(`rows not in strict original order at row ${row}`);
    this.lastRow = row;
    const cls = clsM[1];
    let rawBytes = 0;
    if (readable) {
      this.stats.readable++;
      const done = this.decoder!.finish();
      rawBytes = done.bytes;
      if (row === this.expectGiant?.row) {
        if (rawBytes !== this.expectGiant.rawBytes) {
          throw new Error(`giant row delivered ${rawBytes} bytes, expected ${this.expectGiant.rawBytes}`);
        }
        if (done.crc !== this.expectGiant.expectedCrc) throw new Error('giant row CRC-32 mismatch');
        this.stats.giant = { present: true, readable: true, rawBytes, crcOk: true };
      }
    } else {
      this.stats.unreadable++;
      if (row === this.expectGiant?.row) {
        this.stats.giant = { present: true, readable: false, rawBytes: 0, crcOk: false };
      }
    }
    this.stats.rows++;
    if (cls === 'hit') this.stats.hits++;
    else this.stats.reviews++;
    this.stats.rowNumbers.push(row);
    this.records.push({ row, cls, readable, rawBytes });
    this.headerBytes = [];
    this.decoder = null;
  }

  /**
   * Scan raw response bytes directly. Every structural token and the base64
   * alphabet is ASCII, so byte values are unambiguous and no per-chunk string
   * materialization (which would OOM on the 224 MiB answer) is needed.
   *
   * A quote opens a string; the next non-whitespace char decides whether it
   * was a key (':') or a value. The `dataBase64` value is diverted into the
   * incremental decoder, so its bytes never enter any retained buffer.
   */
  push(chunk: Buffer): void {
    const QUOTE = 0x22;
    const COLON = 0x3a;
    const BACKSLASH = 0x5c;
    const OPEN_BRACE = 0x7b;
    const CLOSE_BRACE = 0x7d;
    const OPEN_BRACKET = 0x5b;
    const CLOSE_BRACKET = 0x5d;

    for (let i = 0; i < chunk.length; i++) {
      const code = chunk[i];

      // ---- Fast path: base64 payload of the current diag value -------------
      if (this.inDiagString) {
        if (this.diagEscaped) {
          this.diagEscaped = false;
          this.decoder!.pushByte(code);
        } else if (code === BACKSLASH) {
          this.diagEscaped = true;
        } else if (code === QUOTE) {
          this.inDiagString = false;
        } else {
          this.decoder!.pushByte(code);
        }
        continue;
      }

      // ---- Inside an ordinary string (key or non-diag value) ---------------
      if (this.inString) {
        if (this.escaped) {
          this.escaped = false;
        } else if (code === BACKSLASH) {
          this.escaped = true;
        } else if (code === QUOTE) {
          this.inString = false;
          this.closedString = Buffer.from(this.stringBytes).toString('latin1');
          this.stringBytes = [];
          if (this.rowDepth >= 0) this.headerBytes.push(QUOTE);
          else this.tailBytes.push(QUOTE);
          continue;
        }
        this.stringBytes.push(code);
        // Mirror value-string content into the retained document (keys are
        // identified separately on their closing quote and need no mirror).
        if (this.rowDepth >= 0) this.headerBytes.push(code);
        else this.tailBytes.push(code);
        continue;
      }

      // A quote opens a new string. Whether it is the diag value is decided
      // by the flag set when the dataBase64 key's colon was consumed.
      if (code === QUOTE) {
        if (this.awaitDiagValue) {
          this.awaitDiagValue = false;
          this.inDiagString = true;
          this.decoder = new Base64CheckStream();
        } else {
          this.inString = true;
          this.stringBytes = [];
          // Mirror the quote of any non-diag string into the retained doc.
          if (this.rowDepth >= 0) this.headerBytes.push(QUOTE);
          else this.tailBytes.push(QUOTE);
        }
        continue;
      }

      // Whitespace between a closed string and the next structural token.
      if (code === 0x20 || code === 0x0a || code === 0x0d || code === 0x09) continue;

      if (code === COLON) {
        // The just-closed string is a key.
        this.lastKey = this.closedString;
        this.closedString = '';
        if (this.rowDepth >= 0 && this.lastKey === 'dataBase64') {
          this.awaitDiagValue = true;
        }
        if (this.rowDepth >= 0) this.headerBytes.push(COLON);
        else this.tailBytes.push(COLON);
        continue;
      }

      if (code === OPEN_BRACKET) {
        if (this.lastKey === 'rows') {
          this.sawRowsArray = true;
          this.rowsBracketDepth = this.bracketDepth + 1;
        }
        this.bracketDepth++;
        this.routeStructural(code);
        continue;
      }

      if (code === CLOSE_BRACKET) {
        this.bracketDepth--;
        if (this.sawRowsArray && this.bracketDepth < this.rowsBracketDepth) {
          // The rows array has closed; later arrays (poisonedPages) are not rows.
          this.sawRowsArray = false;
        }
        this.routeStructural(code);
        continue;
      }

      if (code === OPEN_BRACE) {
        if (this.sawRowsArray && this.rowDepth < 0) {
          this.rowDepth = this.depth;
          this.depth++;
          this.headerBytes = [OPEN_BRACE];
          continue;
        }
        this.depth++;
        this.routeStructural(code);
        continue;
      }

      if (code === CLOSE_BRACE) {
        this.depth--;
        if (this.rowDepth >= 0 && this.depth === this.rowDepth) {
          this.finishRow();
          this.rowDepth = -1;
          continue;
        }
        this.routeStructural(code);
        continue;
      }

      // Commas, digits, true/false/null literals, etc.
      if (this.rowDepth >= 0) this.headerBytes.push(code);
      else this.tailBytes.push(code);
    }
  }

  private closedString = '';

  /** Keep structural bytes in the row header while inside a row, else tail. */
  private routeStructural(code: number): void {
    if (this.rowDepth >= 0) this.headerBytes.push(code);
    else this.tailBytes.push(code);
  }

  finalize(): void {
    if (this.rowDepth >= 0) throw new Error('truncated answer inside a row');
    const tail = this.tailText();
    const totalM = tail.match(/"totalRows":(\d+)/);
    const skipM = tail.match(/"skippedRows":(\d+)/);
    if (!totalM || !skipM) throw new Error('answer missing totalRows/skippedRows');
    this.stats.totalRows = Number(totalM[1]);
    this.stats.skippedRows = Number(skipM[1]);
    const marker = tail.lastIndexOf('"poisonedPages"');
    const tailObj = marker >= 0 ? tail.slice(marker) : '';
    const colMatches = tailObj.matchAll(/"columnId":(\d+)/g);
    for (const m of colMatches) this.stats.poisonedColumnIds.push(Number(m[1]));
  }
}

interface ServerHandle {
  child: ChildProcess;
  port: number;
  startedMs: number;
}

async function spawnServer(archive: string): Promise<ServerHandle> {
  const startedMs = Date.now();
  const child = spawn(
    process.execPath,
    [path.join(__dirname, 'server.js'), '--archive', archive, '--port', '0'],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  const port = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('server did not report a listening port')), 15_000);
    child.stdout!.setEncoding('utf8');
    child.stdout!.on('data', (d: string) => {
      const m = d.match(/listening on http:\/\/127\.0\.0\.1:(\d+)/);
      if (m) {
        clearTimeout(timer);
        resolve(Number(m[1]));
      }
    });
    child.stderr!.setEncoding('utf8');
    child.stderr!.on('data', () => {});
    child.on('exit', (code) => reject(new Error(`server exited early with ${code}`)));
  });
  return { child, port, startedMs };
}

async function waitForHealth(port: number): Promise<void> {
  const deadline = Date.now() + 10_000;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const ok = await new Promise<boolean>((resolve) => {
        const req = http.get({ host: '127.0.0.1', port, path: '/health', timeout: 2000 }, (res) => {
          res.resume();
          res.on('end', () => resolve(res.statusCode === 200));
        });
        req.on('error', (err) => {
          lastErr = err;
          resolve(false);
        });
        req.on('timeout', () => {
          req.destroy();
          resolve(false);
        });
      });
      if (ok) return;
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`health check never succeeded: ${String(lastErr)}`);
}

function streamQuery(
  port: number,
  service: string,
  minDurationMs: number,
  verifier: AnswerVerifier,
): Promise<number> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const req = http.get(
      {
        host: '127.0.0.1',
        port,
        path: `/query?service=${encodeURIComponent(service)}&minDurationMs=${minDurationMs}`,
        headers: { accept: 'application/json' },
      },
      (res) => {
        if (res.statusCode !== 200) {
          res.resume();
          reject(new Error(`query HTTP ${res.statusCode}`));
          return;
        }
        res.on('data', (chunk: Buffer) => {
          try {
            verifier.push(chunk);
          } catch (err) {
            req.destroy(err as Error);
          }
        });
        res.on('end', () => resolve(Date.now() - started));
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
  expectGiant: GiantExpectation | null,
): Promise<RunOutcome> {
  const handle = await spawnServer(archive);
  const { child, port } = handle;
  let sampledPeak = 0;
  const poll = setInterval(() => {
    void readVmRssKib(child.pid ?? -1).then((rss) => {
      if (rss > sampledPeak) sampledPeak = rss;
    });
  }, 20);

  try {
    await waitForHealth(port);
    const verifier = new AnswerVerifier(expectGiant);
    await streamQuery(port, service, minDurationMs, verifier);
    verifier.finalize();
    const selfPeak = await new Promise<number>((resolve) => {
      const onData = (d: Buffer): void => {
        const m = d.toString('utf8').match(/peakRssKiB=(\d+)/);
        if (m) resolve(Number(m[1]));
      };
      child.stderr!.on('data', onData);
      child.on('exit', () => resolve(0));
      child.kill('SIGTERM');
    });
    const exitCode = await new Promise<number>((resolve) => child.on('exit', (code) => resolve(code ?? -1)));
    return {
      label,
      archive,
      stats: verifier.stats,
      records: verifier.records,
      selfPeakKiB: selfPeak,
      sampledPeakKiB: sampledPeak,
      elapsedMs: Date.now() - handle.startedMs,
      exitCode,
    };
  } finally {
    clearInterval(poll);
    if (!child.killed) child.kill('SIGTERM');
  }
}

function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
}

function check(condition: boolean, failures: string[], message: string): void {
  if (!condition) failures.push(message);
}

/**
 * Independent CRC-32 of the giant diagnostic value.
 *
 * The generator's deterministic fill restarts its PRNG state per write block
 * while numbering bytes with the global offset, so the on-disk content depends
 * on the generator's block size. To reproduce it byte-for-byte we must use the
 * same scratch size and the same global offset the generator used (256 KiB).
 */
function expectedGiantCrc(row: number, size: number, seed: number): number {
  const scratch = Buffer.alloc(GENERATOR_SCRATCH);
  let crc = CRC_INIT;
  let offset = 0;
  while (offset < size) {
    const take = Math.min(GENERATOR_SCRATCH, size - offset);
    fillDiag(scratch, take, row, size, seed, offset);
    crc = crc32Update(crc, scratch.subarray(0, take));
    offset += take;
  }
  return crc >>> 0;
}

async function main(): Promise<void> {
  const replayStart = Date.now();
  const { dataDir, keep } = parseArgs();
  await mkdir(dataDir, { recursive: true });
  const intact = path.join(dataDir, 'archive.lcar');
  const foreign = path.join(dataDir, 'archive-foreign.lcar');

  process.stdout.write('=== LCAR reconciliation replay (HTTP service, two fresh processes) ===\n');
  process.stdout.write(`data dir: ${dataDir}\n`);

  const { generateArchive } = await import('./generator');
  if (!existsSync(intact)) {
    process.stdout.write('[1/4] generating archive ...\n');
    const t0 = Date.now();
    const summary = await generateArchive(intact, DEFAULT_OPTIONS);
    process.stdout.write(
      `      rows=${summary.rows} file=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB ` +
        `pages=${summary.pages} giantRow=${summary.giantRow} ` +
        `bigDiagRaw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB (${Date.now() - t0} ms)\n`,
    );
  } else {
    process.stdout.write('[1/4] reusing existing archive\n');
  }

  process.stdout.write('[2/4] mixing a same-position foreign service page ...\n');
  const plan = await mixForeignServicePage(intact, foreign);
  process.stdout.write(
    `      foreign service page @${plan.servicePageOffset} rows ${plan.firstRow}..${plan.firstRow + plan.rowCount - 1} ` +
      `(catalog untouched, diagnostic pages intact)\n`,
  );

  const giantSize = DEFAULT_OPTIONS.bigPageBytes;
  const giantCrc = expectedGiantCrc(GIANT_ROW, giantSize, DEFAULT_OPTIONS.seed);
  const giantExpectation = { row: GIANT_ROW, rawBytes: giantSize, expectedCrc: giantCrc };

  process.stdout.write('[3/4] identical query against two fresh HTTP service processes ...\n');
  const roundA = await runRound(
    'A intact',
    intact,
    DEFAULT_OPTIONS.targetService,
    DEFAULT_OPTIONS.minDurationMs,
    null,
  );
  const roundB = await runRound(
    'B foreign',
    foreign,
    DEFAULT_OPTIONS.targetService,
    DEFAULT_OPTIONS.minDurationMs,
    giantExpectation,
  );

  process.stdout.write('[4/4] reconciling streamed rows ...\n\n');
  const failures: string[] = [];

  for (const r of [roundA, roundB]) {
    check(r.exitCode === 0, failures, `${r.label}: service exited with ${r.exitCode}`);
    const rows = r.stats.rowNumbers;
    const sorted = rows.every((row, i) => i === 0 || rows[i - 1] < row);
    check(sorted, failures, `${r.label}: rows are not unique and in original row order`);
    check(r.stats.totalRows === DEFAULT_OPTIONS.rows, failures, `${r.label}: totalRows mismatch`);
    check(
      r.stats.skippedRows + r.stats.rows === DEFAULT_OPTIONS.rows,
      failures,
      `${r.label}: skipped(${r.stats.skippedRows}) + returned(${r.stats.rows}) != totalRows`,
    );
  }

  // Round A: fully healthy, no poisoned pages, and the giant row is skipped at
  // the service filter (it belongs to a different service).
  check(roundA.stats.poisonedColumnIds.length === 0, failures, 'intact round reported poisoned pages');
  check(
    !roundA.stats.rowNumbers.includes(GIANT_ROW),
    failures,
    `intact round must skip the giant non-target row ${GIANT_ROW}`,
  );
  check(roundA.stats.unreadable === 0, failures, 'intact round has unreadable diagnostics');

  // Round B: exactly one fault, on the service column.
  check(
    roundB.stats.poisonedColumnIds.length === 1 && roundB.stats.poisonedColumnIds[0] === 0,
    failures,
    `foreign round should poison exactly one service page, got ${JSON.stringify(roundB.stats.poisonedColumnIds)}`,
  );

  // The previously-skipped giant row is now a review and its full 224 MiB
  // diagnostic is delivered and byte-verified over the stream.
  const giant = roundB.stats.giant;
  check(
    !!giant && giant.present && giant.readable && giant.crcOk && giant.rawBytes === giantSize,
    failures,
    `foreign round: giant row ${GIANT_ROW} did not return the full verified 224 MiB diagnostic (${JSON.stringify(
      giant,
    )})`,
  );
  const giantRecord = roundB.stats.rowNumbers.includes(GIANT_ROW);
  check(giantRecord, failures, 'foreign round: giant row missing from answer');

  // Rows of later, healthy diag pages must still be delivered (page isolation).
  check(roundB.stats.readable > 0, failures, 'foreign round: no readable diagnostics survived');
  check(
    roundA.stats.rows >= 10 && roundA.stats.rows <= 99,
    failures,
    `intact round expected tens of returned rows, got ${roundA.stats.rows}`,
  );
  check(
    roundB.stats.rows >= 10 && roundB.stats.rows <= 199,
    failures,
    `foreign round expected tens of returned rows, got ${roundB.stats.rows}`,
  );

  // Every row A returned must also appear in B (classes may only weaken).
  const setB = new Set(roundB.stats.rowNumbers);
  for (const row of roundA.stats.rowNumbers) {
    check(setB.has(row), failures, `row ${row} present in A but dropped in B`);
  }

  // Compact reconciliation table (no giant payload printed).
  const mapA = new Map(roundA.records.map((x) => [x.row, x]));
  const mapB = new Map(roundB.records.map((x) => [x.row, x]));
  const allRows = [...new Set([...mapA.keys(), ...mapB.keys()])].sort((a, b) => a - b);
  process.stdout.write('row      | A class / diag        | B class / diag        | note\n');
  process.stdout.write('---------+-----------------------+-----------------------+--------------------\n');
  const fmt = (x: { cls: string; readable: boolean; rawBytes: number } | undefined): string => {
    if (!x) return 'absent';
    const d = x.readable ? `ok ${x.rawBytes}B` : 'UNREADABLE';
    return `${x.cls.padEnd(6)} / ${d}`;
  };
  for (const row of allRows) {
    const a = mapA.get(row);
    const b = mapB.get(row);
    let note = '';
    if (a && b && a.cls !== b.cls) note = `class ${a.cls} -> ${b.cls}`;
    else if (a && !b) note = 'dropped in B';
    else if (!a && b) note = 'added in B (formerly skipped)';
    else if (b && !b.readable) note = 'diagnostic poisoned';
    if (row === GIANT_ROW) note = (note ? note + '; ' : '') + '224 MiB single-row diagnostic';
    if (row === 0 && b?.readable && b.rawBytes === 0) note = 'empty 0B readable';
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

  const totalMs = Date.now() - replayStart;
  const peakA = Math.max(roundA.selfPeakKiB, roundA.sampledPeakKiB);
  const peakB = Math.max(roundB.selfPeakKiB, roundB.sampledPeakKiB);

  process.stdout.write('\n--- summary ---\n');
  process.stdout.write(
    `round A (intact):   rows=${roundA.stats.rows} hits=${roundA.stats.hits} reviews=${roundA.stats.reviews} ` +
      `readable=${roundA.stats.readable} skipped=${roundA.stats.skippedRows} serviceLifetime=${roundA.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `round B (foreign):  rows=${roundB.stats.rows} hits=${roundB.stats.hits} reviews=${roundB.stats.reviews} ` +
      `readable=${roundB.stats.readable} unreadable=${roundB.stats.unreadable} ` +
      `skipped=${roundB.stats.skippedRows} serviceLifetime=${roundB.elapsedMs} ms\n`,
  );
  process.stdout.write(`B poisoned columns: ${JSON.stringify(roundB.stats.poisonedColumnIds)}\n`);
  if (giant) {
    process.stdout.write(
      `giant row ${GIANT_ROW}: delivered ${(giant.rawBytes / 1024 / 1024).toFixed(0)} MiB, CRC verified=${giant.crcOk}\n`,
    );
  }
  process.stdout.write(
    `peak RSS: A self=${mib(roundA.selfPeakKiB)} sampled=${mib(roundA.sampledPeakKiB)} | ` +
      `B self=${mib(roundB.selfPeakKiB)} sampled=${mib(roundB.sampledPeakKiB)} (limit 160.0 MiB)\n`,
  );
  process.stdout.write(`total replay wall time: ${(totalMs / 1000).toFixed(2)} s (limit 80 s)\n`);

  check(peakA <= RSS_LIMIT_KIB, failures, `round A service peak RSS ${mib(peakA)} exceeds 160 MiB`);
  check(peakB <= RSS_LIMIT_KIB, failures, `round B service peak RSS ${mib(peakB)} exceeds 160 MiB`);
  check(totalMs <= TIME_LIMIT_MS, failures, `replay took ${totalMs} ms, exceeds 80 s`);

  if (!keep) await rm(foreign, { force: true });

  if (failures.length > 0) {
    process.stdout.write('\nREPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write(
    '\nREPLAY PASSED: row reconciliation, foreign-page distrust, 224 MiB streaming, RSS and time limits all OK\n',
  );
}

main().catch((err) => {
  process.stderr.write(`replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
