/**
 * Streaming validator for an HTTP query response.
 *
 * The response can carry a 192 MiB diagnostic value (256 MiB of base64), so it
 * is never parsed into one JSON string: this module walks the byte stream with
 * a small cursor, checks the envelope, and reconciles every returned row against
 * the deterministic dataset. Large diagnostics are base64-decoded and compared
 * byte for byte with the generator's deterministic fill, chunk by chunk.
 */
import { diagChunks, type Dataset } from './generator';

const EMPTY = Buffer.alloc(0);
const MAX_SMALL_STRING = 16 * 1024 * 1024;

/** Minimal JSON cursor: only the shapes this service emits are accepted. */
export class ResponseCursor {
  private iter: AsyncIterator<Buffer>;
  private buf: Buffer = EMPTY;
  private pos = 0;
  private exhausted = false;

  constructor(source: AsyncIterable<Buffer>) {
    this.iter = source[Symbol.asyncIterator]();
  }

  private async pull(): Promise<void> {
    if (this.exhausted) throw new Error('response ended unexpectedly');
    const r = await this.iter.next();
    if (r.done) {
      this.exhausted = true;
      throw new Error('response ended unexpectedly');
    }
    const rest = this.buf.subarray(this.pos);
    this.buf = rest.length > 0 ? Buffer.concat([rest, r.value]) : r.value;
    this.pos = 0;
  }

  private compact(): void {
    if (this.pos > 0) {
      this.buf = this.buf.subarray(this.pos);
      this.pos = 0;
    }
  }

  async expect(text: string): Promise<void> {
    for (let i = 0; i < text.length; i++) {
      if (this.pos >= this.buf.length) {
        this.compact();
        await this.pull();
      }
      if (this.buf[this.pos] !== text.charCodeAt(i)) {
        throw new Error(`expected ${JSON.stringify(text)} in response`);
      }
      this.pos++;
    }
  }

  /** Read one JSON string (quoted), decoding escapes. Used for small values. */
  async string(): Promise<string> {
    let raw = '';
    let started = false;
    while (true) {
      if (this.pos >= this.buf.length) {
        this.compact();
        await this.pull();
      }
      const c = this.buf[this.pos];
      if (!started) {
        if (c !== 0x22) throw new Error('expected JSON string');
        started = true;
        this.pos++;
        continue;
      }
      if (c === 0x22) {
        this.pos++;
        return JSON.parse('"' + raw + '"') as string;
      }
      if (c === 0x5c) {
        // Escape: copy the backslash and the next byte (unicode escapes are
        // short, so a tiny accumulation is enough).
        raw += '\\';
        this.pos++;
        if (this.pos >= this.buf.length) {
          this.compact();
          await this.pull();
        }
        raw += String.fromCharCode(this.buf[this.pos]);
        this.pos++;
        continue;
      }
      raw += String.fromCharCode(c);
      this.pos++;
      if (raw.length > MAX_SMALL_STRING) throw new Error('unexpectedly large inline JSON string');
    }
  }

  /**
   * Stream the characters of one JSON string through `onText` without escapes.
   * Expect `true,"field":` in the caller; this method consumes the opening
   * quote itself, matching how `string()` behaves.
   */
  async streamString(onText: (text: string) => Promise<void>): Promise<void> {
    let started = false;
    while (true) {
      if (this.pos >= this.buf.length) {
        this.compact();
        await this.pull();
      }
      if (!started) {
        if (this.buf[this.pos] !== 0x22) throw new Error('expected JSON string');
        started = true;
        this.pos++;
        continue;
      }
      const start = this.pos;
      while (this.pos < this.buf.length) {
        const c = this.buf[this.pos];
        if (c === 0x22) {
          const text = this.buf.toString('latin1', start, this.pos);
          this.pos++;
          await onText(text);
          return;
        }
        if (c === 0x5c) throw new Error('escaped characters in streamed string are unsupported');
        this.pos++;
      }
      await onText(this.buf.toString('latin1', start, this.pos));
    }
  }

  async number(): Promise<number> {
    let digits = '';
    while (true) {
      if (this.pos >= this.buf.length) {
        this.compact();
        await this.pull();
      }
      const c = this.buf[this.pos];
      const isDigit = c === 0x2d || (c >= 0x30 && c <= 0x39);
      if (!isDigit) break;
      digits += String.fromCharCode(c);
      this.pos++;
    }
    if (digits.length === 0 || digits === '-') throw new Error('expected JSON number');
    const n = Number(digits);
    if (!Number.isFinite(n)) throw new Error(`invalid JSON number ${digits}`);
    return n;
  }

  async numberOrNull(): Promise<number | null> {
    if (this.buf[this.pos] === 0x6e) {
      await this.expect('null');
      return null;
    }
    return this.number();
  }

  async stringOrNull(): Promise<string | null> {
    if (this.pos < this.buf.length && this.buf[this.pos] === 0x6e) {
      await this.expect('null');
      return null;
    }
    return this.string();
  }

  /** True when the next byte is `ch`, without consuming it. */
  async peekIs(ch: string): Promise<boolean> {
    if (this.pos >= this.buf.length) {
      this.compact();
      await this.pull();
    }
    return this.buf[this.pos] === ch.charCodeAt(0);
  }

  /** Assert end of input, ignoring a single trailing newline. */
  async assertEnd(): Promise<void> {
    while (this.pos < this.buf.length) {
      const c = this.buf[this.pos];
      if (c === 0x0a || c === 0x20) {
        this.pos++;
        continue;
      }
      throw new Error('trailing bytes after JSON response');
    }
    this.compact();
    if (!this.exhausted) {
      const r = await this.iter.next();
      if (!r.done) throw new Error('trailing bytes after JSON response');
      this.exhausted = true;
    }
  }
}

/** Sequential expected byte comparison against the deterministic fill. */
class ExpectedBytes {
  private gen: Generator<Buffer>;
  private cur: Buffer = EMPTY;
  private off = 0;
  private consumed = 0;
  private readonly total: number;
  constructor(row: number, size: number, seed: number) {
    this.gen = diagChunks(row, size, seed);
    this.total = size;
  }
  private async ensure(n: number): Promise<void> {
    while (this.cur.length - this.off < n) {
      const next = this.gen.next();
      if (next.done) throw new Error('expected diagnostic shorter than reported value');
      const rest = this.cur.subarray(this.off);
      this.cur = rest.length > 0 ? Buffer.concat([rest, next.value]) : next.value;
      this.off = 0;
    }
  }
  async compare(bytes: Buffer): Promise<void> {
    if (bytes.length === 0) return;
    await this.ensure(bytes.length);
    if (!this.cur.subarray(this.off, this.off + bytes.length).equals(bytes)) {
      throw new Error(`diagnostic bytes differ at byte ${this.consumed}`);
    }
    this.off += bytes.length;
    this.consumed += bytes.length;
  }
  finish(): number {
    if (this.consumed !== this.total) throw new Error('diagnostic shorter than expected');
    return this.consumed;
  }
}

/** Decode a base64 text stream into raw bytes and feed them to the comparator. */
class Base64Comparator {
  private pending = '';
  private readonly expected: ExpectedBytes;
  rawBytes = 0;
  constructor(expected: ExpectedBytes) {
    this.expected = expected;
  }
  async feed(text: string): Promise<void> {
    this.pending += text;
    const usable = this.pending.length - (this.pending.length % 4);
    if (usable === 0) return;
    const block = this.pending.slice(0, usable);
    this.pending = this.pending.slice(usable);
    const bytes = Buffer.from(block, 'base64');
    this.rawBytes += bytes.length;
    await this.expected.compare(bytes);
  }
  async finish(): Promise<number> {
    if (this.pending.length > 0) throw new Error('base64 payload not a multiple of 4 chars');
    return this.expected.finish();
  }
}

export interface ValidationStats {
  returnedRows: number;
  hits: number;
  reviews: number;
  readableDiags: number;
  unreadableDiags: number;
  emptyDiags: number;
  bigRowRawBytes: number;
  skippedRows: number;
  poisonedPages: number;
}

/**
 * Validate one query response against the deterministic dataset.
 *
 * `corrupted` selects the round: when true, only the big diagnostic page's
 * final value is assumed flipped, so hits on that page must come back as
 * unreadable while the row-0 anchor and tail-page diagnostics stay readable.
 */
export async function validateResponse(
  source: AsyncIterable<Buffer>,
  ds: Dataset,
  corrupted: boolean,
): Promise<ValidationStats> {
  const c = new ResponseCursor(source);

  await c.expect('{"service":');
  const service = await c.string();
  await c.expect(',"minDurationMs":');
  const minDurationMs = await c.number();
  await c.expect(',"totalRows":');
  const totalRows = await c.number();
  await c.expect(',"rows":[');
  if (service !== ds.targetService) throw new Error(`response service ${service} != ${ds.targetService}`);
  if (minDurationMs !== ds.minDurationMs) throw new Error('response minDurationMs mismatch');
  if (totalRows !== ds.rows) throw new Error('response totalRows mismatch');

  // Expected returned rows: runnable by this query, provable from healthy
  // service + duration columns (the corruption only touches diagnostics).
  const expectedRows: number[] = [];
  for (let r = 0; r < ds.rows; r++) {
    if (ds.serviceOf[r] === ds.targetService && ds.durationOf[r] >= ds.minDurationMs) expectedRows.push(r);
  }

  const stats: ValidationStats = {
    returnedRows: 0,
    hits: 0,
    reviews: 0,
    readableDiags: 0,
    unreadableDiags: 0,
    emptyDiags: 0,
    bigRowRawBytes: 0,
    skippedRows: 0,
    poisonedPages: 0,
  };
  const bigEnd = ds.bigDiagRows; // last row of the big page (inclusive)

  for (let i = 0; i < expectedRows.length; i++) {
    if (i > 0) await c.expect(',');
    await c.expect('{"row":');
    const row = await c.number();
    if (row !== expectedRows[i]) throw new Error(`expected row ${expectedRows[i]}, got ${row}`);
    await c.expect(',"class":');
    const cls = await c.string();
    if (cls !== 'hit') throw new Error(`row ${row}: expected class hit, got ${cls}`);
    stats.hits++;
    await c.expect(',"serviceName":');
    const name = await c.stringOrNull();
    if (name !== ds.serviceOf[row]) throw new Error(`row ${row}: serviceName mismatch`);
    await c.expect(',"durationMs":');
    const dur = await c.numberOrNull();
    if (dur !== ds.durationOf[row]) throw new Error(`row ${row}: durationMs mismatch`);
    await c.expect(',"diag":');
    await c.expect('{"readable":');
    const isBigPageRow = row >= 1 && row <= bigEnd;
    const mustBeReadable = !corrupted || !isBigPageRow;
    if (mustBeReadable) {
      await c.expect('true,"dataBase64":'); // streamString consumes the quoted string
      const size = ds.diagSizeOf[row];
      const expected = new ExpectedBytes(row, size, ds.seed);
      const decoder = new Base64Comparator(expected);
      await c.streamString((text) => decoder.feed(text));
      const raw = await decoder.finish();
      if (raw !== size) throw new Error(`row ${row}: decoded ${raw} bytes, expected ${size}`);
      await c.expect('}'); // close the diag object; the quote was consumed by streamString
      stats.readableDiags++;
      if (size === 0) stats.emptyDiags++;
      if (row === ds.bigHitRow) stats.bigRowRawBytes = raw;
    } else {
      await c.expect('false');
      await c.expect('}');
      stats.unreadableDiags++;
    }
    await c.expect('}'); // end of row object
    stats.returnedRows++;
  }

  await c.expect('],"skippedRows":');
  stats.skippedRows = await c.number();
  if (stats.skippedRows !== ds.rows - expectedRows.length) {
    throw new Error(`skippedRows ${stats.skippedRows} != ${ds.rows - expectedRows.length}`);
  }
  await c.expect(',"poisonedPages":[');
  const faults: { columnId: number; firstRow: number; rowCount: number; reason: string }[] = [];
  if (!(await c.peekIs(']'))) {
    for (let i = 0; ; i++) {
      if (i > 0) await c.expect(',');
      await c.expect('{"columnId":');
      const columnId = await c.number();
      await c.expect(',"firstRow":');
      const firstRow = await c.number();
      await c.expect(',"rowCount":');
      const rowCount = await c.number();
      await c.expect(',"reason":');
      const reason = await c.string();
      await c.expect('}');
      faults.push({ columnId, firstRow, rowCount, reason });
      if (await c.peekIs(']')) break;
    }
  }
  await c.expect(']');
  await c.expect('}');
  await c.assertEnd();
  stats.poisonedPages = faults.length;

  // Fault isolation assertions for this round.
  if (corrupted) {
    if (faults.length !== 1 || faults[0].columnId !== 2 || faults[0].firstRow !== 1) {
      throw new Error(`corrupted round must report exactly the big diag page fault, got ${JSON.stringify(faults)}`);
    }
    if (faults[0].rowCount !== ds.bigDiagRows) throw new Error('big diag fault covers the wrong row span');
    if (stats.bigRowRawBytes !== 0) throw new Error('corrupted round must not return the oversized diagnostic');
    if (stats.unreadableDiags === 0) throw new Error('corrupted round reported no unreadable diagnostics');
    if (stats.readableDiags === 0) throw new Error('corrupted round made every diagnostic unreadable (isolation broken)');
    if (stats.emptyDiags !== 1) throw new Error('corrupted round must keep row 0 empty diagnostic readable');
  } else {
    if (faults.length !== 0) throw new Error(`intact round must report no faults, got ${JSON.stringify(faults)}`);
    if (stats.unreadableDiags !== 0) throw new Error('intact round reported unreadable diagnostics');
    if (stats.bigRowRawBytes !== ds.bigHitRawBytes) {
      throw new Error(`intact round oversized diagnostic was ${stats.bigRowRawBytes} bytes, expected ${ds.bigHitRawBytes}`);
    }
  }
  return stats;
}
