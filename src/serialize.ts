/**
 * Streaming JSON serializer for query results, shared by the one-shot CLI
 * and the HTTP server.
 *
 * The emitted bytes are exactly the compact JSON shape the interface has
 * always had (same key order, no spaces):
 *
 *   {"service":"billing","minDurationMs":1300,"totalRows":66000,"rows":[
 *     {"row":0,"class":"hit","serviceName":"billing","durationMs":1300,
 *      "diag":{"readable":true,"dataBase64":""}}],
 *   "skippedRows":65937,"poisonedPages":[]}
 *
 * Diagnostic values are base64-encoded on the fly into a single reusable
 * scratch buffer and written straight to the sink: neither a 192 MiB value
 * nor its 256 MiB base64 form is ever held in memory, and the steady-state
 * loop allocates nothing, so peak RSS does not depend on GC timing.
 *
 * Sinks MUST NOT retain a written Buffer after their write() promise
 * resolves (the scratch buffer is reused on the next call). Both built-in
 * sinks (stdout, HTTP response) only resolve once the chunk is flushed.
 */
import { ArchiveReader, STREAM_CHUNK, type QueryResult } from './reader';

/** A writable destination for JSON fragments; awaiting write() gives backpressure. */
export interface JsonSink {
  write(chunk: string | Buffer): Promise<void>;
}

const B64_TABLE = Buffer.from('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/', 'ascii');
const B64_PAD = 0x3d; // '='

/**
 * Base64 encoder that encodes into one reusable scratch buffer, so streaming
 * any size of value allocates nothing per chunk. Output views are only valid
 * until the next encode call.
 */
export class B64StreamEncoder {
  private readonly scratch: Buffer;

  /** @param maxIn largest input buffer ever passed to encodeAligned. */
  constructor(maxIn: number) {
    this.scratch = Buffer.allocUnsafe(4 * Math.ceil(maxIn / 3) + 4);
  }

  /** `src.length` must be a positive multiple of 3 and at most maxIn. */
  encodeAligned(src: Buffer): Buffer {
    const n = src.length;
    if (n === 0 || n % 3 !== 0) throw new Error('encodeAligned requires a multiple of 3 bytes');
    const out = this.scratch;
    const tab = B64_TABLE;
    let o = 0;
    for (let i = 0; i < n; i += 3) {
      const v = (src[i] << 16) | (src[i + 1] << 8) | src[i + 2];
      out[o] = tab[(v >>> 18) & 63];
      out[o + 1] = tab[(v >>> 12) & 63];
      out[o + 2] = tab[(v >>> 6) & 63];
      out[o + 3] = tab[v & 63];
      o += 4;
    }
    return out.subarray(0, o);
  }

  /** Encode the final 1..2 leftover bytes of a value, with '=' padding. */
  encodeFinal(src: Buffer): Buffer {
    const n = src.length;
    if (n < 1 || n > 2) throw new Error('encodeFinal takes 1 or 2 bytes');
    const out = this.scratch;
    const tab = B64_TABLE;
    const b0 = src[0];
    const b1 = n > 1 ? src[1] : 0;
    out[0] = tab[(b0 >>> 2) & 63];
    out[1] = tab[((b0 << 4) | (b1 >>> 4)) & 63];
    out[2] = n > 1 ? tab[(b1 << 2) & 63] : B64_PAD;
    out[3] = B64_PAD;
    return out.subarray(0, 4);
  }
}

export async function streamResultJson(
  result: QueryResult,
  reader: ArchiveReader,
  sink: JsonSink,
): Promise<void> {
  await sink.write('{"service":' + JSON.stringify(result.service));
  await sink.write(',"minDurationMs":' + JSON.stringify(result.minDurationMs));
  await sink.write(',"totalRows":' + JSON.stringify(result.totalRows));
  await sink.write(',"rows":[');
  // One scratch buffer covers every diagnostic value of this response.
  const encoder = new B64StreamEncoder(STREAM_CHUNK + 3);
  for (let i = 0; i < result.rows.length; i++) {
    const row = result.rows[i];
    if (i > 0) await sink.write(',');
    await sink.write(
      '{"row":' +
        JSON.stringify(row.row) +
        ',"class":' +
        JSON.stringify(row.class) +
        ',"serviceName":' +
        JSON.stringify(row.serviceName) +
        ',"durationMs":' +
        JSON.stringify(row.durationMs) +
        ',"diag":',
    );
    if (!row.diag.readable) {
      // Unreadable: no data field at all — distinct from zero-byte ("").
      await sink.write('{"readable":false}}');
      continue;
    }
    await sink.write('{"readable":true,"dataBase64":"');
    const locator = result.diagLocators.get(row.row);
    if (locator && locator.length > 0) {
      // Carry 0..2 leftover bytes so every encoded piece is 3-byte aligned.
      // Piece views are consumed synchronously by the encoder, and the
      // encoder's scratch view is safe to reuse once the sink's write
      // resolves (flushed), so the loop allocates nothing per chunk.
      let carry = Buffer.alloc(0);
      for await (const piece of reader.streamDiagValue(locator)) {
        let start = 0;
        if (carry.length > 0) {
          const need = 3 - carry.length;
          if (piece.length < need) {
            // The value ends before completing a 3-byte group: keep the
            // (at most 2-byte) tail for encodeFinal.
            carry = Buffer.concat([carry, piece]);
            continue;
          }
          const head = Buffer.allocUnsafe(3);
          carry.copy(head, 0);
          piece.copy(head, carry.length, 0, need);
          await sink.write(encoder.encodeAligned(head));
          start = need;
        }
        const end = start + (piece.length - start) - ((piece.length - start) % 3);
        if (end > start) await sink.write(encoder.encodeAligned(piece.subarray(start, end)));
        carry = end < piece.length ? Buffer.from(piece.subarray(end)) : Buffer.alloc(0);
      }
      if (carry.length > 0) await sink.write(encoder.encodeFinal(carry));
    }
    await sink.write('"}}');
  }
  await sink.write(
    '],"skippedRows":' +
      JSON.stringify(result.skippedRows) +
      ',"poisonedPages":' +
      JSON.stringify(result.poisonedPages) +
      '}',
  );
}
