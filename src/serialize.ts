/**
 * Streaming JSON serializer for query results.
 *
 * The wire document is byte-compatible with a plain `JSON.stringify` of the
 * result (same fields, same key order, `diag.dataBase64` carrying the exact
 * base64 of the raw bytes), but diagnostic values are never materialized:
 * each referenced blob is read in 768 KiB raw chunks that become 1 MiB of
 * base64 text, written immediately and released before the next chunk. Writes
 * honor backpressure, so a 224 MiB value costs roughly one chunk of memory
 * instead of three whole-value copies (raw + base64 + assembled JSON).
 */
import type { Writable } from 'node:stream';
import type { ArchiveReader, QueryResult, QueryRow } from './reader';

/**
 * Raw chunk size for on-demand blob reads. 192 KiB of raw bytes encode to
 * exactly 256 KiB of base64 text, keeping both the read buffer and the emitted
 * string small so a long-running process retains little memory per request.
 */
const BASE64_RAW_CHUNK = 192 * 1024;

function writeChunk(out: Writable, text: string): Promise<void> {
  return new Promise((resolve, reject) => {
    if (out.write(text)) {
      resolve();
      return;
    }
    // Backpressure: wait for drain, but always remove BOTH listeners
    // afterwards so a long streamed response cannot leak error listeners.
    const onDrain = (): void => {
      out.removeListener('error', onError);
      resolve();
    };
    const onError = (err: Error): void => {
      out.removeListener('drain', onDrain);
      reject(err);
    };
    out.once('drain', onDrain);
    out.once('error', onError);
  });
}

/** JSON-encode a string with proper escaping (null is rendered by the caller). */
function jsonString(value: string): string {
  return JSON.stringify(value);
}

function rowHeader(row: QueryRow): string {
  return (
    '{"row":' +
    String(row.row) +
    ',"class":' +
    jsonString(row.class) +
    ',"serviceName":' +
    (row.serviceName === null ? 'null' : jsonString(row.serviceName)) +
    ',"durationMs":' +
    (row.durationMs === null ? 'null' : String(row.durationMs)) +
    ',"diag":'
  );
}

async function writeDiag(out: Writable, reader: ArchiveReader, row: QueryRow): Promise<void> {
  if (!row.diag.readable || row.diag.ref === null) {
    await writeChunk(out, '{"readable":false}');
    return;
  }
  await writeChunk(out, '{"readable":true,"dataBase64":"');
  // A zero-length ref yields no chunks, so the empty value serializes as "" —
  // staying distinct from an unreadable diagnostic, exactly as in the spec.
  for await (const chunk of reader.streamDiagBlob(row.diag.ref, BASE64_RAW_CHUNK)) {
    await writeChunk(out, chunk.toString('base64'));
  }
  await writeChunk(out, '"}');
}

/**
 * Serialize `result` to `out` as one JSON object. Resolves once every byte has
 * been handed to the stream (backpressure included); the caller ends/closes it.
 */
export async function streamQueryJson(
  out: Writable,
  reader: ArchiveReader,
  result: QueryResult,
): Promise<void> {
  const w = (text: string): Promise<void> => writeChunk(out, text);

  await w(
    '{"service":' +
      jsonString(result.service) +
      ',"minDurationMs":' +
      String(result.minDurationMs) +
      ',"totalRows":' +
      String(result.totalRows) +
      ',"rows":[',
  );

  for (let i = 0; i < result.rows.length; i++) {
    if (i > 0) await w(',');
    const row = result.rows[i];
    await w(rowHeader(row));
    await writeDiag(out, reader, row);
    await w('}');
  }

  await w('],"skippedRows":' + String(result.skippedRows) + ',"poisonedPages":[');
  for (let i = 0; i < result.poisonedPages.length; i++) {
    const p = result.poisonedPages[i];
    if (i > 0) await w(',');
    await w(
      '{"columnId":' +
        String(p.columnId) +
        ',"firstRow":' +
        String(p.firstRow) +
        ',"rowCount":' +
        String(p.rowCount) +
        ',"reason":' +
        jsonString(p.reason) +
        '}',
    );
  }
  await w(']}');
}
