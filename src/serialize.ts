/**
 * Streaming JSON serializer for query results.
 *
 * The result can contain a single diagnostic value larger than the process
 * memory budget, so the response must never be assembled as one string (and
 * never buffered for a slow client). Instead the document is emitted in small
 * pieces: structural JSON is written directly, inline values are encoded in
 * place, and large on-disk values are base64-streamed one 1 MiB chunk at a
 * time through {@link ArchiveReader.streamDiagBase64}.
 *
 * The emitted byte sequence is byte-identical to what `JSON.stringify` would
 * produce for the same logical document (same key order, same compact form,
 * same escaping); the HTTP API therefore keeps returning the same JSON.
 */
import type { ArchiveReader, DiagValue, QueryResult } from './reader';

export type ChunkWriter = (chunk: string) => Promise<void> | void;

/** Equivalent to JSON.stringify for the string values this format produces. */
export function jsonString(s: string): string {
  let out = '"';
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    switch (code) {
      case 0x22:
        out += '\\"';
        break;
      case 0x5c:
        out += '\\\\';
        break;
      case 0x08:
        out += '\\b';
        break;
      case 0x0c:
        out += '\\f';
        break;
      case 0x0a:
        out += '\\n';
        break;
      case 0x0d:
        out += '\\r';
        break;
      case 0x09:
        out += '\\t';
        break;
      default:
        if (code < 0x20) out += '\\u' + code.toString(16).padStart(4, '0');
        else out += s[i];
    }
  }
  return out + '"';
}

function numberOrNull(v: number | null): string {
  return v === null ? 'null' : String(v);
}

async function writeDiag(reader: ArchiveReader, diag: DiagValue, write: ChunkWriter): Promise<void> {
  if (!diag.readable) {
    // Unreadable: no data field at all, distinct from a readable zero-length
    // value (which serializes as dataBase64: "").
    await write('{"readable":false}');
    return;
  }
  await write('{"readable":true,"dataBase64":"');
  if (diag.bytes !== null) {
    await write(diag.bytes.toString('base64'));
  } else if (diag.locator) {
    // Giant value: stream its base64 straight from disk under backpressure.
    await reader.streamDiagBase64(diag.locator, write);
  } else {
    throw new Error('readable diagnostic has neither inline bytes nor a locator');
  }
  await write('"}');
}

/**
 * Write the full query result as compact JSON. Every write is awaited, so when
 * `write` applies transport backpressure (an HTTP socket, a pipe) the reader
 * stops producing bytes until the consumer catches up. Nothing large is held
 * in memory while a client reads slowly.
 */
export async function writeQueryJson(
  reader: ArchiveReader,
  result: QueryResult,
  write: ChunkWriter,
): Promise<void> {
  await write('{"service":');
  await write(jsonString(result.service));
  await write(',"minDurationMs":');
  await write(String(result.minDurationMs));
  await write(',"totalRows":');
  await write(String(result.totalRows));
  await write(',"skippedRows":');
  await write(String(result.skippedRows));
  await write(',"rows":[');
  for (let i = 0; i < result.rows.length; i++) {
    if (i > 0) await write(',');
    const row = result.rows[i];
    await write('{"row":');
    await write(String(row.row));
    await write(',"class":');
    await write(jsonString(row.class));
    await write(',"serviceName":');
    await write(row.serviceName === null ? 'null' : jsonString(row.serviceName));
    await write(',"durationMs":');
    await write(numberOrNull(row.durationMs));
    await write(',"diag":');
    await writeDiag(reader, row.diag, write);
    await write('}');
  }
  await write('],"poisonedPages":[');
  for (let i = 0; i < result.poisonedPages.length; i++) {
    if (i > 0) await write(',');
    const p = result.poisonedPages[i];
    await write(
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
  await write(']}');
}
