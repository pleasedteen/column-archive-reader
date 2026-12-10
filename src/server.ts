/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *       Original filtered query; rows carry full diagnostic base64 bytes.
 *       Adding &attachment=<name> (or &name=<name>) switches the response to
 *       the per-row attachment status manifest (same filter and row order).
 *   GET /attachments?service=<name>&minDurationMs=<n>&name=<attachment>
 *       Per-row status of the named ZIP member: present / empty / missing /
 *       unreadable, in original row order. No attachment bytes are returned.
 *   GET /attachment?service=<name>&minDurationMs=<n>&row=<r>&name=<attachment>
 *       Stream one row's named stored ZIP member raw bytes (bounded memory,
 *       CRC pre-verified). Missing -> 404, unreadable -> 409 (no body bytes),
 *       empty -> 200 with Content-Length: 0. Filter params are optional; when
 *       supplied the row must belong to the filtered result set.
 *
 * The archive handle is opened once and reused; every request runs the same
 * bounded-memory engine as the one-shot CLIs. On SIGTERM/SIGINT the process
 * reports its lifetime VmHWM as `serverPeakRssKiB=<n>` on stderr (used by the
 * replay's RSS assertion for the 192 MiB streaming fetch).
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { URL } from 'node:url';
import { readFileSync } from 'node:fs';
import { ArchiveReader, AttachmentRowNotInQueryError, type AttachmentTarget } from './reader';
import { resultToJson } from './query-cli';

const STREAM_CHUNK = 1 * 1024 * 1024;

function peakRssKiB(): number {
  try {
    const status = readFileSync('/proc/self/status', 'utf8');
    const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

function firstParam(url: URL, ...keys: string[]): string | null {
  for (const k of keys) {
    const v = url.searchParams.get(k);
    if (v !== null && v !== '') return v;
  }
  return null;
}

function sendJson(res: ServerResponse, code: number, body: unknown): void {
  const json = JSON.stringify(body);
  res.writeHead(code, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(json),
  });
  res.end(json);
}

/** Write one chunk with HTTP backpressure; rejects if the response is gone. */
function writeChunk(res: ServerResponse, buf: Buffer, closed: { value: boolean }): Promise<void> {
  return new Promise((resolve, reject) => {
    if (closed.value || res.writableEnded || res.destroyed) {
      reject(new Error('client disconnected'));
      return;
    }
    const onError = (err: Error): void => {
      res.removeListener('drain', onDrain);
      reject(err);
    };
    const onDrain = (): void => {
      res.removeListener('error', onError);
      resolve();
    };
    res.once('error', onError);
    let ok: boolean;
    try {
      ok = res.write(buf);
    } catch (err) {
      res.removeListener('error', onError);
      reject(err as Error);
      return;
    }
    if (ok) {
      res.removeListener('error', onError);
      resolve();
    } else {
      res.once('drain', onDrain);
    }
  });
}

function attachmentErrorBody(target: AttachmentTarget): { status: string; error: string; row: number; name: string } {
  return {
    status: target.status,
    row: target.row,
    name: target.name,
    error: target.reason ?? `attachment ${target.name} is ${target.status}`,
  };
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  let archive = '';
  let port = 8080;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--archive') archive = args[++i];
    else if (args[i] === '--port') port = Number(args[++i]);
  }
  if (!archive) {
    process.stderr.write('usage: server --archive <file.lcar> [--port 8080]\n');
    process.exit(2);
  }

  const reader = await ArchiveReader.open(archive);

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://localhost');

    if (req.method === 'GET' && url.pathname === '/health') {
      sendJson(res, 200, { ok: true });
      return;
    }

    if (req.method === 'GET' && url.pathname === '/query') {
      const service = url.searchParams.get('service') ?? '';
      const minRaw = firstParam(url, 'minDurationMs', 'minDuration', 'min-duration-ms');
      const minDurationMs = Number(minRaw ?? NaN);
      if (!service || !Number.isFinite(minDurationMs)) {
        sendJson(res, 400, { error: 'query requires service and numeric minDurationMs' });
        return;
      }
      const attachmentName = firstParam(url, 'attachment', 'attachmentName', 'name');
      if (attachmentName) {
        reader
          .queryAttachments(service, minDurationMs, attachmentName)
          .then((result) => sendJson(res, 200, result))
          .catch((err: Error) => sendJson(res, 500, { error: err.message }));
        return;
      }
      reader
        .query(service, minDurationMs)
        .then((result) => {
          const body = resultToJson(result);
          res.writeHead(200, {
            'content-type': 'application/json; charset=utf-8',
            'content-length': Buffer.byteLength(body),
          });
          res.end(body);
        })
        .catch((err: Error) => sendJson(res, 500, { error: err.message }));
      return;
    }

    if (req.method === 'GET' && url.pathname === '/attachments') {
      const service = url.searchParams.get('service') ?? '';
      const minRaw = firstParam(url, 'minDurationMs', 'minDuration', 'min-duration-ms');
      const minDurationMs = Number(minRaw ?? NaN);
      const name = firstParam(url, 'name', 'attachment', 'attachmentName');
      if (!service || !Number.isFinite(minDurationMs) || !name) {
        sendJson(res, 400, {
          error: 'attachments requires service, numeric minDurationMs and attachment name',
        });
        return;
      }
      reader
        .queryAttachments(service, minDurationMs, name)
        .then((result) => sendJson(res, 200, result))
        .catch((err: Error) => sendJson(res, 500, { error: err.message }));
      return;
    }

    if (req.method === 'GET' && url.pathname === '/attachment') {
      const name = firstParam(url, 'name', 'attachment', 'attachmentName');
      const rowRaw = firstParam(url, 'row', 'rowNumber', 'rowId');
      const row = Number(rowRaw ?? NaN);
      if (!name || !Number.isInteger(row)) {
        sendJson(res, 400, { error: 'attachment requires integer row and attachment name' });
        return;
      }
      const service = url.searchParams.get('service') ?? '';
      const minRaw = firstParam(url, 'minDurationMs', 'minDuration', 'min-duration-ms');
      const minDurationMs = Number(minRaw ?? NaN);
      const closed = { value: false };
      res.on('close', () => {
        closed.value = true;
      });

      const handle = async (): Promise<void> => {
        let target: AttachmentTarget;
        if (service && Number.isFinite(minDurationMs)) {
          target = await reader.resolveAttachment(service, minDurationMs, row, name);
        } else {
          target = await reader.resolveAttachmentByRow(row, name);
        }

        if (target.status === 'missing') {
          sendJson(res, 404, attachmentErrorBody(target));
          return;
        }
        if (target.status === 'unreadable') {
          // No attachment bytes are delivered for an unreadable row/package.
          sendJson(res, 409, attachmentErrorBody(target));
          return;
        }
        if (target.status === 'empty') {
          res.writeHead(200, {
            'content-type': 'application/octet-stream',
            'content-length': '0',
            'content-disposition': `attachment; filename="${name.replace(/[^\x20-\x7e]/g, '_')}"`,
            'x-attachment-row': String(row),
            'x-attachment-status': 'empty',
          });
          res.end();
          return;
        }

        const safeName = name.replace(/[^\x20-\x7e]/g, '_').replace(/"/g, '_');
        res.writeHead(200, {
          'content-type': 'application/octet-stream',
          'content-length': String(target.size),
          'content-disposition': `attachment; filename="${safeName}"; filename*=UTF-8''${encodeURIComponent(name)}`,
          'x-attachment-row': String(row),
          'x-attachment-status': 'present',
          'x-attachment-crc32': (target.crc32 >>> 0).toString(16).padStart(8, '0'),
        });

        const chunk = Buffer.allocUnsafe(STREAM_CHUNK);
        await reader.pipeAttachment(target, chunk, (buf) => writeChunk(res, buf, closed));
        if (!closed.value && !res.writableEnded) res.end();
      };

      handle().catch((err: Error) => {
        if (err instanceof AttachmentRowNotInQueryError) {
          if (!res.headersSent) sendJson(res, 404, { status: 'missing', error: err.message, row, name });
          else res.destroy();
          return;
        }
        if (!res.headersSent) sendJson(res, 500, { error: err.message, row, name });
        else res.destroy(err);
      });
      return;
    }

    sendJson(res, 404, { error: 'not found' });
  });

  server.listen(port, '127.0.0.1', () => {
    const addr = server.address();
    const actualPort = typeof addr === 'object' && addr ? addr.port : port;
    process.stdout.write(
      `LCAR query service listening on http://127.0.0.1:${actualPort} (archive=${archive})\n`,
    );
  });

  let shuttingDown = false;
  const shutdown = (signal: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    process.stderr.write(`serverPeakRssKiB=${peakRssKiB()} signal=${signal}\n`);
    try {
      server.closeAllConnections?.();
    } catch {
      /* older Node without closeAllConnections */
    }
    server.close(() => {
      reader
        .close()
        .catch(() => undefined)
        .finally(() => process.exit(0));
    });
    // Hard backstop so a stuck keep-alive socket can never hang the replay.
    setTimeout(() => process.exit(0), 5000).unref();
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  process.stderr.write(`server failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
