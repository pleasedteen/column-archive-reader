/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle is opened once and reused; each request runs the same
 * bounded-memory query path as the one-shot CLI. The JSON document is streamed
 * chunk by chunk (including multi-hundred-MiB base64 diagnostics) so the
 * resident set stays within the 160 MiB budget even when one returned row
 * owns a 224 MiB diagnostic page.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { readFileSync } from 'node:fs';
import { URL } from 'node:url';
import { ArchiveReader, type JsonChunkSink } from './reader';

/** Backpressure-aware JSON sink writing into an HTTP response. */
function responseJsonSink(res: ServerResponse): JsonChunkSink {
  return (chunk: string) =>
    new Promise<void>((resolve, reject) => {
      let drained = false;
      const onDrain = (): void => {
        if (drained) return;
        drained = true;
        res.off('error', onError);
        resolve();
      };
      const onError = (err: Error): void => {
        if (drained) return;
        drained = true;
        res.off('drain', onDrain);
        reject(err);
      };
      res.once('drain', onDrain);
      res.once('error', onError);
      let ok: boolean;
      try {
        ok = res.write(chunk);
      } catch (err) {
        onError(err as Error);
        return;
      }
      if (ok) {
        res.off('drain', onDrain);
        res.off('error', onError);
        resolve();
      }
    });
}

function peakRssKiB(): number {
  try {
    const status = readFileSync('/proc/self/status', 'utf8');
    const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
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
  const send = (res: ServerResponse, code: number, body: string): void => {
    res.writeHead(code, { 'content-type': 'application/json; charset=utf-8' });
    res.end(body);
  };

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/health') {
      send(res, 200, JSON.stringify({ ok: true }));
      return;
    }
    if (req.method === 'GET' && url.pathname === '/query') {
      const service = url.searchParams.get('service') ?? '';
      const minDurationMs = Number(url.searchParams.get('minDurationMs') ?? NaN);
      if (!service || !Number.isFinite(minDurationMs)) {
        send(res, 400, JSON.stringify({ error: 'query requires service and numeric minDurationMs' }));
        return;
      }

      // Headers go out before the first chunk; the body is the same JSON
      // structure as the one-shot CLI, produced incrementally.
      res.writeHead(200, {
        'content-type': 'application/json; charset=utf-8',
        'cache-control': 'no-store',
      });
      let aborted = false;
      req.on('aborted', () => {
        aborted = true;
      });
      const sink = responseJsonSink(res);

      reader
        .queryJsonStream(service, minDurationMs, (chunk) => {
          if (aborted || res.destroyed) return Promise.resolve();
          return sink(chunk);
        })
        .then(() => {
          if (!res.writableEnded) res.end();
        })
        .catch((err: Error) => {
          // Failures that surface after headers/streaming started can only
          // abort the connection; page-level faults are already encoded as
          // readable:false rows and never reach this path.
          if (!res.headersSent) {
            send(res, 500, JSON.stringify({ error: err.message }));
          } else {
            res.destroy(err);
          }
        });
      return;
    }
    send(res, 404, JSON.stringify({ error: 'not found' }));
  });

  await new Promise<void>((resolve) => {
    server.listen(port, '127.0.0.1', () => {
      const actual = (server.address() as AddressInfo | null)?.port ?? port;
      process.stdout.write(`LCAR query service listening on http://127.0.0.1:${actual} (archive=${archive})\n`);
      resolve();
    });
  });

  let shuttingDown = false;
  const shutdown = (signal: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    process.stderr.write(`server ${signal}: peakRssKiB=${peakRssKiB()}\n`);
    server.close(() => {
      reader.close().finally(() => process.exit(0));
    });
    // Do not hang forever if a keep-alive connection is still open.
    setTimeout(() => process.exit(0), 2000).unref();
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  process.stderr.write(`server failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
