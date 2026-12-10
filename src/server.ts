/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle is opened once and reused; each request runs the same
 * bounded-memory streaming query as the one-shot CLI. The JSON answer —
 * including a 224 MiB diagnostic value — is produced in 1 MiB base64 windows
 * and pushed through a back-pressured response, so the resident set stays
 * bounded regardless of answer size. On SIGTERM/SIGINT the process reports its
 * lifetime peak RSS (/proc VmHWM) before exiting.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFileSync } from 'node:fs';
import { URL } from 'node:url';
import { ArchiveReader, type StreamSink } from './reader';

function peakRssKiB(): number {
  try {
    const status = readFileSync('/proc/self/status', 'utf8');
    const m = status.match(/^VmHWM:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

function responseSink(res: ServerResponse): StreamSink {
  // A single persistent error listener; attaching one per write would trip
  // the EventEmitter leak warning across a multi-million-byte answer.
  return {
    write(chunk: string | Buffer): Promise<void> {
      return new Promise((resolve, reject) => {
        const onError = (err: Error): void => reject(err);
        if (res.listenerCount('error') === 0) res.on('error', onError);
        if (res.write(chunk)) resolve();
        else res.once('drain', () => resolve());
      });
    },
  };
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  let archive = '';
  let port = 0; // 0 = pick a free ephemeral port when the caller omits one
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
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      reader
        .streamQueryJson(service, minDurationMs, responseSink(res))
        .then(() => res.end())
        .catch((err: Error) => {
          // Headers may already be partially written; best-effort failure.
          res.destroy(err);
        });
      return;
    }
    send(res, 404, JSON.stringify({ error: 'not found' }));
  });

  server.listen(port, '127.0.0.1', () => {
    const addr = server.address();
    const actual = typeof addr === 'object' && addr ? addr.port : port;
    process.stdout.write(
      `LCAR query service listening on http://127.0.0.1:${actual} (archive=${archive})\n`,
    );
  });

  const shutdown = (): void => {
    server.close(() => {
      process.stderr.write(`peakRssKiB=${peakRssKiB()}\n`);
      reader.close().finally(() => process.exit(0));
    });
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  process.stderr.write(`server failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
