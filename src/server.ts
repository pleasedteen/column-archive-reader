/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle is opened once and reused; each request runs the same
 * bounded-memory query path as the one-shot CLI. The JSON body is streamed
 * straight onto the socket with backpressure: a client that reads slowly only
 * stalls the writer (one 1 MiB chunk in flight), it never makes the server
 * buffer a 200 MiB diagnostic or its base64 form.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { URL } from 'node:url';
import { ArchiveReader } from './reader';
import { writeQueryJson } from './serialize';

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
  const sendJson = (res: ServerResponse, code: number, body: string): void => {
    res.writeHead(code, { 'content-type': 'application/json; charset=utf-8' });
    res.end(body);
  };

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/health') {
      sendJson(res, 200, JSON.stringify({ ok: true }));
      return;
    }
    if (req.method === 'GET' && url.pathname === '/query') {
      const service = url.searchParams.get('service') ?? '';
      const minDurationMs = Number(url.searchParams.get('minDurationMs') ?? NaN);
      if (!service || !Number.isFinite(minDurationMs)) {
        sendJson(res, 400, JSON.stringify({ error: 'query requires service and numeric minDurationMs' }));
        return;
      }
      reader
        .query(service, minDurationMs)
        .then(async (result) => {
          res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
          // Every write resolves only once the socket has accepted (or drained)
          // the bytes, so slow consumers bound the in-flight memory naturally.
          const write = (chunk: string): Promise<void> =>
            new Promise((resolve, reject) => {
              if (!res.write(chunk)) {
                res.once('drain', () => resolve());
                res.once('error', reject);
              } else {
                resolve();
              }
            });
          await writeQueryJson(reader, result, write);
          res.end();
        })
        .catch((err: Error) => {
          if (res.headersSent) res.destroy(err);
          else sendJson(res, 500, JSON.stringify({ error: err.message }));
        });
      // A client disconnecting mid-stream must not leave a dangling query.
      res.on('error', () => {
        /* socket error (e.g. client gone); response already aborted */
      });
      return;
    }
    sendJson(res, 404, JSON.stringify({ error: 'not found' }));
  });

  server.listen(port, () => {
    process.stdout.write(`LCAR query service listening on http://127.0.0.1:${port} (archive=${archive})\n`);
  });

  const shutdown = (): void => {
    // Stop accepting and release any in-flight keep-alive connections so the
    // short-lived replay process can exit promptly after its request.
    server.close(() => {
      server.closeAllConnections?.();
      reader.close().finally(() => process.exit(0));
    });
    server.closeAllConnections?.();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  process.stderr.write(`server failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
