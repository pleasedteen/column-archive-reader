/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle is opened once and reused; each request runs the same
 * bounded-memory query path as the one-shot CLI.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { URL } from 'node:url';
import { ArchiveReader, type QueryResult } from './reader';
import { writeResultJson } from './query-cli';

/**
 * Serialize a query result to a writable response, streaming large diagnostics
 * from disk instead of building the whole JSON in memory. Respects backpressure
 * so a 224 MiB diagnostic does not accumulate in the socket buffer.
 */
async function sendQueryResult(
  reader: ArchiveReader,
  result: QueryResult,
  res: ServerResponse,
): Promise<void> {
  const write = (text: string): Promise<void> =>
    new Promise<void>((resolve, reject) => {
      if (text.length === 0) return resolve();
      const done = () => {
        res.off('error', onError);
        resolve();
      };
      const onError = (err: Error): void => {
        res.off('drain', done);
        reject(err);
      };
      res.on('error', onError);
      if (res.write(text)) done();
      else res.once('drain', done);
    });
  try {
    await writeResultJson(reader, result, write);
  } catch (err) {
    res.destroy(err as Error);
    return;
  }
  res.end();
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
      reader
        .query(service, minDurationMs)
        .then((result) => {
          res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
          return sendQueryResult(reader, result, res);
        })
        .catch((err: Error) => {
          if (!res.headersSent) send(res, 500, JSON.stringify({ error: err.message }));
          else res.destroy(err);
        });
      return;
    }
    send(res, 404, JSON.stringify({ error: 'not found' }));
  });

  server.listen(port, () => {
    process.stdout.write(`LCAR query service listening on http://127.0.0.1:${port} (archive=${archive})\n`);
  });

  const shutdown = (): void => {
    server.close(() => {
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
