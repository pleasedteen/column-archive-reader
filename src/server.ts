/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle is opened once and reused; each request runs the same
 * bounded-memory query path as the one-shot CLI, and the JSON response is
 * streamed to the socket chunk by chunk, so even a ~192 MiB diagnostic value
 * (≈256 MiB of base64) never resides in the server's memory.
 *
 * On SIGINT/SIGTERM the server prints its lifetime peak RSS (VmHWM) as
 * `peakRssKiB=<n>` on stderr before exiting, so a supervising replay can
 * assert the 160 MiB budget over the whole start-to-exit lifetime.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { URL } from 'node:url';
import { ArchiveReader } from './reader';
import { streamResultJson, type JsonSink } from './serialize';
import { currentRssKiB } from './query-cli';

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

  // Queries are streamed, but two big responses streaming concurrently would
  // still add their in-flight chunks together. Serializing the query+response
  // keeps the process peak at the single-query level no matter how many
  // clients ask at once; /health is never queued.
  let queue: Promise<unknown> = Promise.resolve();
  const enqueue = (job: () => Promise<void>): void => {
    queue = queue.then(job).catch((err) => {
      process.stderr.write(`query job failed: ${(err as Error)?.stack ?? err}\n`);
    });
  };

  const runQuery = async (service: string, minDurationMs: number, res: ServerResponse): Promise<void> => {
    // A persistent no-op error listener keeps a mid-stream client disconnect
    // from crashing the process between writes. The write callback only
    // fires once the chunk is flushed, which is also what makes the
    // serializer's reusable scratch buffer safe.
    res.on('error', () => {});
    const sink: JsonSink = {
      write(chunk: string | Buffer): Promise<void> {
        return new Promise((resolve, reject) => {
          res.write(chunk, (err?: Error | null) => (err ? reject(err) : resolve()));
        });
      },
    };
    let result;
    try {
      result = await reader.query(service, minDurationMs);
    } catch (err) {
      send(res, 500, JSON.stringify({ error: (err as Error).message }));
      return;
    }
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    try {
      await streamResultJson(result, reader, sink);
      res.end();
    } catch (err) {
      // Headers are already gone; the only honest signal left is to
      // abort the connection.
      res.destroy(err as Error);
    }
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
      enqueue(() => runQuery(service, minDurationMs, res));
      return;
    }
    send(res, 404, JSON.stringify({ error: 'not found' }));
  });

  server.listen(port, () => {
    const addr = server.address();
    const actualPort = typeof addr === 'object' && addr ? addr.port : port;
    process.stdout.write(
      `LCAR query service listening on http://127.0.0.1:${actualPort} (archive=${archive})\n`,
    );
  });

  let shuttingDown = false;
  const shutdown = (): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    server.close(() => {
      reader.close().finally(() => {
        process.stderr.write(`peakRssKiB=${currentRssKiB()}\n`);
        process.exit(0);
      });
    });
    // Do not wait on idle keep-alive sockets; in-flight responses already
    // finished by the time the supervisor asks us to stop.
    server.closeAllConnections();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  process.stderr.write(`server failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
