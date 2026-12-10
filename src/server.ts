/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle is opened once and reused; each request runs the same
 * bounded-memory query path as the one-shot CLI and streams its JSON response,
 * so even a single ~224 MiB diagnostic is returned in full without the value
 * ever being held whole in memory (chunked transfer encoding).
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { spawn } from 'node:child_process';
import { URL } from 'node:url';
import { ArchiveReader } from './reader';
import { streamQueryJson } from './serialize';

/**
 * Cap the V8 old generation for the long-running process. Query working data
 * is tiny (a few MiB); without a cap, freed-but-uncollected pages can let RSS
 * drift toward the budget across many requests. The cap keeps peak RSS
 * comfortably below 160 MiB while leaving ample headroom, and may be overridden
 * with LCAR_MAX_OLD_SPACE_MB (set to "0" to disable the cap entirely).
 */
const DEFAULT_MAX_OLD_SPACE_MB = 96;
let respawned = false;

function ensureHeapCap(argv: string[]): void {
  if (process.env.LCAR_MAX_OLD_SPACE_MB === '0') return;
  if (process.execArgv.some((a) => a.startsWith('--max-old-space-size'))) return;
  const mb = Number(process.env.LCAR_MAX_OLD_SPACE_MB ?? DEFAULT_MAX_OLD_SPACE_MB);
  if (!Number.isFinite(mb) || mb <= 0) return;
  respawned = true;
  const child = spawn(process.execPath, [`--max-old-space-size=${mb}`, __filename, ...argv], {
    stdio: 'inherit',
    env: process.env,
  });
  child.on('exit', (code, signal) => {
    if (signal) process.kill(process.pid, signal);
    else process.exit(code ?? 0);
  });
  // Forward termination signals so graceful shutdown still works.
  for (const sig of ['SIGINT', 'SIGTERM'] as const) {
    process.on(sig, () => child.kill(sig));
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
          // Headers go out first; the body streams with backpressure. No
          // content-length means chunked encoding, which is fine for JSON.
          res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
          try {
            await streamQueryJson(res, reader, result);
            res.end();
          } catch (err) {
            // A read failure mid-document cannot be turned into a clean JSON
            // error anymore; abort the connection and log server-side.
            process.stderr.write(`response stream failed: ${(err as Error).stack ?? err}\n`);
            res.destroy();
          }
        })
        .catch((err: Error) => sendJson(res, 500, JSON.stringify({ error: err.message })));
      return;
    }
    sendJson(res, 404, JSON.stringify({ error: 'not found' }));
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

if (require.main === module) {
  // Re-exec once under the bounded heap unless the cap was provided/disabled.
  ensureHeapCap(process.argv.slice(2));
}

if (!respawned) {
  main().catch((err) => {
    process.stderr.write(`server failed: ${err.stack ?? err}\n`);
    process.exit(1);
  });
}
