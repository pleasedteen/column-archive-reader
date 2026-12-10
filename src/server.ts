/**
 * Long-running HTTP front-end over the same ArchiveReader.
 *
 *   node dist/server.js --archive <file.lcar> --credential-file <batch.cred> [--port 8080]
 *
 *   GET /health
 *   GET /query?service=<name>&minDurationMs=<n>
 *
 * The archive handle and the batch credential are loaded once and reused;
 * each request runs the same bounded-memory query path as the one-shot CLI.
 * A query against an unconfirmable batch answers 409 with the failure
 * receipt (zero rows), never 200.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { URL } from 'node:url';
import { ArchiveReader, BatchConfirmationError } from './reader';
import { loadCredential } from './credential';
import { failureReceipt, successReceipt } from './query-cli';

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  let archive = '';
  let port = 8080;
  let credentialHex: string | undefined;
  let credentialFile: string | undefined;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--archive') archive = args[++i];
    else if (args[i] === '--port') port = Number(args[++i]);
    else if (args[i] === '--credential') credentialHex = args[++i];
    else if (args[i] === '--credential-file') credentialFile = args[++i];
  }
  if (!archive || (!credentialHex && !credentialFile)) {
    process.stderr.write(
      'usage: server --archive <file.lcar> (--credential <64-hex> | --credential-file <batch.cred>) [--port 8080]\n',
    );
    process.exit(2);
  }

  const credential = await loadCredential({ hex: credentialHex, file: credentialFile });
  const reader = await ArchiveReader.open(archive, credential);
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
        .then((result) => send(res, 200, successReceipt(result)))
        .catch((err: Error) => {
          if (err instanceof BatchConfirmationError) {
            // Fail closed: receipt, no rows, never a 200.
            send(res, 409, failureReceipt(err));
          } else {
            send(res, 500, JSON.stringify({ error: err.message }));
          }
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
