/**
 * Run query-cli.js as a fresh short-lived Node process and measure the peak
 * RSS both from the process's own VmHWM line and from a parent poll of
 * /proc/<pid>/status VmRSS. Mirrors the measurement used by replay.ts so the
 * 160 MiB per-process guarantee is independently observable.
 */
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import path from 'node:path';

export interface QueryJson {
  totalRows: number;
  skippedRows: number;
  rows: {
    row: number;
    class: 'hit' | 'review';
    serviceName: string | null;
    durationMs: number | null;
    diag: { readable: boolean; dataBase64?: string };
  }[];
  poisonedPages: { columnId: number; firstRow: number; rowCount: number; reason: string }[];
}

export interface QueryRunOutcome {
  label: string;
  archive: string;
  result: QueryJson;
  selfPeakKiB: number;
  sampledPeakKiB: number;
  peakKiB: number;
  elapsedMs: number;
  exitCode: number;
  stderr: string;
}

async function readVmRssKib(pid: number): Promise<number> {
  try {
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const m = status.match(/^VmRSS:\s+(\d+)\s+kB/m);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0;
  }
}

export function runQueryProcess(
  label: string,
  archive: string,
  service: string,
  minDurationMs: number,
): Promise<QueryRunOutcome> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const child = spawn(
      process.execPath,
      [
        path.join(__dirname, 'query-cli.js'),
        '--archive',
        archive,
        '--service',
        service,
        '--min-duration-ms',
        String(minDurationMs),
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let stderr = '';
    let sampledPeak = 0;
    const poll = setInterval(() => {
      void readVmRssKib(child.pid ?? -1).then((rss) => {
        if (rss > sampledPeak) sampledPeak = rss;
      });
    }, 20);

    child.stdout.on('data', (d: Buffer) => (stdout += d.toString('utf8')));
    child.stderr.on('data', (d: Buffer) => (stderr += d.toString('utf8')));
    child.on('error', (err) => {
      clearInterval(poll);
      reject(err);
    });
    child.on('close', (code) => {
      clearInterval(poll);
      const elapsedMs = Date.now() - started;
      let result: QueryJson;
      try {
        result = JSON.parse(stdout) as QueryJson;
      } catch (err) {
        reject(
          new Error(
            `${label}: cannot parse query output: ${(err as Error).message}\nstderr: ${stderr}\nstdout head: ${stdout.slice(0, 500)}`,
          ),
        );
        return;
      }
      const peakLine = stderr.match(/peakRssKiB=(\d+)/);
      const selfPeakKiB = peakLine ? Number(peakLine[1]) : 0;
      resolve({
        label,
        archive,
        result,
        selfPeakKiB,
        sampledPeakKiB: sampledPeak,
        peakKiB: Math.max(selfPeakKiB, sampledPeak),
        elapsedMs,
        exitCode: code ?? -1,
        stderr,
      });
    });
  });
}

export function mib(kib: number): string {
  return (kib / 1024).toFixed(1) + ' MiB';
}
