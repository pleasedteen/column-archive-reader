/**
 * End-to-end verification for LCAR lossless compaction.
 *
 *   npm run build && npm run compact-replay -- --data-dir ./lcar-compact
 *
 * With no pre-existing source it generates the task's reference workload
 * (66k rows; ~60k diagnostics on one ~224 MiB page built from four shared
 * prefixes with unique 256-byte tails; all other pages <= ~5 MiB), then:
 *
 *   1. compacts the source into ONE file (node dist/compact.js library path),
 *      asserting the compacted archive is <= 32 MiB and the big diag page was
 *      encoded with the prefix/tail codec;
 *   2. runs the SAME existing query-cli in three fresh processes:
 *        S: source archive      (losslessness reference)
 *        A: compact intact       (the required "完好轮")
 *        B: compact + tail-truncated page with repaired CRC/catalog
 *                               (the required "损坏轮");
 *   3. reconciles S vs A row by row (service/class/duration/diag bytes must
 *      be identical — compaction is lossless and the compact file is read by
 *      the unchanged query entry point);
 *   4. asserts B reports exactly the original big page segment as poisoned
 *      (column 2, firstRow 1, rowCount 60000) even though its CRC matches,
 *      while every row outside that segment (row-0 empty anchor and the tail
 *      diag page) keeps exact readable diagnostics;
 *   5. measures each query process peak RSS (self VmHWM + parent VmRSS
 *      polling) and fails if either required round exceeds 160 MiB;
 *   6. asserts both rounds return only a few dozen rows.
 */
import { mkdir, rm, stat } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { compactArchive } from './compact';
import { buildTailTruncatedCopy } from './compact-corrupt';
import { DEFAULT_STRUCT_OPTIONS, generateStructuredArchive, type StructGenOptions } from './structgen';
import { runQueryProcess, mib, type QueryJson } from './query-run';

const RSS_LIMIT_KIB = 160 * 1024;
const COMPACT_LIMIT_BYTES = 32 * 1024 * 1024;

interface Args {
  dataDir: string;
  source: string | null;
  service: string;
  minDurationMs: number;
  truncateBytes: number;
  clean: boolean;
  struct: StructGenOptions;
}

function parseArgs(): Args {
  const args = process.argv.slice(2);
  let dataDir = path.join(process.cwd(), 'lcar-compact');
  let source: string | null = null;
  let service = DEFAULT_STRUCT_OPTIONS.targetService;
  let minDurationMs = DEFAULT_STRUCT_OPTIONS.minDurationMs;
  let truncateBytes = 4096;
  let clean = false;
  const struct: StructGenOptions = { ...DEFAULT_STRUCT_OPTIONS };
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--data-dir') dataDir = args[++i];
    else if (a === '--source') source = args[++i];
    else if (a === '--service') service = args[++i];
    else if (a === '--min-duration-ms') minDurationMs = Number(args[++i]);
    else if (a === '--truncate-bytes') truncateBytes = Number(args[++i]);
    else if (a === '--clean') clean = true;
    else if (a === '--rows') struct.rows = Number(args[++i]);
    else if (a === '--big-mib') struct.bigPageMiB = Number(args[++i]);
    else if (a === '--prefix-groups') struct.prefixGroups = Number(args[++i]);
    else if (a === '--tail-bytes') struct.tailBytes = Number(args[++i]);
  }
  return { dataDir, source, service, minDurationMs, truncateBytes, clean, struct };
}

function assert(cond: boolean, failures: string[], message: string): void {
  if (!cond) failures.push(message);
}

function compareRows(a: QueryJson['rows'], b: QueryJson['rows'], label: string, failures: string[]): void {
  assert(a.length === b.length, failures, `${label}: row count ${a.length} != ${b.length}`);
  const n = Math.min(a.length, b.length);
  let mismatches = 0;
  for (let i = 0; i < n; i++) {
    const x = a[i];
    const y = b[i];
    if (
      x.row !== y.row ||
      x.class !== y.class ||
      x.serviceName !== y.serviceName ||
      x.durationMs !== y.durationMs ||
      x.diag.readable !== y.diag.readable ||
      (x.diag.readable && (x.diag.dataBase64 ?? '') !== (y.diag.dataBase64 ?? ''))
    ) {
      mismatches++;
      if (mismatches <= 10) {
        failures.push(
          `${label}: row mismatch at position ${i}: row ${x.row} vs ${y.row} ` +
            `(${x.class}/${x.diag.readable} vs ${y.class}/${y.diag.readable})`,
        );
      }
    }
  }
  if (mismatches > 10) failures.push(`${label}: ${mismatches} row mismatches total`);
}

async function fileSize(p: string): Promise<number> {
  return (await stat(p)).size;
}

async function main(): Promise<void> {
  const t0 = Date.now();
  const args = parseArgs();
  await mkdir(args.dataDir, { recursive: true });
  const sourcePath = args.source ?? path.join(args.dataDir, 'structured.lcar');
  const compactPath = path.join(args.dataDir, 'compact.lcar');
  const corruptPath = path.join(args.dataDir, 'compact-tail-trunc.lcar');

  const failures: string[] = [];
  process.stdout.write('=== LCAR compact reconciliation replay ===\n');
  process.stdout.write(`data dir: ${args.dataDir}\n`);

  // ---- 1. Source workload -------------------------------------------------
  let sourceGenerated = false;
  if (!existsSync(sourcePath)) {
    process.stdout.write('[1/5] generating structured source archive (four prefixes + 256B tails) ...\n');
    const tg = Date.now();
    const summary = await generateStructuredArchive(sourcePath, args.struct);
    sourceGenerated = true;
    process.stdout.write(
      `      source=${(summary.bytes / 1024 / 1024).toFixed(1)} MiB, pages=${summary.pages}, ` +
        `big diag page rows=${summary.bigDiagPage.firstRow}+${summary.bigDiagPage.rowCount} ` +
        `raw=${(summary.bigDiagPage.rawBytes / 1024 / 1024).toFixed(1)} MiB ` +
        `(prefix ${summary.shape.prefixLen}B x${summary.shape.prefixGroups} + tail ${summary.shape.tailBytes}B), ` +
        `${Date.now() - tg} ms\n`,
    );
  } else {
    process.stdout.write(`[1/5] reusing existing source archive: ${sourcePath}\n`);
  }
  const sourceBytes = await fileSize(sourcePath);
  process.stdout.write(`      source file size: ${(sourceBytes / 1024 / 1024).toFixed(2)} MiB\n`);
  if (sourceGenerated && args.struct.rows === DEFAULT_STRUCT_OPTIONS.rows) {
    assert(sourceBytes >= 200 * 1024 * 1024, failures, `reference workload should be ~224 MiB, got ${sourceBytes}`);
  }

  // ---- 2. Compaction ------------------------------------------------------
  process.stdout.write('[2/5] lossless compaction ...\n');
  const tc = Date.now();
  const compactSummary = await compactArchive(sourcePath, compactPath, { tailWindow: args.struct.tailBytes });
  const compactBytes = compactSummary.outputBytes;
  process.stdout.write(
    `      ${(compactSummary.inputBytes / 1024 / 1024).toFixed(2)} MiB -> ` +
      `${(compactBytes / 1024 / 1024).toFixed(2)} MiB (ratio ${(compactSummary.ratio * 100).toFixed(1)}%), ` +
      `${compactSummary.packedPages} packed / ${compactSummary.passthroughPages} passthrough pages, ` +
      `${Date.now() - tc} ms\n`,
  );
  for (const r of compactSummary.pageReports) {
    if (r.columnId === 2) {
      process.stdout.write(
        `      diag segment firstRow=${r.firstRow} n=${r.rowCount}: codec ${r.sourceCodec}->${r.outputCodec} ` +
          `payload ${(r.sourcePayloadLen / 1024 / 1024).toFixed(2)} MiB -> ${(r.outputPayloadLen / 1024 / 1024).toFixed(2)} MiB` +
          (r.prefixGroups !== undefined ? ` groups=${r.prefixGroups}` : '') + '\n',
      );
    }
  }
  assert(compactBytes <= COMPACT_LIMIT_BYTES, failures, `compact archive ${compactBytes} bytes exceeds 32 MiB`);
  const packedDiagReports = compactSummary.pageReports.filter((r) => r.outputCodec === 4 && r.columnId === 2);
  assert(packedDiagReports.length >= 1, failures, 'expected at least one prefix/tail-packed diag page (codec 4)');
  const bigPacked = packedDiagReports.slice().sort((a, b) => b.rowCount - a.rowCount)[0];

  // ---- 3. Build the tail-truncated + CRC-repaired corruption --------------
  process.stdout.write(`[3/5] building tail-truncated compact copy (-${args.truncateBytes} B, CRC/catalog repaired) ...\n`);
  const plan = await buildTailTruncatedCopy(compactPath, corruptPath, args.truncateBytes);
  process.stdout.write(
    `      target diag segment firstRow=${plan.target.firstRow} n=${plan.target.rowCount}; ` +
      `payload ${plan.originalPayloadLen} -> ${plan.newPayloadLen}; crc=0x${plan.repairedPageCrc32.toString(16)}\n`,
  );
  assert(
    plan.target.firstRow === bigPacked.firstRow && plan.target.rowCount === bigPacked.rowCount,
    failures,
    'truncation target should be the largest packed diag segment',
  );

  // ---- 4. Three fresh query processes -------------------------------------
  process.stdout.write('[4/5] running queries in fresh processes (source reference / compact intact / compact truncated) ...\n');
  const roundS = await runQueryProcess('S source', sourcePath, args.service, args.minDurationMs);
  const roundA = await runQueryProcess('A compact-intact', compactPath, args.service, args.minDurationMs);
  const roundB = await runQueryProcess('B compact-tail-trunc', corruptPath, args.service, args.minDurationMs);
  for (const r of [roundS, roundA, roundB]) {
    assert(r.exitCode === 0, failures, `${r.label}: query exited ${r.exitCode}\n${r.stderr.slice(-800)}`);
    const sorted = r.result.rows.every((row, i) => i === 0 || r.result.rows[i - 1].row < row.row);
    assert(sorted, failures, `${r.label}: rows not sorted/unique by original row`);
  }

  process.stdout.write(
    `      S source: rows=${roundS.result.rows.length} query=${roundS.elapsedMs}ms peakRSS=${mib(roundS.peakKiB)}\n` +
      `      A intact: rows=${roundA.result.rows.length} query=${roundA.elapsedMs}ms peakRSS=${mib(roundA.peakKiB)} ` +
      `(self=${mib(roundA.selfPeakKiB)}, sampled=${mib(roundA.sampledPeakKiB)})\n` +
      `      B trunc : rows=${roundB.result.rows.length} query=${roundB.elapsedMs}ms peakRSS=${mib(roundB.peakKiB)} ` +
      `(self=${mib(roundB.selfPeakKiB)}, sampled=${mib(roundB.sampledPeakKiB)})\n`,
  );

  // ---- 5. Reconcile --------------------------------------------------------
  process.stdout.write('[5/5] reconciling ...\n\n');

  // Losslessness: query on the compacted file must equal the source archive.
  compareRows(roundS.result.rows, roundA.result.rows, 'S(source) vs A(compact)', failures);
  assert(roundA.result.poisonedPages.length === 0, failures, `intact compact round reported faults: ${JSON.stringify(roundA.result.poisonedPages)}`);
  assert(
    roundA.result.rows.length >= 10 && roundA.result.rows.length <= 99,
    failures,
    `intact compact round expected dozens of rows, got ${roundA.result.rows.length}`,
  );
  assert(
    roundB.result.rows.length >= 10 && roundB.result.rows.length <= 199,
    failures,
    `corrupt compact round expected dozens of rows, got ${roundB.result.rows.length}`,
  );

  // RSS budget for the two required rounds.
  assert(roundA.peakKiB <= RSS_LIMIT_KIB, failures, `round A peak RSS ${mib(roundA.peakKiB)} exceeds 160 MiB`);
  assert(roundB.peakKiB <= RSS_LIMIT_KIB, failures, `round B peak RSS ${mib(roundB.peakKiB)} exceeds 160 MiB`);

  // Corruption report: exactly the original big page segment, even though CRC
  // and all metadata were repaired.
  const pp = roundB.result.poisonedPages;
  assert(pp.length === 1, failures, `B should report exactly one poisoned page, got ${JSON.stringify(pp)}`);
  if (pp.length === 1) {
    const p = pp[0];
    assert(p.columnId === 2, failures, `B poisoned page column=${p.columnId}, expected diag(2)`);
    assert(p.firstRow === bigPacked.firstRow, failures, `B poisoned firstRow=${p.firstRow}, expected ${bigPacked.firstRow}`);
    assert(p.rowCount === bigPacked.rowCount, failures, `B poisoned rowCount=${p.rowCount}, expected ${bigPacked.rowCount}`);
    assert(/truncat|boundary|packed|mismatch|incomplete|outside/i.test(p.reason), failures, `B fault reason looks uninformative: ${p.reason}`);
    process.stdout.write(`      B poisoned segment: ${JSON.stringify(p)}\n`);
  }

  // Row-by-row B vs A: same classification set; big segment diags unreadable;
  // every other segment (row-0 anchor + tail diag page) exact and readable.
  const mapA = new Map(roundA.result.rows.map((r) => [r.row, r]));
  const mapB = new Map(roundB.result.rows.map((r) => [r.row, r]));
  const segStart = bigPacked.firstRow;
  const segEnd = bigPacked.firstRow + bigPacked.rowCount;
  let bigUnreadable = 0;
  let outsideReadable = 0;
  const notes: string[] = [];
  for (const a of roundA.result.rows) {
    const b = mapB.get(a.row);
    assert(!!b, failures, `row ${a.row}: missing from corrupt round`);
    if (!b) continue;
    assert(b.class === a.class, failures, `row ${a.row}: class changed ${a.class} -> ${b.class} (only diag page was corrupted)`);
    const inBig = a.row >= segStart && a.row < segEnd;
    if (inBig) {
      if (!b.diag.readable) bigUnreadable++;
      else failures.push(`row ${a.row}: truncated packed segment row still reported readable`);
      if (a.diag.readable && !b.diag.readable) notes.push(`row ${a.row}: big-segment diag -> UNREADABLE`);
    } else {
      if (b.diag.readable && b.diag.dataBase64 === a.diag.dataBase64) outsideReadable++;
      else failures.push(`row ${a.row}: outside corrupted segment must stay exact-readable (A readable=${a.diag.readable}, B readable=${b.diag.readable})`);
      if (a.row === 0) {
        assert(a.diag.readable && a.diag.dataBase64 === '', failures, 'row 0 anchor must be readable empty in intact compact round');
        assert(b.diag.readable && b.diag.dataBase64 === '', failures, 'row 0 empty anchor must survive truncation round');
        notes.push('row 0: empty 0B diag still readable');
      } else {
        notes.push(`row ${a.row}: outside segment diag preserved (${a.diag.dataBase64 === '' ? '0B' : Buffer.from(a.diag.dataBase64!, 'base64').length + 'B'})`);
      }
    }
  }
  // No extra/missing rows beyond the same set.
  assert(mapB.size === mapA.size, failures, `B returned ${mapB.size} rows vs A ${mapA.size}`);
  assert(bigUnreadable > 0, failures, 'no big-segment returned row was marked unreadable');
  assert(outsideReadable > 0, failures, 'no outside-segment returned diagnostic survived readable');

  process.stdout.write(
    `      big-segment rows marked unreadable in B: ${bigUnreadable}; ` +
      `outside-segment rows preserved exact: ${outsideReadable}\n`,
  );
  for (const note of notes.slice(0, 12)) process.stdout.write(`      ${note}\n`);
  if (notes.length > 12) process.stdout.write(`      ... (+${notes.length - 12} more preserved rows)\n`);

  if (args.clean) await rm(corruptPath, { force: true });

  const totalMs = Date.now() - t0;
  process.stdout.write('\n--- compact replay summary ---\n');
  process.stdout.write(`compact file: ${compactPath} = ${(compactBytes / 1024 / 1024).toFixed(2)} MiB (limit 32 MiB)\n`);
  process.stdout.write(
    `round A (compact intact): rows=${roundA.result.rows.length} peakRSS=${mib(roundA.peakKiB)} query=${roundA.elapsedMs} ms\n`,
  );
  process.stdout.write(
    `round B (tail truncated): rows=${roundB.result.rows.length} peakRSS=${mib(roundB.peakKiB)} query=${roundB.elapsedMs} ms\n`,
  );
  process.stdout.write(`wall time: ${(totalMs / 1000).toFixed(2)} s\n`);

  if (failures.length > 0) {
    process.stdout.write('\nCOMPACT REPLAY FAILED:\n - ' + failures.join('\n - ') + '\n');
    process.exit(1);
  }
  process.stdout.write(
    '\nCOMPACT REPLAY PASSED: lossless compact (<=32 MiB), identical query answers, ' +
      'truncated-tail CRC-valid page reported as whole-segment unreadable with other pages intact, ' +
      'both query processes under 160 MiB RSS\n',
  );
}

main().catch((err) => {
  process.stderr.write(`compact-replay failed: ${err.stack ?? err}\n`);
  process.exit(1);
});
