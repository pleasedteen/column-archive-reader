/**
 * LCAR compact diagnostic codec — CODEC_PACKED_DIAG (4), column 2 only.
 *
 * Lossless prefix/tail packing. A source BLOB_TABLE page holds N arbitrary
 * blobs D_i. The packer splits every blob at `cut_i = max(0, |D_i| - W)`
 * (W = tail window, default 256):
 *
 *   D_i = P[g_i] + T_i
 *
 * where rows with identical leading bytes form a group whose prefix P[g] is
 * stored once in a dictionary, and T_i is the row's trailing suffix (for the
 * target workload: exactly the unique final 256 bytes of each of ~60k
 * diagnostics, while the ~3.5 KiB leading part is one of four prefixes).
 *
 * Packed payload layout (all integers little-endian):
 *
 *   u32  packedMagic = 'LPCK' (0x4B43504C)
 *   u32  version = 1
 *   u32  n                 row count
 *   u32  groupCount P      dictionary entries
 *   u32  tailWindow W      decomposition window used by the packer
 *   u64  origTotalBytes    sum of every original blob length
 *   u32  metaTableBytes    always n * 8
 *   dictionary section, P repeats:
 *     u32 prefixLen; bytes prefix[prefixLen]
 *   metadata table, n * 8 bytes, per row:
 *     u32 prefixId           index into the dictionary
 *     u32 origLen            original blob length |D_i|
 *   tail offset table: u32[n+1], offsets[i] = start of row i suffix inside
 *     the tail region; offsets[n] = total tail region length
 *   tail region: T_0 || T_1 || ... || T_{n-1}
 *
 * The reader validates not just the frame CRC but every structural invariant
 * (magic/version, table bounds, monotonic offsets, per-row tail lengths equal
 * to origLen - dictionary prefix length, and the offset-table end matching
 * the physical tail region). A truncated tail — even one whose frame CRC was
 * recomputed after truncation — fails these checks and poisons the whole
 * covered column segment, exactly as a CRC failure would.
 */

export const PACKED_MAGIC = 0x4b43504c; // 'L','P','C','K' little-endian
export const PACKED_VERSION = 1;
export const PACKED_HEADER_SIZE = 32;
export const PACKED_META_RECORD_SIZE = 8;
export const DEFAULT_TAIL_WINDOW = 256;

export interface PackedPage {
  payload: Buffer;
  n: number;
  groupCount: number;
  tailWindow: number;
  origTotalBytes: number;
  /** Dictionary prefix bytes; each is a view into `payload`. */
  prefixes: Buffer[];
  prefixId: Uint32Array;
  origLen: Uint32Array;
  tailOffsets: Uint32Array;
  /** Offset of the tail region start relative to payload start. */
  tailStart: number;
}

/** Strictly parse and validate a packed payload; throws on any inconsistency. */
export function parsePackedPayload(payload: Buffer, expectedN?: number): PackedPage {
  if (payload.length < PACKED_HEADER_SIZE) {
    throw new Error('packed diag payload truncated (short header)');
  }
  if (payload.readUInt32LE(0) !== PACKED_MAGIC) {
    throw new Error('packed diag magic mismatch');
  }
  const version = payload.readUInt32LE(4);
  if (version !== PACKED_VERSION) throw new Error(`unsupported packed diag version ${version}`);
  const n = payload.readUInt32LE(8);
  const groupCount = payload.readUInt32LE(12);
  const tailWindow = payload.readUInt32LE(16);
  const origTotalBytes = Number(payload.readBigUInt64LE(20));
  const metaTableBytes = payload.readUInt32LE(28);

  if (expectedN !== undefined && n !== expectedN) {
    throw new Error(`packed diag row count ${n} disagrees with catalog/frame ${expectedN}`);
  }
  if (n === 0) throw new Error('packed diag page has zero rows');
  if (groupCount === 0) throw new Error('packed diag page has no prefix groups');
  if (origTotalBytes > payload.length * 256 + 1) {
    // Logical size may exceed physical (compression), but a nonsense u64 must
    // not drive allocation/arithmetic.
    throw new Error('packed diag declared original total is implausible');
  }
  const expectedMetaBytes = n * PACKED_META_RECORD_SIZE;
  if (metaTableBytes !== expectedMetaBytes) {
    throw new Error(`packed diag metadata size ${metaTableBytes} != ${expectedMetaBytes}`);
  }

  let pos = PACKED_HEADER_SIZE;
  const prefixes: Buffer[] = new Array(groupCount);
  let dictBytes = 0;
  for (let g = 0; g < groupCount; g++) {
    if (pos + 4 > payload.length) throw new Error('packed prefix dictionary truncated');
    const prefixLen = payload.readUInt32LE(pos);
    pos += 4;
    if (prefixLen > payload.length || pos + prefixLen > payload.length) {
      throw new Error(`packed prefix group ${g} length ${prefixLen} exceeds payload`);
    }
    prefixes[g] = payload.subarray(pos, pos + prefixLen);
    pos += prefixLen;
    dictBytes += 4 + prefixLen;
  }

  const metaStart = pos;
  if (metaStart + metaTableBytes > payload.length) {
    throw new Error('packed per-row metadata table truncated');
  }
  const prefixId = new Uint32Array(n);
  const origLen = new Uint32Array(n);
  let sumOrig = 0;
  for (let i = 0; i < n; i++) {
    const at = metaStart + i * PACKED_META_RECORD_SIZE;
    const pid = payload.readUInt32LE(at);
    const len = payload.readUInt32LE(at + 4);
    if (pid >= groupCount) throw new Error(`packed row ${i} references unknown prefix group ${pid}`);
    if (len < prefixes[pid].length) {
      throw new Error(`packed row ${i} original length ${len} shorter than its prefix ${prefixes[pid].length}`);
    }
    prefixId[i] = pid;
    origLen[i] = len;
    sumOrig += len;
  }
  if (sumOrig !== origTotalBytes) {
    throw new Error(`packed origTotal ${origTotalBytes} does not match per-row lengths ${sumOrig}`);
  }
  pos = metaStart + metaTableBytes;

  const offTableBytes = 4 * (n + 1);
  if (pos + offTableBytes > payload.length) {
    throw new Error('packed tail offset table truncated');
  }
  const tailOffsets = new Uint32Array(n + 1);
  for (let i = 0; i <= n; i++) tailOffsets[i] = payload.readUInt32LE(pos + i * 4);
  const tailStart = pos + offTableBytes;
  const tailAvail = payload.length - tailStart;
  if (tailAvail < 0) throw new Error('packed tail region outside payload');

  // Offset table invariants.
  if (tailOffsets[0] !== 0) throw new Error('packed tail offset table must start at 0');
  let declaredTailTotal = 0;
  for (let i = 0; i < n; i++) {
    const s = tailOffsets[i];
    const e = tailOffsets[i + 1];
    if (e < s) throw new Error(`packed tail offsets not monotonic at row ${i}`);
    if (e > tailAvail) {
      throw new Error(
        `packed tail truncated: row ${i} tail ends at ${e} but tail region has only ${tailAvail} bytes`,
      );
    }
    const pid = prefixId[i];
    const expectedTail = origLen[i] - prefixes[pid].length;
    const actualTail = e - s;
    if (actualTail !== expectedTail) {
      throw new Error(
        `packed row ${i} tail length ${actualTail} disagrees with origLen/prefix ${expectedTail} ` +
          '(tail records incomplete or metadata inconsistent)',
      );
    }
    declaredTailTotal += expectedTail;
  }
  if (tailOffsets[n] !== declaredTailTotal) {
    throw new Error('packed tail offset table end does not match sum of per-row tails');
  }
  if (tailOffsets[n] !== tailAvail) {
    throw new Error(
      `packed page tail truncated: offset table declares ${tailOffsets[n]} tail bytes, ` +
        `payload boundary provides ${tailAvail}`,
    );
  }

  return {
    payload,
    n,
    groupCount,
    tailWindow,
    origTotalBytes,
    prefixes,
    prefixId,
    origLen,
    tailOffsets,
    tailStart,
  };
}

/** Reconstruct one original blob D_i = P[g_i] + T_i (exact, binary-safe). */
export function reconstructPackedRow(page: PackedPage, i: number): Buffer {
  if (i < 0 || i >= page.n) throw new Error(`packed row index ${i} out of range`);
  const pid = page.prefixId[i];
  const prefix = page.prefixes[pid];
  const s = page.tailOffsets[i];
  const e = page.tailOffsets[i + 1];
  const tail = page.payload.subarray(page.tailStart + s, page.tailStart + e);
  const out = Buffer.allocUnsafe(prefix.length + tail.length);
  prefix.copy(out, 0);
  tail.copy(out, prefix.length);
  return out;
}

/**
 * Parse a source BLOB_TABLE payload and pack it into a CODEC_PACKED_DIAG
 * payload. The source payload layout is `u32[n+1] offsets` followed by the
 * value region (offsets relative to that region), exactly as LCAR v1 defines.
 * Throws if the source table is malformed.
 */
export function packBlobPayload(sourcePayload: Buffer, n: number, tailWindow: number): Buffer {
  const offsetsBytes = 4 * (n + 1);
  if (offsetsBytes > sourcePayload.length) throw new Error('source blob offset table truncated');
  const valuesLen = sourcePayload.length - offsetsBytes;
  const offsets = new Uint32Array(n + 1);
  for (let i = 0; i <= n; i++) offsets[i] = sourcePayload.readUInt32LE(i * 4);
  let prev = 0;
  for (let i = 0; i <= n; i++) {
    const v = offsets[i];
    if (v < prev || v > valuesLen) throw new Error('source blob offsets out of bounds or non-monotonic');
    prev = v;
  }
  if (prev !== valuesLen) throw new Error('source blob offset table end mismatch');

  // Group rows by the exact leading bytes kept as the dictionary prefix.
  // latin1 is a byte<->code-unit 1:1 mapping, so transient Map keys compare
  // binary content exactly (including NUL bytes). Only distinct prefixes are
  // retained as keys; per-row key strings are short-lived.
  const groups = new Map<string, { id: number; prefix: Buffer; len: number }>();
  const rowPrefixId = new Uint32Array(n);
  const rowOrigLen = new Uint32Array(n);
  const rowCut = new Uint32Array(n);
  let origTotal = 0;
  for (let i = 0; i < n; i++) {
    const start = offsets[i];
    const end = offsets[i + 1];
    const len = end - start;
    rowOrigLen[i] = len;
    origTotal += len;
    const cut = Math.max(0, len - tailWindow);
    rowCut[i] = cut;
    const prefixView = sourcePayload.subarray(offsetsBytes + start, offsetsBytes + start + cut);
    const key = prefixView.toString('latin1');
    let g = groups.get(key);
    if (!g) {
      g = { id: groups.size, prefix: prefixView, len: cut };
      groups.set(key, g);
    } else if (g.len !== cut) {
      // Equal latin1 keys imply equal string length == byte length; this is
      // a defensive invariant.
      throw new Error('internal: prefix group length mismatch');
    }
    rowPrefixId[i] = g.id;
  }
  const groupList = [...groups.values()].sort((a, b) => a.id - b.id);
  const groupCount = groupList.length;

  const dictSectionSize = groupList.reduce((acc, g) => acc + 4 + g.prefix.length, 0);
  const metaBytes = n * PACKED_META_RECORD_SIZE;
  const offTableBytes = 4 * (n + 1);
  let tailRegionSize = 0;
  for (let i = 0; i < n; i++) {
    tailRegionSize += rowOrigLen[i] - groupList[rowPrefixId[i]].prefix.length;
  }
  const totalLen = PACKED_HEADER_SIZE + dictSectionSize + metaBytes + offTableBytes + tailRegionSize;
  const out = Buffer.allocUnsafe(totalLen);

  out.writeUInt32LE(PACKED_MAGIC, 0);
  out.writeUInt32LE(PACKED_VERSION, 4);
  out.writeUInt32LE(n, 8);
  out.writeUInt32LE(groupCount, 12);
  out.writeUInt32LE(tailWindow >>> 0, 16);
  out.writeBigUInt64LE(BigInt(origTotal), 20);
  out.writeUInt32LE(metaBytes, 28);

  let pos = PACKED_HEADER_SIZE;
  for (const g of groupList) {
    out.writeUInt32LE(g.prefix.length, pos);
    pos += 4;
    g.prefix.copy(out, pos);
    pos += g.prefix.length;
  }
  const metaStart = pos;
  for (let i = 0; i < n; i++) {
    out.writeUInt32LE(rowPrefixId[i], metaStart + i * PACKED_META_RECORD_SIZE);
    out.writeUInt32LE(rowOrigLen[i], metaStart + i * PACKED_META_RECORD_SIZE + 4);
  }
  pos = metaStart + metaBytes;

  const offTableStart = pos;
  let tailCursor = 0;
  for (let i = 0; i < n; i++) {
    out.writeUInt32LE(tailCursor >>> 0, offTableStart + i * 4);
    tailCursor += rowOrigLen[i] - groupList[rowPrefixId[i]].prefix.length;
  }
  out.writeUInt32LE(tailCursor >>> 0, offTableStart + n * 4);
  pos = offTableStart + offTableBytes;
  const tailStart = pos;

  // Copy each row's suffix (bytes after its dictionary prefix) into the tail
  // region in row order.
  let dst = tailStart;
  for (let i = 0; i < n; i++) {
    const pid = rowPrefixId[i];
    const prefixLen = groupList[pid].prefix.length;
    const srcStart = offsetsBytes + offsets[i] + prefixLen;
    const srcEnd = offsetsBytes + offsets[i + 1];
    const tailLen = srcEnd - srcStart;
    if (tailLen < 0) throw new Error('internal: negative packed tail');
    if (tailLen > 0) sourcePayload.copy(out, dst, srcStart, srcEnd);
    dst += tailLen;
  }
  if (dst !== totalLen) throw new Error('internal: packed payload length drift');

  // Self-check: the produced payload must parse and every row must reconstruct
  // byte-identically. This keeps the packer honest on every input.
  const check = parsePackedPayload(out, n);
  for (let i = 0; i < n; i++) {
    const restored = reconstructPackedRow(check, i);
    const s = offsets[i];
    const e = offsets[i + 1];
    if (!restored.equals(sourcePayload.subarray(offsetsBytes + s, offsetsBytes + e))) {
      throw new Error(`internal: packed round-trip mismatch at row ${i}`);
    }
  }
  return out;
}
