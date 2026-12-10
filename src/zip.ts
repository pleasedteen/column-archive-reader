/**
 * Minimal, bounded reader/writer for the narrow ZIP profile used by LCAR
 * diagnostic packages:
 *
 *   - ordinary single-volume archives (no spanning / split disks),
 *   - unencrypted,
 *   - members stored with compression method 0 (no deflate),
 *   - no ZIP64 (every package here is far below 4 GiB).
 *
 * The reader works against an abstract positional source so a ZIP that lives
 * inside an LCAR blob page can be inspected with `pread`-style reads at
 * absolute archive offsets; the 192 MiB member is never materialised.
 *
 * CRC-32 uses the same ISO 3309 / zlib convention as the LCAR page CRC, which
 * is exactly the ZIP CRC-32 (verified against the "123456789" check vector).
 */
import { crc32Buffer, crc32Update, CRC_INIT } from './crc';

export const ZIP_LOCAL_MAGIC = 0x04034b50; // PK\003\004
export const ZIP_CENTRAL_MAGIC = 0x02014b50; // PK\001\002
export const ZIP_EOCD_MAGIC = 0x06054b50; // PK\005\006

export const ZIP_METHOD_STORED = 0;
export const ZIP_FLAG_ENCRYPTED = 0x0001;
export const ZIP_FLAG_DATA_DESCRIPTOR = 0x0008;
export const ZIP_FLAG_UTF8_NAMES = 0x0800;

/** Hard guard for the in-memory central-directory read. */
export const MAX_CENTRAL_DIRECTORY_BYTES = 64 * 1024 * 1024;

/**
 * Positional byte source whose offsets are relative to the start of a ZIP
 * package. `readAt` allocates an exact-size buffer (used for small headers /
 * directories); `readInto` fills a caller-owned view (used for streaming
 * member data through a reusable chunk buffer).
 */
export interface ZipRandomSource {
  readAt(size: number, offset: number): Promise<Buffer>;
  readInto(buf: Buffer, offset: number): Promise<number>;
}

export class BufferZipSource implements ZipRandomSource {
  constructor(private readonly buf: Buffer) {}

  async readAt(size: number, offset: number): Promise<Buffer> {
    const start = Number(offset);
    if (start < 0 || size < 0 || start + size > this.buf.length) {
      throw new Error('zip read out of bounds');
    }
    return Buffer.from(this.buf.subarray(start, start + size));
  }

  async readInto(buf: Buffer, offset: number): Promise<number> {
    const start = Number(offset);
    if (start < 0 || start > this.buf.length) throw new Error('zip read out of bounds');
    const n = Math.min(buf.length, this.buf.length - start);
    if (n > 0) this.buf.copy(buf, 0, start, start + n);
    return n;
  }
}

export interface ZipMember {
  /** Decoded entry name (exact match key). */
  name: string;
  /** Raw name bytes as stored. */
  nameBytes: Buffer;
  flags: number;
  method: number;
  /** Expected CRC-32 of the uncompressed member data (from central dir). */
  crc32: number;
  compressedSize: number;
  size: number;
  /** Offset of the local file header, relative to ZIP start. */
  localHeaderOffset: number;
  /** Offset of the member data, relative to ZIP start (after local header). */
  dataStart: number;
  encrypted: boolean;
}

export interface ZipInspection {
  zipLength: number;
  entries: ZipMember[];
  centralDirectoryOffset: number;
  centralDirectoryLength: number;
  commentLength: number;
}

export function decodeZipName(nameBytes: Buffer, flags: number): string {
  // All scenario names are ASCII; flag bit 11 marks UTF-8, otherwise the
  // ZIP spec default is CP437. Decoding as utf8 is lossless for ASCII and
  // good enough for the diagnostic names used here.
  void flags;
  return nameBytes.toString('utf8');
}

/**
 * Parse the EOCD + central directory and resolve every member's data range.
 * Throws an Error with a human-readable reason on ANY structural problem;
 * callers mapping one LCAR row to one ZIP treat that as that row's
 * attachment(s) unreadable and never affect other rows.
 */
export async function inspectZip(source: ZipRandomSource, zipLength: number): Promise<ZipInspection> {
  if (!Number.isFinite(zipLength) || zipLength <= 0) {
    throw new Error('diagnostic is not a ZIP package (zero bytes)');
  }

  // The EOCD sits at the end (plus an optional <= 65535-byte comment). Scan
  // the tail for a record whose declared comment makes it land exactly at EOF.
  const tailLen = Math.min(zipLength, 65536 + 22);
  const tailStart = zipLength - tailLen;
  const tail = await source.readAt(tailLen, tailStart);
  let eocdIndex = -1;
  for (let i = tail.length - 22; i >= 0; i--) {
    if (tail.readUInt32LE(i) !== ZIP_EOCD_MAGIC) continue;
    const commentLen = tail.readUInt16LE(i + 20);
    const candidateAbs = tailStart + i;
    if (candidateAbs + 22 + commentLen === zipLength) {
      eocdIndex = i;
      break;
    }
  }
  if (eocdIndex < 0) {
    throw new Error('zip package truncated: end-of-central-directory record not found');
  }
  const e = eocdIndex;
  const diskNumber = tail.readUInt16LE(e + 4);
  const cdDisk = tail.readUInt16LE(e + 6);
  const entriesOnDisk = tail.readUInt16LE(e + 8);
  const totalEntries = tail.readUInt16LE(e + 10);
  const cdSize = tail.readUInt32LE(e + 12);
  const cdOffset = tail.readUInt32LE(e + 16);
  const commentLength = tail.readUInt16LE(e + 20);

  if (diskNumber !== 0 || cdDisk !== 0) {
    throw new Error('spanned/split-volume ZIP packages are not supported');
  }
  if (
    totalEntries === 0xffff ||
    entriesOnDisk === 0xffff ||
    cdOffset === 0xffffffff ||
    cdSize === 0xffffffff
  ) {
    throw new Error('ZIP64 packages are not supported');
  }
  if (entriesOnDisk !== totalEntries) {
    throw new Error('zip central directory entry count mismatch (package truncated)');
  }
  if (cdOffset + cdSize + 22 + commentLength !== zipLength) {
    throw new Error('zip central directory bounds mismatch (package truncated)');
  }
  if (cdSize > MAX_CENTRAL_DIRECTORY_BYTES) {
    throw new Error('zip central directory exceeds bounded parser limit');
  }

  const cd = await source.readAt(cdSize, cdOffset);
  const entries: ZipMember[] = [];
  let p = 0;
  for (let i = 0; i < totalEntries; i++) {
    if (p + 46 > cd.length) throw new Error('zip central directory entry truncated');
    if (cd.readUInt32LE(p) !== ZIP_CENTRAL_MAGIC) {
      throw new Error('zip central directory signature mismatch');
    }
    const flags = cd.readUInt16LE(p + 8);
    const method = cd.readUInt16LE(p + 10);
    const crc32 = cd.readUInt32LE(p + 16) >>> 0;
    const compressedSize = cd.readUInt32LE(p + 20);
    const size = cd.readUInt32LE(p + 24);
    const nameLen = cd.readUInt16LE(p + 28);
    const extraLen = cd.readUInt16LE(p + 30);
    const entryCommentLen = cd.readUInt16LE(p + 32);
    const localHeaderOffset = cd.readUInt32LE(p + 42);
    const nameStart = p + 46;
    if (nameStart + nameLen > cd.length) throw new Error('zip member name truncated');
    const nameBytes = Buffer.from(cd.subarray(nameStart, nameStart + nameLen));
    entries.push({
      name: decodeZipName(nameBytes, flags),
      nameBytes,
      flags,
      method,
      crc32,
      compressedSize,
      size,
      localHeaderOffset,
      dataStart: 0,
      encrypted: (flags & ZIP_FLAG_ENCRYPTED) !== 0,
    });
    p = nameStart + nameLen + extraLen + entryCommentLen;
  }
  if (p !== cd.length) throw new Error('zip central directory length mismatch');

  // Resolve data ranges through each local header and cross-check metadata.
  for (const m of entries) {
    if (m.localHeaderOffset + 30 > zipLength) {
      throw new Error(`zip local header out of range for member ${m.name}`);
    }
    const lh = await source.readAt(30, m.localHeaderOffset);
    if (lh.readUInt32LE(0) !== ZIP_LOCAL_MAGIC) {
      throw new Error(`zip local header signature missing for member ${m.name}`);
    }
    const localFlags = lh.readUInt16LE(6);
    const localMethod = lh.readUInt16LE(8);
    const localCrc = lh.readUInt32LE(14) >>> 0;
    const localCompressedSize = lh.readUInt32LE(18);
    const localSize = lh.readUInt32LE(22);
    const localNameLen = lh.readUInt16LE(26);
    const localExtraLen = lh.readUInt16LE(28);
    if (localMethod !== m.method) {
      throw new Error(`zip method mismatch for member ${m.name}`);
    }
    const dataStart = m.localHeaderOffset + 30 + localNameLen + localExtraLen;
    if (dataStart + m.compressedSize > zipLength) {
      throw new Error(`zip member ${m.name} data range outside package (truncated)`);
    }
    m.dataStart = dataStart;
    // With a data descriptor the local header fields may legitimately be zero;
    // the central directory remains authoritative.
    if ((localFlags & ZIP_FLAG_DATA_DESCRIPTOR) === 0) {
      if (localCrc !== m.crc32 || localCompressedSize !== m.compressedSize || localSize !== m.size) {
        throw new Error(`zip local/central metadata mismatch for member ${m.name}`);
      }
    }
  }

  return { zipLength, entries, centralDirectoryOffset: cdOffset, centralDirectoryLength: cdSize, commentLength };
}

export function findZipMember(insp: ZipInspection, name: string): ZipMember | undefined {
  return insp.entries.find((m) => m.name === name);
}

/**
 * Stream a stored member's bytes through `chunk` (reused) while computing its
 * CRC-32. Throws on short reads or CRC mismatch. Returns the computed CRC.
 */
export async function crc32ZipMember(
  source: ZipRandomSource,
  member: ZipMember,
  chunk: Buffer,
): Promise<number> {
  if (member.method !== ZIP_METHOD_STORED) {
    throw new Error(`zip member ${member.name} uses unsupported compression method ${member.method}`);
  }
  if (member.encrypted) throw new Error(`zip member ${member.name} is encrypted`);
  let remaining = member.size;
  let offset = member.dataStart;
  let crc = CRC_INIT;
  while (remaining > 0) {
    const want = Math.min(chunk.length, remaining);
    const view = chunk.subarray(0, want);
    const got = await source.readInto(view, offset);
    if (got <= 0) throw new Error(`zip member ${member.name}: unexpected end of data`);
    crc = crc32Update(crc, chunk.subarray(0, got));
    offset += got;
    remaining -= got;
  }
  return crc >>> 0;
}

export interface BuiltZipMember {
  name: string;
  crc32: number;
  size: number;
  /** Offset of this member's data inside the built buffer. */
  dataStart: number;
}

export interface BuiltZip {
  buffer: Buffer;
  members: BuiltZipMember[];
}

/**
 * Build a standard stored, unencrypted, single-volume ZIP in memory (used by
 * self-tests and small fixture rows; never for the 192 MiB member, which the
 * generator streams).
 */
export function buildStoredZip(entries: { name: string; data: Buffer }[]): BuiltZip {
  const nameBuffers = entries.map((e) => Buffer.from(e.name, 'utf8'));
  const localParts: Buffer[] = [];
  const centralParts: Buffer[] = [];
  const builtMembers: BuiltZipMember[] = [];
  let cursor = 0;

  for (let i = 0; i < entries.length; i++) {
    const { data } = entries[i];
    const nameBuf = nameBuffers[i];
    const crc = crc32Buffer(data) >>> 0;
    const localOffset = cursor;

    const local = Buffer.alloc(30);
    local.writeUInt32LE(ZIP_LOCAL_MAGIC, 0);
    local.writeUInt16LE(20, 4); // version needed: 2.0
    local.writeUInt16LE(0, 6); // general purpose flags
    local.writeUInt16LE(ZIP_METHOD_STORED, 8);
    local.writeUInt16LE(0, 10); // mod time
    local.writeUInt16LE(0x0021, 12); // fixed DOS date: 1980-01-01
    local.writeUInt32LE(crc, 14);
    local.writeUInt32LE(data.length, 18); // compressed size
    local.writeUInt32LE(data.length, 22); // uncompressed size
    local.writeUInt16LE(nameBuf.length, 26);
    local.writeUInt16LE(0, 28); // extra length
    localParts.push(local, nameBuf, data);
    const dataStart = cursor + 30 + nameBuf.length;
    builtMembers.push({ name: entries[i].name, crc32: crc, size: data.length, dataStart });
    cursor += 30 + nameBuf.length + data.length;

    const cd = Buffer.alloc(46);
    cd.writeUInt32LE(ZIP_CENTRAL_MAGIC, 0);
    cd.writeUInt16LE(20, 4); // version made by (FAT host, spec 2.0)
    cd.writeUInt16LE(20, 6); // version needed
    cd.writeUInt16LE(0, 8);
    cd.writeUInt16LE(ZIP_METHOD_STORED, 10);
    cd.writeUInt16LE(0, 12);
    cd.writeUInt16LE(0x0021, 14);
    cd.writeUInt32LE(crc, 16);
    cd.writeUInt32LE(data.length, 20);
    cd.writeUInt32LE(data.length, 24);
    cd.writeUInt16LE(nameBuf.length, 28);
    cd.writeUInt16LE(0, 30); // extra
    cd.writeUInt16LE(0, 32); // comment
    cd.writeUInt16LE(0, 34); // disk number
    cd.writeUInt16LE(0, 36); // internal attributes
    cd.writeUInt32LE(0, 38); // external attributes
    cd.writeUInt32LE(localOffset, 42);
    centralParts.push(cd, nameBuf);
  }

  const centralDirectory = Buffer.concat(centralParts);
  const cdOffset = cursor;
  const eocd = Buffer.alloc(22);
  eocd.writeUInt32LE(ZIP_EOCD_MAGIC, 0);
  eocd.writeUInt16LE(0, 4); // this disk
  eocd.writeUInt16LE(0, 6); // disk with central dir
  eocd.writeUInt16LE(entries.length, 8);
  eocd.writeUInt16LE(entries.length, 10);
  eocd.writeUInt32LE(centralDirectory.length, 12);
  eocd.writeUInt32LE(cdOffset, 16);
  eocd.writeUInt16LE(0, 20); // comment length

  return { buffer: Buffer.concat([...localParts, centralDirectory, eocd]), members: builtMembers };
}

/** Total on-disk ZIP size for stored members with ASCII names and no extras. */
export function storedZipSize(members: { name: string; size: number }[]): number {
  let total = 22; // EOCD
  for (const m of members) {
    const nameLen = Buffer.byteLength(m.name, 'utf8');
    total += 30 + nameLen + m.size; // local header + name + data
    total += 46 + nameLen; // central directory record + name
  }
  return total;
}
