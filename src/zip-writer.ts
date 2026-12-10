/**
 * Streaming writer for the constrained ZIP profile (stored / unencrypted /
 * single-volume). It writes a ZIP directly into an open archive file at a
 * caller-given position, generating member bytes through a fill callback so a
 * 192 MiB member never exists as a Buffer.
 *
 * Each member is produced in a single fill/write pass: the local header is
 * first written with a CRC placeholder (sizes are known up front because
 * members are stored), the bytes are streamed while the CRC-32 (and optional
 * SHA-256) is accumulated, and the 4-byte CRC field is then patched in place.
 * The central directory is written afterwards with the real checksum. The
 * caller computes the enclosing LCAR page CRC by reading the final bytes back,
 * so the patches are covered by that checksum.
 */
import { createHash } from 'node:crypto';
import type { FileHandle } from 'node:fs/promises';
import { CRC_INIT, crc32Update } from './crc';
import { ZIP_CENTRAL_MAGIC, ZIP_EOCD_MAGIC, ZIP_LOCAL_MAGIC, ZIP_METHOD_STORED } from './zip';

export interface StreamZipMember {
  name: string;
  /** Total member data length in bytes (stored => compressed length). */
  size: number;
  /**
   * Fill `take` bytes into `scratch[0..take)`; `written` is the member-global
   * offset of this chunk's first byte, enabling position-based deterministic
   * content.
   */
  fill: (scratch: Buffer, take: number, written: number) => void;
  /** Also compute SHA-256 of the member bytes (used for the 192 MiB anchor). */
  hashSha256?: boolean;
}

export interface StreamedZipMember {
  name: string;
  size: number;
  crc32: number;
  sha256?: string;
}

export interface StreamedZip {
  /** Exact number of bytes written for the whole ZIP package. */
  length: number;
  members: StreamedZipMember[];
}

const DOS_DATE_1980_01_01 = 0x0021;

export async function writeStoredZipStream(
  fh: FileHandle,
  startOffset: bigint,
  members: StreamZipMember[],
  scratch: Buffer,
): Promise<StreamedZip> {
  let pos = startOffset;
  const centralParts: Buffer[] = [];
  const resultMembers: StreamedZipMember[] = [];
  const crcPatch = Buffer.alloc(4);

  for (const member of members) {
    const nameBuf = Buffer.from(member.name, 'utf8');

    // Local file header with a CRC placeholder; sizes and name are final.
    const localStart = pos;
    const crcFieldPos = localStart + 14n;
    const local = Buffer.alloc(30);
    local.writeUInt32LE(ZIP_LOCAL_MAGIC, 0);
    local.writeUInt16LE(20, 4); // version needed to extract: 2.0
    local.writeUInt16LE(0, 6); // flags: no descriptor, ASCII names
    local.writeUInt16LE(ZIP_METHOD_STORED, 8);
    local.writeUInt16LE(0, 10); // mod time
    local.writeUInt16LE(DOS_DATE_1980_01_01, 12);
    local.writeUInt32LE(0, 14); // CRC placeholder, patched after the data pass
    local.writeUInt32LE(member.size, 18); // compressed size
    local.writeUInt32LE(member.size, 22); // uncompressed size
    local.writeUInt16LE(nameBuf.length, 26);
    local.writeUInt16LE(0, 28); // extra length
    await fh.write(local, 0, 30, Number(pos));
    pos += 30n;
    await fh.write(nameBuf, 0, nameBuf.length, Number(pos));
    pos += BigInt(nameBuf.length);

    // Single streaming pass: generate, checksum/hash and write every byte once.
    let crc = CRC_INIT;
    const hash = member.hashSha256 ? createHash('sha256') : null;
    let written = 0;
    while (written < member.size) {
      const take = Math.min(scratch.length, member.size - written);
      member.fill(scratch, take, written);
      crc = crc32Update(crc, scratch.subarray(0, take));
      if (hash) hash.update(scratch.subarray(0, take));
      await fh.write(scratch, 0, take, Number(pos));
      pos += BigInt(take);
      written += take;
    }
    const memberCrc = crc >>> 0;

    // Patch the local-header CRC field with the computed value.
    crcPatch.writeUInt32LE(memberCrc, 0);
    await fh.write(crcPatch, 0, 4, Number(crcFieldPos));

    // Central directory record (46 bytes + name) with the authoritative CRC.
    const cd = Buffer.alloc(46);
    cd.writeUInt32LE(ZIP_CENTRAL_MAGIC, 0);
    cd.writeUInt16LE(20, 4); // version made by
    cd.writeUInt16LE(20, 6); // version needed
    cd.writeUInt16LE(0, 8);
    cd.writeUInt16LE(ZIP_METHOD_STORED, 10);
    cd.writeUInt16LE(0, 12);
    cd.writeUInt16LE(DOS_DATE_1980_01_01, 14);
    cd.writeUInt32LE(memberCrc, 16);
    cd.writeUInt32LE(member.size, 20);
    cd.writeUInt32LE(member.size, 24);
    cd.writeUInt16LE(nameBuf.length, 28);
    cd.writeUInt16LE(0, 30); // extra length
    cd.writeUInt16LE(0, 32); // file comment length
    cd.writeUInt16LE(0, 34); // disk number start
    cd.writeUInt16LE(0, 36); // internal file attributes
    cd.writeUInt32LE(0, 38); // external file attributes
    cd.writeUInt32LE(Number(localStart - startOffset), 42);
    centralParts.push(cd, nameBuf);

    resultMembers.push({
      name: member.name,
      size: member.size,
      crc32: memberCrc,
      ...(hash ? { sha256: hash.digest('hex') } : {}),
    });
  }

  const centralDirectory = Buffer.concat(centralParts);
  const cdOffset = pos - startOffset;
  await fh.write(centralDirectory, 0, centralDirectory.length, Number(pos));
  pos += BigInt(centralDirectory.length);

  const eocd = Buffer.alloc(22);
  eocd.writeUInt32LE(ZIP_EOCD_MAGIC, 0);
  eocd.writeUInt16LE(0, 4); // number of this disk
  eocd.writeUInt16LE(0, 6); // disk with start of central directory
  eocd.writeUInt16LE(resultMembers.length, 8);
  eocd.writeUInt16LE(resultMembers.length, 10);
  eocd.writeUInt32LE(centralDirectory.length, 12);
  eocd.writeUInt32LE(Number(cdOffset), 16);
  eocd.writeUInt16LE(0, 20); // comment length
  await fh.write(eocd, 0, 22, Number(pos));
  pos += 22n;

  return { length: Number(pos - startOffset), members: resultMembers };
}
