/**
 * CRC-32 forgery helper — test tooling, not part of the reader.
 *
 * CRC-32 is affine over GF(2) for a fixed message length, so after flipping
 * arbitrary content bytes we can restore the original checksum by solving
 * for 4 patch bytes. This is exactly why a plain CRC can never authenticate
 * a page: the forged page keeps the SAME length and the SAME CRC-32 as the
 * original while carrying different bytes. The per-page SHA-256 in the
 * catalog is what actually detects the swap.
 *
 * The patch is placed in the LAST 4 bytes of the message. With the patch at
 * the end, the map from 32 patch bits to the final CRC state is an affine
 * bijection (a non-zero 32-bit polynomial cannot be a multiple of the
 * degree-32 CRC polynomial), so the 32x32 GF(2) system always has a unique
 * solution.
 */
import { crc32Update } from './crc';

/**
 * Return the 4 bytes that, appended after a message whose running CRC is
 * `crcBeforePatch`, make the final CRC equal `targetCrc`.
 */
export function crcPatchSuffix4(crcBeforePatch: number, targetCrc: number): Buffer {
  const zero = Buffer.alloc(4);
  const base = crc32Update(crcBeforePatch, zero);
  const rhs = (targetCrc ^ base) >>> 0;

  // Column i: influence of patch bit i on the final CRC (relative to `base`).
  // Patch bit i is bit (i & 7) of byte (i >> 3) — little-endian uint32 order.
  const cols = new Array<number>(32);
  for (let i = 0; i < 32; i++) {
    const b = Buffer.alloc(4);
    b[i >> 3] = 1 << (i & 7);
    cols[i] = (crc32Update(crcBeforePatch, b) ^ base) >>> 0;
  }

  // Equation j (output bit j): sum_i x_i * cols[i][j] = rhs[j], over GF(2).
  const eqMask = new Array<number>(32);
  const eqRhs = new Array<number>(32);
  for (let j = 0; j < 32; j++) {
    let m = 0;
    for (let i = 0; i < 32; i++) if ((cols[i] >>> j) & 1) m |= 1 << i;
    eqMask[j] = m >>> 0;
    eqRhs[j] = (rhs >>> j) & 1;
  }

  // Gauss-Jordan elimination.
  let row = 0;
  const pivotRow = new Array<number>(32).fill(-1);
  for (let col = 0; col < 32 && row < 32; col++) {
    let piv = -1;
    for (let r = row; r < 32; r++) {
      if ((eqMask[r] >>> col) & 1) {
        piv = r;
        break;
      }
    }
    if (piv < 0) continue; // singular — impossible for CRC-32 4-byte patches
    [eqMask[row], eqMask[piv]] = [eqMask[piv], eqMask[row]];
    [eqRhs[row], eqRhs[piv]] = [eqRhs[piv], eqRhs[row]];
    for (let r = 0; r < 32; r++) {
      if (r !== row && ((eqMask[r] >>> col) & 1)) {
        eqMask[r] = (eqMask[r] ^ eqMask[row]) >>> 0;
        eqRhs[r] ^= eqRhs[row];
      }
    }
    pivotRow[col] = row;
    row++;
  }

  let x = 0;
  for (let col = 0; col < 32; col++) {
    if (pivotRow[col] >= 0 && eqRhs[pivotRow[col]] === 1) x |= 1 << col;
  }
  const patch = Buffer.alloc(4);
  patch.writeUInt32LE(x >>> 0, 0);

  // Belt and braces: verify the forgery before returning it.
  const check = crc32Update(crcBeforePatch, patch) >>> 0;
  if (check !== targetCrc >>> 0) {
    throw new Error(`CRC forgery failed: got ${check.toString(16)}, want ${targetCrc.toString(16)}`);
  }
  return patch;
}
