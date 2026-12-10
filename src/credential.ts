/**
 * Batch credential for LCAR archive handover.
 *
 * The credential is a 32-byte SHA-256 fingerprint (well under the 64-byte
 * custody limit) computed over:
 *
 *   file header (64 bytes) ‖ catalog frame header (28 bytes) ‖ catalog body
 *
 * The catalog body carries a per-page SHA-256 for every data page, so this
 * one fingerprint confirms the whole batch: header fields (row count,
 * catalog bounds), the catalog itself, and — transitively — every page's
 * content. Operations keeps the credential separately from the archive
 * package; an offline query must present it before any row is released.
 *
 * The threat model is transport/storage tampering: the archive may be
 * replaced wholesale, the catalog may be edited, or a single page may be
 * swapped for a forged one (even with matching length and CRC-32). The
 * credential itself is assumed to be out of the attacker's reach.
 */
import { createHash, timingSafeEqual } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { CREDENTIAL_SIZE } from './format';

/** Raised when the archive cannot be confirmed against the credential. */
export class BatchConfirmationError extends Error {
  readonly code = 'BATCH_NOT_CONFIRMED' as const;
  constructor(message: string) {
    super(message);
    this.name = 'BatchConfirmationError';
  }
}

/** SHA-256(header ‖ catalogFrame) — the canonical batch fingerprint. */
export function computeBatchCredential(header: Buffer, catalogFrame: Buffer): Buffer {
  const h = createHash('sha256');
  h.update(header);
  h.update(catalogFrame);
  return h.digest();
}

/**
 * Constant-time check of the computed fingerprint against the presented
 * credential. Throws BatchConfirmationError on any mismatch.
 */
export function confirmBatch(computed: Buffer, presented: Buffer, detail: string): void {
  if (
    presented.length !== CREDENTIAL_SIZE ||
    computed.length !== CREDENTIAL_SIZE ||
    !timingSafeEqual(computed, presented)
  ) {
    throw new BatchConfirmationError(
      `batch credential mismatch (${detail}); the package was swapped or the catalog cannot be confirmed`,
    );
  }
}

/**
 * Parse a credential supplied either as a hex string or as a path to a file
 * holding the raw 32 bytes (or their hex text). Anything else is rejected.
 */
export async function loadCredential(opts: { hex?: string; file?: string }): Promise<Buffer> {
  if (opts.hex) return parseCredentialHex(opts.hex);
  if (opts.file) {
    const raw = await readFile(opts.file);
    if (raw.length === CREDENTIAL_SIZE) return raw;
    const asText = raw.toString('utf8').trim();
    return parseCredentialHex(asText);
  }
  throw new Error('a batch credential is required (--credential <hex> or --credential-file <path>)');
}

function parseCredentialHex(hex: string): Buffer {
  if (!/^[0-9a-fA-F]{64}$/.test(hex)) {
    throw new Error(`credential must be ${CREDENTIAL_SIZE} bytes (64 hex chars), got ${hex.length / 2} bytes`);
  }
  return Buffer.from(hex, 'hex');
}
