// Decodes the blob references out of a `CCFS0003` tree manifest
// (`crates/cloudcache/src/manifest.rs`, `Manifest::write_raw`). The Worker derives a tree's
// references from the manifest itself so the ledger never trusts a client-supplied list.

import { decompress } from "fzstd";

const MAGIC = "CCFS0003";
const ZSTD_MAGIC = [0x28, 0xb5, 0x2f, 0xfd] as const;

const TAG_DIR = 0;
const TAG_FILE = 1;
const TAG_SYMLINK = 2;

/** Thrown when a manifest body is not a well-formed `CCFS0003` manifest. */
export class ManifestDecodeError extends Error {
  override readonly name = "ManifestDecodeError";
}

function isZstd(bytes: Uint8Array): boolean {
  return ZSTD_MAGIC.every((b, i) => bytes[i] === b);
}

/**
 * Returns the distinct blob hashes (lowercase hex) referenced by non-empty files in the manifest,
 * matching what `push_manifest` uploads. Accepts zstd-compressed or raw manifests.
 */
export function manifestBlobRefs(body: Uint8Array): string[] {
  let raw: Uint8Array;
  try {
    raw = isZstd(body) ? decompress(body) : body;
  } catch (error) {
    throw new ManifestDecodeError(`manifest is not valid zstd: ${String(error)}`);
  }
  const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  let at = 0;
  const need = (n: number): void => {
    if (at + n > raw.byteLength) {
      throw new ManifestDecodeError(`manifest truncated at byte ${at}`);
    }
  };
  const u32 = (): number => {
    need(4);
    const v = view.getUint32(at, true);
    at += 4;
    return v;
  };
  const u64 = (): bigint => {
    need(8);
    const v = view.getBigUint64(at, true);
    at += 8;
    return v;
  };

  need(MAGIC.length);
  const magic = new TextDecoder().decode(raw.subarray(0, MAGIC.length));
  if (magic !== MAGIC) {
    throw new ManifestDecodeError(`bad manifest magic ${JSON.stringify(magic)} (expected ${MAGIC})`);
  }
  at = MAGIC.length;

  const count = u64();
  const refs = new Set<string>();
  for (let i = 0n; i < count; i++) {
    // id, parent_id, mode, mtime_secs, mtime_nanos
    need(8 + 8 + 4 + 4 + 4);
    at += 8 + 8 + 4 + 4 + 4;
    const nameLen = u32();
    need(nameLen + 1);
    at += nameLen;
    const tag = raw[at++];
    if (tag === TAG_DIR) continue;
    if (tag === TAG_FILE) {
      need(32 + 1);
      const hash = toHex(raw.subarray(at, at + 32));
      at += 32 + 1; // hash, encoding
      u64(); // blob_offset
      const size = u64();
      if (size > 0n) refs.add(hash);
      continue;
    }
    if (tag === TAG_SYMLINK) {
      const len = u32();
      need(len);
      at += len;
      continue;
    }
    throw new ManifestDecodeError(`unknown entry tag ${String(tag)} at byte ${at - 1}`);
  }
  return [...refs];
}

const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));

export function toHex(bytes: Uint8Array): string {
  let out = "";
  for (const b of bytes) out += HEX[b];
  return out;
}
