// Pure R2 key layout helpers for cloudbuild-vfs (shared by CacheLedger DO and vfs-api).

import type { BlobNamespace, RootKind } from "./vfs-stats.ts";

export type BlobRef = Readonly<{ ns: BlobNamespace; hash: string }>;

/** Prefix of multipart uploads that have not been verified yet. */
export const STAGING_PREFIX = "upload/";

/** R2 key of a blob. */
export function blobKey(ref: BlobRef): string {
  return ref.ns === "b" ? `b/${ref.hash}` : `bazel/cas/${ref.hash}`;
}

/** R2 key a multipart upload is assembled under before verification. */
export function stagingKey(hash: string, nonce: string): string {
  return `${STAGING_PREFIX}b/${hash}/${nonce}`;
}

/** R2 key of a root's object. */
export function rootKey(kind: RootKind, name: string): string {
  return kind === "tree" ? `m/${name}` : `bazel/ac/${name}`;
}
