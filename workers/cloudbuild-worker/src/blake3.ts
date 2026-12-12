/**
 * Minimal, dependency-free BLAKE3-256 implementation (RFC / official reference spec).
 *
 * Used by JobHub inside Cloudflare Workers to speak CloudBuild's native
 * `workspace.diff` / `blob.put` / `workspace.apply` protocol directly to
 * macOS, Linux, Windows, and Cloudflare Container agents.
 */

const IV = new Uint32Array([
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
  0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
]);

const MSG_PERM = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8];

const CHUNK_START = 1 << 0;
const CHUNK_END = 1 << 1;
const PARENT = 1 << 2;
const ROOT = 1 << 3;

const BLOCK_LEN = 64;
const CHUNK_LEN = 1024;

function rotr32(x: number, n: number): number {
  return (x >>> n) | (x << (32 - n));
}

function g(
  state: Uint32Array,
  a: number,
  b: number,
  c: number,
  d: number,
  mx: number,
  my: number,
): void {
  state[a] = (state[a]! + state[b]! + mx) | 0;
  state[d] = rotr32(state[d]! ^ state[a]!, 16);
  state[c] = (state[c]! + state[d]!) | 0;
  state[b] = rotr32(state[b]! ^ state[c]!, 12);
  state[a] = (state[a]! + state[b]! + my) | 0;
  state[d] = rotr32(state[d]! ^ state[a]!, 8);
  state[c] = (state[c]! + state[d]!) | 0;
  state[b] = rotr32(state[b]! ^ state[c]!, 7);
}

function round(state: Uint32Array, m: Uint32Array): void {
  g(state, 0, 4, 8, 12, m[0]!, m[1]!);
  g(state, 1, 5, 9, 13, m[2]!, m[3]!);
  g(state, 2, 6, 10, 14, m[4]!, m[5]!);
  g(state, 3, 7, 11, 15, m[6]!, m[7]!);
  g(state, 0, 5, 10, 15, m[8]!, m[9]!);
  g(state, 1, 6, 11, 12, m[10]!, m[11]!);
  g(state, 2, 7, 8, 13, m[12]!, m[13]!);
  g(state, 3, 4, 9, 14, m[14]!, m[15]!);
}

function permute(m: Uint32Array): void {
  const copy = new Uint32Array(16);
  for (let i = 0; i < 16; i++) {
    copy[i] = m[MSG_PERM[i]!]!;
  }
  m.set(copy);
}

function compress(
  cv: Uint32Array,
  blockWords: Uint32Array,
  counter: bigint,
  blockLen: number,
  flags: number,
): Uint32Array {
  const state = new Uint32Array(16);
  state.set(cv.subarray(0, 8), 0);
  state[8] = IV[0]!;
  state[9] = IV[1]!;
  state[10] = IV[2]!;
  state[11] = IV[3]!;
  state[12] = Number(counter & 0xffffffffn) >>> 0;
  state[13] = Number((counter >> 32n) & 0xffffffffn) >>> 0;
  state[14] = blockLen >>> 0;
  state[15] = flags >>> 0;

  const m = new Uint32Array(blockWords);
  for (let r = 0; r < 7; r++) {
    round(state, m);
    if (r < 6) permute(m);
  }
  for (let i = 0; i < 8; i++) {
    state[i] = (state[i]! ^ state[i + 8]!) >>> 0;
    state[i + 8] = (state[i + 8]! ^ cv[i]!) >>> 0;
  }
  return state;
}

function readBlockWords(bytes: Uint8Array, offset: number, len: number): Uint32Array {
  const padded = new Uint8Array(BLOCK_LEN);
  padded.set(bytes.subarray(offset, offset + len), 0);
  const view = new DataView(padded.buffer, padded.byteOffset, BLOCK_LEN);
  const words = new Uint32Array(16);
  for (let i = 0; i < 16; i++) {
    words[i] = view.getUint32(i * 4, true);
  }
  return words;
}

interface Output {
  cv: Uint32Array;
  blockWords: Uint32Array;
  counter: bigint;
  blockLen: number;
  flags: number;
}

function chainingValue(out: Output): Uint32Array {
  return compress(out.cv, out.blockWords, out.counter, out.blockLen, out.flags).subarray(0, 8);
}

function rootOutputBytes(out: Output): Uint8Array {
  const words = compress(out.cv, out.blockWords, 0n, out.blockLen, out.flags | ROOT);
  const res = new Uint8Array(32);
  const view = new DataView(res.buffer);
  for (let i = 0; i < 8; i++) {
    view.setUint32(i * 4, words[i]!, true);
  }
  return res;
}

function parentOutput(leftCv: Uint32Array, rightCv: Uint32Array): Output {
  const blockWords = new Uint32Array(16);
  blockWords.set(leftCv.subarray(0, 8), 0);
  blockWords.set(rightCv.subarray(0, 8), 8);
  return {
    cv: new Uint32Array(IV),
    blockWords,
    counter: 0n,
    blockLen: BLOCK_LEN,
    flags: PARENT,
  };
}

function chunkOutput(input: Uint8Array, start: number, len: number, chunkCounter: bigint): Output {
  let cv: Uint32Array = new Uint32Array(IV);
  if (len === 0) {
    return {
      cv,
      blockWords: new Uint32Array(16),
      counter: chunkCounter,
      blockLen: 0,
      flags: CHUNK_START | CHUNK_END,
    };
  }
  let pos = 0;
  let blocksCompressed = 0;
  while (len - pos > BLOCK_LEN) {
    const words = readBlockWords(input, start + pos, BLOCK_LEN);
    const flags = blocksCompressed === 0 ? CHUNK_START : 0;
    cv = compress(cv, words, chunkCounter, BLOCK_LEN, flags).subarray(0, 8);
    pos += BLOCK_LEN;
    blocksCompressed += 1;
  }
  const rem = len - pos;
  const words = readBlockWords(input, start + pos, rem);
  const flags = (blocksCompressed === 0 ? CHUNK_START : 0) | CHUNK_END;
  return {
    cv,
    blockWords: words,
    counter: chunkCounter,
    blockLen: rem,
    flags,
  };
}

/** Compute the 32-byte BLAKE3-256 digest of `input`. */
export function blake3Bytes(input: Uint8Array): Uint8Array {
  if (input.length <= CHUNK_LEN) {
    return rootOutputBytes(chunkOutput(input, 0, input.length, 0n));
  }

  const cvStack: Uint32Array[] = [];
  let offset = 0;
  let chunkCounter = 0n;

  while (input.length - offset > CHUNK_LEN) {
    let newCv = chainingValue(chunkOutput(input, offset, CHUNK_LEN, chunkCounter));
    offset += CHUNK_LEN;
    chunkCounter += 1n;
    let totalChunks = chunkCounter;
    while ((totalChunks & 1n) === 0n) {
      const left = cvStack.pop()!;
      newCv = chainingValue(parentOutput(left, newCv));
      totalChunks >>= 1n;
    }
    cvStack.push(newCv);
  }

  let out = chunkOutput(input, offset, input.length - offset, chunkCounter);
  while (cvStack.length > 0) {
    const left = cvStack.pop()!;
    out = parentOutput(left, chainingValue(out));
  }
  return rootOutputBytes(out);
}

/** Compute lowercase 64-char hex BLAKE3-256 digest. */
export function blake3Hex(input: Uint8Array): string {
  const bytes = blake3Bytes(input);
  let hex = "";
  for (let i = 0; i < bytes.length; i++) {
    hex += bytes[i]!.toString(16).padStart(2, "0");
  }
  return hex;
}
