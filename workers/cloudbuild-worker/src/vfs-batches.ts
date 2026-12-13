// Bounded concurrency for R2 calls: a Worker may have only so many subrequests in flight.

/** Splits items into consecutive groups of at most `size`. */
export function chunks<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

/** Maps items in batches of `size` at a time, keeping their order. */
export async function mapInBatches<T, R>(items: readonly T[], size: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = [];
  for (const batch of chunks(items, size)) {
    // semguard: -typescript/no-await-in-loop -- each batch waits for the last, which bounds concurrency.
    out.push(...(await Promise.all(batch.map(fn))));
  }
  return out;
}
