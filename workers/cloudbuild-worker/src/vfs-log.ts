// Structured logs: one JSON object per line, which Workers Logs indexes by field.

type Fields = Readonly<Record<string, unknown>> & { message: string };

export function logInfo(fields: Fields): void {
  // semguard: -typescript/no-console -- Workers Logs reads the console; this is the one writer.
  console.log(JSON.stringify(fields));
}

export function logWarn(fields: Fields): void {
  // semguard: -typescript/no-console -- Workers Logs reads the console; this is the one writer.
  console.warn(JSON.stringify(fields));
}

export function logError(fields: Fields): void {
  // semguard: -typescript/no-console -- Workers Logs reads the console; this is the one writer.
  console.error(JSON.stringify(fields));
}
