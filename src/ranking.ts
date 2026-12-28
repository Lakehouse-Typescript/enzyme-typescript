import type { SqlRow, SqlValue } from 'iceberg-sql';

interface Term {
  at: number;
  descending: boolean;
  nullsFirst: boolean;
  average: boolean;
}
export interface Ranking {
  terms: Term[];
  limit: number;
  offset: number;
}

// SQLite compares BLOBs byte by byte. Each column has a fixed SQL type.
// Escape embedded zeros and terminate text so a prefix sorts before its extensions.
function orderedValue(value: NonNullable<SqlValue>, average: boolean) {
  if (typeof value === 'string') {
    const bytes = Buffer.from(value.replaceAll('\0', '\0\x01') + '\0\0');
    // SQL breaks UTF-8 ties by code unit. An unpaired surrogate encodes as U+FFFD.
    if (!value.isWellFormed() || value.includes('\ufffd'))
      return Buffer.concat([bytes, Buffer.from(value, 'utf16le').swap16()]);
    return bytes;
  }
  if (typeof value === 'boolean') return Buffer.from([Number(value)]);
  if (typeof value !== 'number' && typeof value !== 'bigint')
    throw new TypeError('Expected a scalar sort key');
  const bytes = Buffer.allocUnsafe(8);
  if (average) {
    bytes.writeDoubleBE(Number(value) || 0);
    // Negative floats run backwards in sign-magnitude order.
    if (value < 0) return invert(bytes);
  } else bytes.writeBigInt64BE(BigInt(value));
  bytes[0] = bytes[0]! ^ 0x80;
  return bytes;
}

function invert(bytes: Buffer) {
  for (let i = 0; i < bytes.length; i++) bytes[i] = bytes[i]! ^ 0xff;
  return bytes;
}

export function rankKey(row: SqlRow, ranking: Ranking) {
  const parts: Buffer[] = [];
  for (const { at, descending, nullsFirst, average } of ranking.terms) {
    const value = row[at]!;
    // Null placement is independent of the direction of non-null values.
    parts.push(Buffer.from([value === null ? (nullsFirst ? 0 : 2) : 1]));
    if (value === null) continue;
    const bytes = orderedValue(value, average);
    parts.push(descending ? invert(bytes) : bytes);
  }
  return Buffer.concat(parts);
}
