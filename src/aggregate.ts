import { memorySource, type Column, type SqlRow, type SqlValue } from 'iceberg-sql';
import { session, type Plan } from './plan.js';
import type { Store } from './store.js';

interface Measure {
  count: bigint;
  sum: bigint;
  positive: bigint;
  values?: Map<bigint | number, number>;
  distinct?: Map<SqlValue, number>;
}
export interface Bucket {
  count: number;
  values: SqlRow;
  measures: Measure[];
  rows: SqlRow[];
}

// Type tags keep strings, numbers, SQL NULL and 64-bit integers distinct.
export function keyOf(row: SqlRow, exact = false) {
  // A change image includes unprojected doubles. Preserve signed zero there
  // so cancellation and exact deletion of a stored join member agree.
  return JSON.stringify(
    row.map((v) => [typeof v, v === null ? null : exact && Object.is(v, -0) ? '-0' : String(v)]),
  );
}

function empty(plan: Plan, values: SqlRow): Bucket {
  return {
    count: 0,
    values,
    measures: plan.fields.map(() => ({ count: 0n, sum: 0n, positive: 0n })),
    rows: [],
  };
}

// Only the first copy and the last retraction change a DISTINCT result.
function adjust<T>(counts: Map<T, number>, value: T, sign: number) {
  const before = counts.get(value) ?? 0;
  const after = before + sign;
  if (after < 0) throw new Error('Unmatched aggregate value deletion');
  if (after === 0) counts.delete(value);
  else counts.set(value, after);
  return before === 0 || after === 0;
}

// SQL treats equal integers as one key. Use the column's native representation
// so existing INTEGER and BIGINT checkpoints keep their original keys.
export function keyValue(value: SqlValue, type: Column['type'] = 'bigint') {
  if (type === 'bigint' && typeof value === 'number') return BigInt(value);
  if (type === 'integer' && typeof value === 'bigint' && Number.isSafeInteger(Number(value)))
    return Number(value);
  return value;
}

export class Groups {
  checkOrder = false;
  readonly buckets = new Map<string, Bucket>();
  readonly previous = new Map<string, readonly SqlRow[]>();
  constructor(
    private readonly plan: Plan,
    private readonly name: string,
    private readonly store: Store | undefined,
    public size: number,
  ) {
    if (!store && plan.grouped && !plan.keys.length) {
      this.buckets.set(
        '[]',
        empty(
          plan,
          plan.fields.map(() => null),
        ),
      );
    }
  }
  add(row: SqlRow, sign: number) {
    const plan = this.plan;
    const key = keyOf(plan.keys.map(({ index, type }) => keyValue(row[index]!, type)));
    let group = this.buckets.get(key);
    if (!group) {
      group = this.store?.bucket(this.name, key, !!plan.having) ?? empty(plan, row);
      if (this.store && group.rows.length) this.previous.set(key, group.rows);
      this.buckets.set(key, group);
    }
    group.count += sign;
    for (const [n, field] of plan.fields.entries()) {
      const v = row[n]!;
      if (field.op === 'key' || v === null) continue;
      const extra = field.extra;
      if (extra?.some((i) => row[plan.fields.length + i] === null)) continue;
      const stat = group.measures[n]!;
      const extremum = field.op === 'min' || field.op === 'max';
      if (field.distinct && !extremum) {
        const value = extra
          ? keyOf([keyValue(v), ...extra.map((i) => keyValue(row[plan.fields.length + i]!))])
          : keyValue(v);
        if (!adjust((stat.distinct ??= new Map()), value, sign)) continue;
      }
      stat.count += BigInt(sign);
      if (field.op === 'count') continue;
      if (typeof v !== 'number' && typeof v !== 'bigint') throw new TypeError('Expected integer measure');
      if (extremum) {
        adjust((stat.values ??= new Map()), v, sign);
      } else {
        stat.sum += BigInt(v) * BigInt(sign);
        if (v > 0) stat.positive += BigInt(v) * BigInt(sign);
      }
    }
  }
  async finish(signal: AbortSignal) {
    for (const [key, group] of this.buckets) {
      this.size -= group.rows.length;
      if (group.count < 0) throw new Error('Unmatched row deletion');
      if (!this.plan.grouped) group.rows = Array.from({ length: group.count }, () => group.values);
      else if (!group.count && key !== '[]') group.rows = [];
      else
        group.rows = [
          this.plan.fields.map((field, n): SqlValue => {
            if (field.op === 'key') return group.values[n]!;
            const stat = group.measures[n]!;
            if (stat.count < 0n || stat.count > group.count) throw new Error('Invalid aggregate counts');
            if (field.op === 'count') return stat.count;
            if (!stat.count) return null;
            if (field.op === 'avg') return Number(stat.sum) / Number(stat.count);
            if (field.op === 'sum') {
              if (BigInt.asIntN(64, stat.sum) !== stat.sum)
                throw new RangeError('SUM exceeds signed 64-bit range');
              // If either bound overflows, only a scan in SQL encounter order
              // can determine whether an intermediate sum crossed the limit.
              if (stat.positive > 9223372036854775807n || stat.sum - stat.positive < -9223372036854775808n)
                this.checkOrder = true;
              return stat.sum;
            }
            let best: number | bigint | null = null;
            for (const [v, count] of stat.values!) {
              if (count < 1) throw new Error('Invalid extremum count');
              if (best === null || (field.op === 'min' ? v < best : v > best)) best = v;
            }
            return best;
          }),
        ];
      this.size += group.rows.length;
    }
    const { having } = this.plan;
    if (!having || !this.buckets.size) return;
    // Cap extra copies even when bootstrap touches every group.
    const groups: Bucket[] = [];
    const filter = async () => {
      signal.throwIfAborted();
      const candidates = groups.map((group, index) => [index, ...group.rows[0]!]);
      const db = session();
      db.register('totals', memorySource([{ name: 'idx', type: 'integer' }, ...having.columns], candidates));
      const { rows } = await db.query('SELECT idx FROM totals WHERE ' + having.condition, { signal });
      const visible = new Set(rows.map((row) => row[0]));
      for (const [index, group] of groups.entries()) {
        if (!visible.has(index)) {
          group.rows = [];
          this.size--;
        } else if (having.outputCount < having.columns.length) {
          group.rows = [group.rows[0]!.slice(0, having.outputCount)];
        }
      }
      groups.length = 0;
    };
    for (const group of this.buckets.values()) {
      if (!group.rows.length) continue;
      groups.push(group);
      if (groups.length === 4096) await filter();
    }
    if (groups.length) await filter();
  }
}
