import type { SqlRow, SqlValue } from 'iceberg-sql';
import type { Plan } from './plan.js';
import type { Store } from './store.js';

interface Measure {
  count: bigint;
  sum: bigint;
  positive: bigint;
  values?: Map<bigint | number, number>;
}
export interface Bucket {
  count: number;
  values: SqlRow;
  measures: Measure[];
  rows: SqlRow[];
}

// Type tags keep strings, numbers, SQL NULL and 64-bit integers distinct.
export function keyOf(row: SqlRow) {
  return JSON.stringify(row.map((v) => [typeof v, v === null ? null : String(v)]));
}

function empty(plan: Plan, values: SqlRow): Bucket {
  return {
    count: 0,
    values,
    measures: plan.fields.map(() => ({ count: 0n, sum: 0n, positive: 0n })),
    rows: [],
  };
}

export class Groups {
  checkOrder = false;
  readonly buckets = new Map<string, Bucket>();
  constructor(
    private readonly plan: Plan,
    private readonly name: string,
    private readonly store: Store | undefined,
    public size: number,
  ) {
    if (!store && plan.grouped && !plan.fields.some((f) => f.op === 'key')) {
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
    const key = keyOf(row.filter((_, n) => plan.fields[n]!.op === 'key'));
    let group = this.buckets.get(key);
    if (!group) {
      group = this.store?.bucket(this.name, key) ?? empty(plan, row);
      this.buckets.set(key, group);
    }
    group.count += sign;
    for (const [n, field] of plan.fields.entries()) {
      const v = row[n]!;
      if (field.op === 'key' || v === null) continue;
      const stat = group.measures[n]!;
      stat.count += BigInt(sign);
      if (field.op === 'count') continue;
      if (typeof v !== 'number' && typeof v !== 'bigint') throw new TypeError('Expected integer measure');
      if (field.op === 'min' || field.op === 'max') {
        const counts = (stat.values ??= new Map());
        const count = (counts.get(v) ?? 0) + sign;
        if (count === 0) counts.delete(v);
        else counts.set(v, count);
      } else {
        stat.sum += BigInt(v) * BigInt(sign);
        if (v > 0) stat.positive += BigInt(v) * BigInt(sign);
      }
    }
  }
  finish() {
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
  }
}
