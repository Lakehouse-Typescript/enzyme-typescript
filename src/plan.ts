import { memorySource, SqlSession, type SqlRow, type TableProvider } from 'iceberg-sql';
import { type Plan, Unsupported, parse } from './recognize.js';
export type { Operator, Plan } from './recognize.js';

export function session() {
  return new SqlSession({
    access: 'restricted',
    limits: {
      maxResultRows: Number.MAX_SAFE_INTEGER,
      maxScannedRows: Number.MAX_SAFE_INTEGER,
      maxJoinComparisons: Number.MAX_SAFE_INTEGER,
      maxWorkingMemoryBytes: 512 * 1024 * 1024,
    },
  });
}

export function analyze(sql: string, sources: Map<string, TableProvider>): { plan?: Plan; reason: string } {
  try {
    const plan = parse(sql, sources);
    if (plan.ranking) return { plan, reason: 'Indexed ranked groups' };
    if (plan.tables.length === 2)
      return {
        plan,
        reason: plan.tables.some((t) => t.preserved) ? 'Indexed outer join' : 'Indexed inner join',
      };
    if (plan.distinct) return { plan, reason: 'Distinct projection' };
    return { plan, reason: plan.grouped ? 'Retractable aggregates' : 'Row projection' };
  } catch (error) {
    if (!(error instanceof Unsupported)) throw error;
    return { reason: error.message };
  }
}

export async function evaluate(
  plan: Plan,
  query: string,
  rows: readonly (readonly SqlRow[])[],
  signal?: AbortSignal,
) {
  const db = session();
  plan.tables.forEach((table, n) => db.register(table.name, memorySource(table.columns, rows[n] ?? [])));
  return db.query(query, { signal });
}
