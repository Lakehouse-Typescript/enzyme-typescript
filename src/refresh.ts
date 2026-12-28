import { isDeepStrictEqual } from 'node:util';
import type { Column, SqlRow, TableProvider } from 'iceberg-sql';
import { analyze, evaluate, session, type Plan } from './plan.js';
import { scan, type Image, type Load, type Source } from './sources.js';
import { Groups, keyOf, type Bucket } from './aggregate.js';
import type { Commit, Meta, Store } from './store.js';

export interface ViewOptions {
  policy?: 'auto' | 'incremental' | 'full';
  /** Rebuild when more than this fraction of the prior input changed. */
  maxChangeRatio?: number;
}
export interface RefreshOptions {
  full?: boolean;
  signal?: AbortSignal;
}
export interface Report {
  strategy: 'full' | 'incremental' | 'noop';
  reason: string;
  version: number;
  rowsRead: number;
  rowsWritten: number;
  total: number;
  sources: Record<string, bigint | null>;
}
export interface Context {
  store: Store;
  name: string;
  sql: string;
  loaders: Map<string, Load>;
  options: ViewOptions;
  history: number;
}

function unique(columns: readonly Column[]) {
  if (new Set(columns.map((c) => c.name.toLowerCase())).size !== columns.length)
    throw new Error('Give each output column a unique alias');
}

export async function prepare(ctx: Context, options: RefreshOptions) {
  const signal: AbortSignal = options.signal ?? new AbortController().signal;
  signal.throwIfAborted();
  const prior = ctx.store.meta(ctx.name);
  const sources = new Map<string, Source>();
  const providers = new Map<string, TableProvider>();
  for (const [name, load] of ctx.loaders) {
    const opened = await load(signal);
    sources.set(name, opened);
    providers.set(name, opened.provider);
  }
  signal.throwIfAborted();
  const { plan, reason } = analyze(ctx.sql, providers);
  const inputs = plan ? plan.tables.map((t) => t.name) : [...sources.keys()];
  const positions = new Map(inputs.map((name) => [name, sources.get(name)!.position]));
  let rebuild: string | undefined;
  if (options.full || ctx.options.policy === 'full') rebuild = 'Requested full refresh';
  else if (!prior) rebuild = 'Initial snapshot';
  else if (prior.sql !== ctx.sql) rebuild = 'View SQL changed';
  else if (!plan) rebuild = reason;
  else if (!prior.incremental) rebuild = 'Initialize incremental state';
  else
    for (const [name, position] of positions) {
      const old = prior.positions.get(name);
      if (
        !old ||
        old.format !== position.format ||
        old.id !== position.id ||
        !isDeepStrictEqual(old.schema, position.schema)
      ) {
        rebuild = 'Source identity or schema changed: ' + name;
        break;
      }
    }
  const idle =
    !!plan &&
    !!prior &&
    prior.sql === ctx.sql &&
    !options.full &&
    ctx.options.policy !== 'full' &&
    isDeepStrictEqual(prior.positions, positions) &&
    prior.incremental === !!plan;
  if (!idle && prior?.checkOrder && !rebuild) rebuild = 'Verify signed SUM in SQL encounter order';
  const strategy = idle ? 'noop' : rebuild ? 'full' : 'incremental';
  const decision = {
    strategy,
    reason: idle ? 'Source versions unchanged' : (rebuild ?? reason),
    eligible: !!plan,
    rule: reason,
    sources: Object.fromEntries([...positions].map(([name, p]) => [name, p.version])),
  } as const;
  return { plan, positions, prior, signal, sources, decision };
}

function joinKey(plan: Plan, n: number, row: SqlRow) {
  const v = row[plan.tables[n]!.join!]!;
  return v === null ? undefined : keyOf([v]);
}

function indexRows(plan: Plan, n: number, rows: readonly SqlRow[]) {
  const map = new Map<string, SqlRow[]>();
  for (const row of rows) {
    const k = joinKey(plan, n, row);
    if (k === undefined) continue;
    const list = map.get(k);
    if (list) list.push(row);
    else map.set(k, [row]);
  }
  return map;
}

// Apply dL against old R, then dR against new L. A pair added in the same
// refresh is counted exactly once, including duplicate rows in either input.
async function applyImages(ctx: Context, plan: Plan, deltas: Image[][], prior: Meta, signal: AbortSignal) {
  const groups = new Groups(plan, ctx.name, ctx.store, prior.size);
  const members: Commit['members'] = new Map();
  for (const [n, images] of deltas.entries()) {
    const table = plan.tables[n]!;
    const other = plan.tables[1 - n];
    const changed = new Map<string, SqlRow[]>();
    if (other) members.set(table.name, changed);
    for (const sign of [-1, 1]) {
      const batch = images.filter((img) => img.sign === sign).map((img) => img.row);
      if (!batch.length) continue;
      const inputs: SqlRow[][] = [[], []];
      inputs[n] = batch;
      if (other) {
        const keys = indexRows(plan, n, batch);
        for (const [key, rows] of keys) {
          const matches = members.get(other.name)?.get(key) ?? ctx.store.members(ctx.name, other.name, key);
          for (const match of matches) inputs[1 - n]!.push(match);
          const current = changed.get(key) ?? ctx.store.members(ctx.name, table.name, key);
          for (const row of rows) {
            if (sign > 0) current.push(row);
            else {
              const at = current.findIndex((v) => isDeepStrictEqual(v, row));
              if (at < 0) throw new Error('Unmatched join input deletion');
              current.splice(at, 1);
            }
          }
          changed.set(key, current);
        }
        if (!inputs[1 - n]!.length) continue;
      }
      const projection = await evaluate(plan, plan.projection, inputs, signal);
      for (const row of projection.rows) groups.add(row, sign);
    }
  }
  groups.finish();
  return { members, buckets: groups.buckets, size: groups.size, checkOrder: groups.checkOrder };
}

// Rewrite carryovers and intermediate changes cancel before the join runs.
function net(images: Image[]) {
  const rows = new Map<string, { row: SqlRow; weight: number }>();
  for (const image of images) {
    const key = keyOf(image.row);
    const prior = rows.get(key);
    if (prior) prior.weight += image.sign;
    else rows.set(key, { row: image.row, weight: image.sign });
  }
  const delta: Image[] = [];
  for (const { row, weight } of rows.values())
    for (let i = 0; i < Math.abs(weight); i++) delta.push({ row, sign: weight > 0 ? 1 : -1 });
  return delta;
}

export async function refresh(ctx: Context, options: RefreshOptions): Promise<Report> {
  const { plan, positions, prior, signal, sources, decision } = await prepare(ctx, options);
  let reason = decision.reason;
  let rowsRead = 0;
  const strict = ctx.options.policy === 'incremental' && !options.full;
  if (strict && (!plan || (prior && decision.strategy === 'full')))
    throw new Error('Incremental refresh unavailable: ' + (!plan ? decision.rule : reason));
  if (decision.strategy === 'noop' && prior)
    return {
      strategy: 'noop',
      version: prior.version,
      reason,
      rowsRead,
      rowsWritten: 0,
      total: prior.size,
      sources: decision.sources,
    };
  const save = (
    strategy: 'full' | 'incremental',
    next: Pick<Meta, 'columns' | 'size' | 'inputSize'>,
    change: Commit,
    checkOrder = false,
  ): Report => {
    signal.throwIfAborted();
    unique(next.columns);
    const saved = ctx.store.commit(
      ctx.name,
      prior,
      {
        ...next,
        sql: ctx.sql,
        positions,
        order: plan?.order ?? '',
        incremental: !!plan,
        checkOrder,
        keys: plan?.grouped
          ? next.columns.filter((_, i) => plan.fields[i]!.op === 'key').map((c) => c.name)
          : [],
      },
      change,
      strategy === 'full',
      ctx.history,
    );
    return {
      strategy,
      reason,
      version: saved.version,
      rowsRead,
      rowsWritten: saved.written,
      total: next.size,
      sources: decision.sources,
    };
  };
  if (decision.strategy === 'incremental' && plan && prior) {
    const batches: Image[][] = [];
    let inputSize = prior.inputSize;
    let count = 0;
    const limit =
      ctx.options.maxChangeRatio === undefined
        ? Math.max(4096, prior.inputSize * 0.65)
        : Math.max(1, prior.inputSize) * ctx.options.maxChangeRatio;
    let fallback = false;
    for (const table of plan.tables) {
      const source = sources.get(table.name)!;
      const images: Image[] = [];
      try {
        for await (const img of source.changes(prior.positions.get(table.name)!)) {
          rowsRead++;
          images.push(img);
        }
      } catch (error) {
        signal.throwIfAborted();
        if (strict) throw error;
        reason =
          'Change feed unavailable for ' +
          table.name +
          ': ' +
          (error instanceof Error ? error.message : String(error));
        fallback = true;
        break;
      }
      const changes = net(images);
      count += changes.length;
      for (const item of changes) inputSize += item.sign;
      batches.push(changes);
    }
    if (!fallback && !strict && count > limit) {
      fallback = true;
      reason =
        'Cost estimate favors rebuilding ' + prior.inputSize + ' inputs over applying ' + count + ' changes';
    }
    if (!fallback) {
      const change = await applyImages(ctx, plan, batches, prior, signal);
      if (!change.checkOrder)
        return save('incremental', { size: change.size, inputSize, columns: prior.columns }, change);
      if (strict) throw new Error('Incremental refresh unavailable: verify signed SUM with a full refresh');
      reason = 'Verify signed SUM in SQL encounter order';
    }
  }
  if (!plan) {
    const db = session();
    for (const [name, source] of sources) {
      const { provider } = source;
      db.register(name, {
        columns: provider.columns,
        async *scan(request) {
          for await (const batch of provider.scan(request)) {
            rowsRead += batch.rowCount;
            yield batch;
          }
        },
      });
    }
    const result = await db.query(ctx.sql, { signal });
    const buckets = new Map<string, Bucket>();
    result.rows.forEach((row, n) =>
      buckets.set('batch:' + n, { count: 1, values: row, measures: [], rows: [row] }),
    );
    reason = decision.rule;
    return save(
      'full',
      { columns: result.columns, size: result.rows.length, inputSize: rowsRead },
      { members: new Map(), buckets },
    );
  }
  const { columns } = await evaluate(plan, ctx.sql, [], signal);
  const rows = await Promise.all(plan.tables.map((t) => scan(sources.get(t.name)!.provider, signal)));
  const inputSize = rows.reduce((sum, list) => sum + list.length, 0);
  rowsRead += inputSize;
  const projection = await evaluate(plan, plan.projection, rows, signal);
  const groups = new Groups(plan, ctx.name, undefined, 0);
  for (const row of projection.rows) groups.add(row, 1);
  groups.finish();
  if (groups.checkOrder) await evaluate(plan, ctx.sql, rows, signal);
  const members: Commit['members'] = new Map();
  if (plan.tables.length === 2)
    plan.tables.forEach((t, n) => members.set(t.name, indexRows(plan, n, rows[n]!)));
  return save(
    'full',
    { columns, size: groups.size, inputSize },
    { buckets: groups.buckets, members },
    groups.checkOrder,
  );
}
