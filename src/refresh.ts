import { isDeepStrictEqual } from 'node:util';
import { getSqlErrorCode, memorySource, type Column, type SqlRow, type TableProvider } from 'iceberg-sql';
import { analyze, evaluate, session, type Plan } from './plan.js';
import { scan, type Image, type Load, type Source } from './sources.js';
import { Groups, keyOf, keyValue, type Bucket } from './aggregate.js';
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
  inputs?: readonly string[];
  options: ViewOptions;
  history: number;
}

function unique(columns: readonly Column[]) {
  if (new Set(columns.map((c) => c.name.toLowerCase())).size !== columns.length)
    throw new Error('Give each output column a unique alias');
}

// The SQL binder resolves aliases, nested queries and CTE shadowing. Pause it at
// the first reference to each input so opening a view never probes unrelated tables.
class NeedsInput {
  constructor(readonly name: string) {}
}

async function openInputs(ctx: Context, signal: AbortSignal) {
  const sources = new Map<string, Source>();
  async function open(name: string) {
    const source = await ctx.loaders.get(name)!(signal);
    signal.throwIfAborted();
    sources.set(name, source);
  }
  // A view captures its SQL and registrations. Cache names only, never table handles.
  if (ctx.inputs) {
    for (const name of ctx.inputs) await open(name);
    return sources;
  }
  const db = session();
  for (const name of ctx.loaders.keys()) {
    db.register(name, {
      columns: [],
      snapshotForStatement() {
        const source = sources.get(name);
        if (!source) throw new NeedsInput(name);
        return source.provider;
      },
      scan(): never {
        throw new Error('Input discovery only plans queries');
      },
    });
  }
  for (;;) {
    try {
      await db.explain(ctx.sql, { signal });
      ctx.inputs = [...sources.keys()];
      return sources;
    } catch (error) {
      if (!(error instanceof NeedsInput)) throw error;
      await open(error.name);
    }
  }
}

export async function prepare(ctx: Context, options: RefreshOptions, checkpoint?: Meta) {
  const signal: AbortSignal = options.signal ?? new AbortController().signal;
  signal.throwIfAborted();
  const prior = checkpoint ?? ctx.store.meta(ctx.name);
  const sources = await openInputs(ctx, signal);
  signal.throwIfAborted();
  const providers = new Map<string, TableProvider>();
  for (const [name, source] of sources) providers.set(name, source.provider);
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
      // A mapping edit can reinterpret earlier files without field IDs
      // while leaving the snapshot and its change feed untouched.
      if (position.format === 'iceberg' && old.icebergNameMapping !== position.icebergNameMapping) {
        rebuild =
          old.icebergNameMapping === undefined
            ? 'Initialize Iceberg name mapping with a full refresh: ' + name
            : 'Iceberg name mapping changed: ' + name;
        break;
      }
      if (position.format === 'delta') {
        if (position.deltaFingerprint && !old.deltaFingerprint) {
          rebuild = 'Initialize Delta file identity with a full refresh: ' + name;
          break;
        }
        if (old.version === position.version && !isDeepStrictEqual(old, position)) {
          rebuild = 'Delta snapshot changed at the checkpoint version: ' + name;
          break;
        }
      }
    }
  const idle = !rebuild && !!prior && isDeepStrictEqual(prior.positions, positions);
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
  const values = [];
  const table = plan.tables[n]!;
  for (const { index, nullSafe } of table.join) {
    const value = row[index]!;
    if (value === null && !nullSafe) return undefined;
    values.push(keyValue(value, table.columns[index]!.type));
  }
  return keyOf(values);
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

// Removing a large batch by repeated findIndex/splice is quadratic on hot keys.
// Tally duplicate deletions, then compact survivors in their original order.
function removeRows(current: SqlRow[], removed: SqlRow[]) {
  if (removed.length === 1) {
    const at = current.findIndex((row) => isDeepStrictEqual(row, removed[0]));
    if (at < 0) throw new Error('Unmatched join input deletion');
    current.splice(at, 1);
    return;
  }
  const counts = new Map<string, number>();
  for (const row of removed) {
    const key = keyOf(row, true);
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  let keep = 0;
  for (const row of current) {
    const key = keyOf(row, true);
    const count = counts.get(key);
    if (!count) current[keep++] = row;
    else if (count === 1) counts.delete(key);
    else counts.set(key, count - 1);
  }
  if (counts.size) throw new Error('Unmatched join input deletion');
  current.length = keep;
}

// Apply dL against old R, then dR against new L. A pair added in the same
// refresh is counted exactly once, including duplicate rows in either input.
async function applyImages(ctx: Context, plan: Plan, deltas: Image[][], prior: Meta, signal: AbortSignal) {
  let groups = new Groups(plan, ctx.name, ctx.store, prior.size);
  const members: Commit['members'] = new Map();
  let verifyPairs = false;
  async function accumulate(inputs: SqlRow[][], sign: number) {
    const projection = await evaluate(plan, plan.projection, inputs, signal);
    for (const row of projection.rows) groups.add(row, sign);
  }
  async function project(n: number, batch: SqlRow[], matches: SqlRow[], sign: number) {
    if (
      verifyPairs ||
      !batch.length ||
      (plan.tables.length === 2 && !matches.length && !plan.tables[n]!.preserved)
    )
      return;
    const inputs = n === 0 ? [batch, matches] : [matches, batch];
    try {
      await accumulate(inputs, sign);
    } catch (error) {
      // New left rows can temporarily meet old right rows. Their product
      // may overflow even when both committed versions fit.
      if (getSqlErrorCode(error) !== 'NUMERIC_OUT_OF_RANGE' || !deltas[0]?.length || !deltas[1]?.length)
        throw error;
      verifyPairs = true;
    }
  }
  for (const [n, images] of deltas.entries()) {
    if (!images.length) continue;
    const table = plan.tables[n]!;
    const other = plan.tables[1 - n];
    const removed: SqlRow[] = [],
      added: SqlRow[] = [];
    for (const { row, sign } of images) (sign < 0 ? removed : added).push(row);
    const oldMatches: SqlRow[] = [],
      newMatches: SqlRow[] = [];
    const lostPadding: SqlRow[] = [],
      gainedPadding: SqlRow[] = [];
    if (other) {
      const changed = new Map<string, SqlRow[]>();
      members.set(table.name, changed);
      const deletes = indexRows(plan, n, removed);
      const inserts = indexRows(plan, n, added);
      for (const key of new Set([...deletes.keys(), ...inserts.keys()])) {
        const matches = members.get(other.name)?.get(key) ?? ctx.store.members(ctx.name, other.name, key);
        const current = ctx.store.members(ctx.name, table.name, key);
        const wasEmpty = current.length === 0;
        const before = deletes.get(key),
          after = inserts.get(key);
        if (before) removeRows(current, before);
        if (after) for (const row of after) current.push(row);
        changed.set(key, current);
        // A preserved row on the opposite side loses its null extension on
        // the first match and regains it on the last deletion. Evaluate these
        // rows through SQL too, so WHERE and FILTER see the padded nulls.
        for (const match of matches) {
          if (before) oldMatches.push(match);
          if (after) newMatches.push(match);
          if (other.preserved && wasEmpty !== (current.length === 0))
            (wasEmpty ? lostPadding : gainedPadding).push(match);
        }
      }
    }
    await project(n, removed, oldMatches, -1);
    await project(1 - n, lostPadding, [], -1);
    await project(n, added, newMatches, 1);
    await project(1 - n, gainedPadding, [], 1);
  }
  if (verifyPairs) {
    // Discard intermediate contributions. Re-evaluate only the affected
    // keys with each side pinned to the same version of the join.
    groups = new Groups(plan, ctx.name, ctx.store, prior.size);
    const keys = new Set([...members.values()].flatMap((index) => [...index.keys()]));
    for (const sign of [-1, 1]) {
      const inputs = plan.tables.map((table, n) => {
        const rows: SqlRow[] = [];
        const changed = sign > 0 ? members.get(table.name) : undefined;
        for (const key of keys) {
          const group = changed?.get(key) ?? ctx.store.members(ctx.name, table.name, key);
          for (const row of group) rows.push(row);
        }
        // Ordinary equality leaves null keys outside the join index.
        if (table.preserved)
          for (const image of deltas[n]!)
            if (image.sign === sign && joinKey(plan, n, image.row) === undefined) rows.push(image.row);
        return rows;
      });
      await accumulate(inputs, sign);
    }
  }
  await groups.finish(signal);
  return {
    members,
    buckets: groups.buckets,
    previous: groups.previous,
    size: groups.size,
    checkOrder: groups.checkOrder,
  };
}

// Cancel rewrite carryovers and intermediate changes while reading the feed.
class NetChanges {
  private readonly rows = new Map<string, { row: SqlRow; weight: number }>();
  add(image: Image) {
    const key = keyOf(image.row, true);
    const prior = this.rows.get(key);
    if (prior) prior.weight += image.sign;
    else this.rows.set(key, { row: image.row, weight: image.sign });
  }
  images() {
    const delta: Image[] = [];
    for (const { row, weight } of this.rows.values())
      for (let i = 0; i < Math.abs(weight); i++) delta.push({ row, sign: weight > 0 ? 1 : -1 });
    return delta;
  }
}

export async function refresh(ctx: Context, options: RefreshOptions, checkpoint?: Meta): Promise<Report> {
  const { plan, positions, prior, signal, sources, decision } = await prepare(ctx, options, checkpoint);
  const pageSize = (size: number) =>
    plan?.ranking ? Math.max(0, Math.min(plan.ranking.limit, size - plan.ranking.offset)) : size;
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
      total: pageSize(prior.size),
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
        order: plan?.ranking ? '' : (plan?.order ?? ''),
        ...(plan?.ranking && { ranking: plan.ranking }),
        incremental: !!plan,
        checkOrder,
        keys: plan?.grouped
          ? next.columns.filter((_, i) => plan.fields[i]!.op === 'key').map((c) => c.name)
          : [],
      },
      plan?.having ? { ...change, retainHidden: true } : change,
      strategy === 'full',
      ctx.history,
    );
    return {
      strategy,
      reason,
      version: saved.version,
      rowsRead,
      rowsWritten: saved.written,
      total: pageSize(next.size),
      sources: decision.sources,
    };
  };
  // LIMIT 0 binds the output schema but never evaluates the input expressions.
  if (plan?.ranking?.limit === 0) {
    const reuse = decision.strategy === 'incremental' && prior;
    const columns = reuse ? reuse.columns : (await evaluate(plan, ctx.sql, [], signal)).columns;
    return save(
      reuse ? 'incremental' : 'full',
      { columns, size: 0, inputSize: 0 },
      { buckets: new Map(), members: new Map() },
    );
  }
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
      const images = new NetChanges();
      try {
        for await (const img of source.changes(prior.positions.get(table.name)!, table.columns)) {
          rowsRead++;
          images.add(img);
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
      const changes = images.images();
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
  const db = session();
  const members: Commit['members'] = new Map();
  let inputSize = 0;
  if (plan.tables.length === 1) {
    const name = plan.tables[0]!.name;
    const { provider } = sources.get(name)!;
    db.register(name, {
      columns: provider.columns,
      async *scan(request) {
        // The cost model tracks all input rows before SQL filters. Push down
        // only the column selection and let the SQL engine apply predicates.
        for await (const batch of provider.scan({ columns: request.columns, signal })) {
          inputSize += batch.rowCount;
          rowsRead += batch.rowCount;
          yield batch;
        }
      },
    });
  } else {
    // Join indexes and change images share the same projected columns.
    const rows = await Promise.all(
      plan.tables.map((t) => scan(sources.get(t.name)!.provider, t.columns, signal)),
    );
    plan.tables.forEach((t, n) => {
      const input = rows[n]!;
      inputSize += input.length;
      db.register(t.name, memorySource(t.columns, input));
      members.set(t.name, indexRows(plan, n, input));
    });
    rowsRead += inputSize;
  }
  const groups = new Groups(plan, ctx.name, undefined, 0);
  if (typeof db.streamBatches === 'function') {
    const { batches } = await db.streamBatches(plan.projection, { signal });
    for await (const batch of batches) {
      signal.throwIfAborted();
      for (let i = 0; i < batch.rowCount; i++) {
        const row = batch.vectors.map((v) => v.get(i));
        groups.add(row, 1);
      }
    }
  } else {
    // Earlier iceberg-sql releases expose a single-pass row stream.
    const { rows } = await db.stream(plan.projection, { signal });
    for await (const row of rows) groups.add(row, 1);
  }
  await groups.finish(signal);
  const sizeBeforeCheck = inputSize;
  if (groups.checkOrder) await db.query(ctx.sql, { signal });
  return save(
    'full',
    { columns, size: groups.size, inputSize: sizeBeforeCheck },
    { buckets: groups.buckets, members },
    groups.checkOrder,
  );
}
