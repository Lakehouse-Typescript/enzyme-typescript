import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { isDeepStrictEqual } from 'node:util';
import { memorySource, type Column, type SqlRow, type SqlValue, type TableProvider } from 'iceberg-sql';
import { session } from './plan.js';
import {
  prepare,
  refresh,
  type Context,
  type ViewOptions,
  type RefreshOptions,
  type Report,
} from './refresh.js';
import { iceberg, delta, type DeltaInput, type IcebergInput, type Load } from './sources.js';
import { Store, type Cursor } from './store.js';

export type { ViewOptions, RefreshOptions, Report, Cursor, IcebergInput, DeltaInput, SqlValue };
export type Row = Record<string, SqlValue>;
export interface ViewChange extends Row {
  _change_type: 'insert' | 'delete' | 'update_postimage';
  _commit_version: bigint;
}
export interface EnzymeOptions {
  checkpoint?: string;
  history?: number;
}
export interface Snapshot {
  identity: string;
  snapshot: { format: 'enzyme'; version: bigint };
  source: TableProvider;
}

function objects(columns: readonly Column[], rows: readonly SqlRow[]): Row[] {
  return rows.map((row) => Object.fromEntries(columns.map((c, n) => [c.name, row[n]!])));
}

export class MaterializedView {
  readonly id: string;
  private running: Promise<unknown> = Promise.resolve();
  /** @internal */
  static fromContext(ctx: Context): MaterializedView {
    return new MaterializedView(ctx);
  }

  private constructor(private readonly ctx: Context) {
    this.id = JSON.stringify(['enzyme', ctx.name, ctx.sql]);
  }
  async explain(options: RefreshOptions = {}) {
    return (await prepare(this.ctx, options)).decision;
  }
  refresh(options: RefreshOptions = {}): Promise<Report> {
    return this.enqueue(() => refresh(this.ctx, options));
  }
  private enqueue<T>(run: () => Promise<T>) {
    const next = this.running.then(run, run);
    this.running = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }
  private replay(cursor?: Cursor, options: RefreshOptions = {}) {
    const resume = cursor === undefined ? undefined : { ...cursor };
    return this.enqueue(async () => {
      options.signal?.throwIfAborted();
      const { store, name, sql } = this.ctx;
      // Validate before refreshing. A refresh can prune the oldest retained
      // changes, so keep them here and read only the new tail afterwards.
      const prior = resume && store.snapshot(name, sql, resume);
      await refresh(this.ctx, options, prior?.meta);
      return store.snapshot(name, sql, prior?.meta, prior?.updates);
    });
  }
  private async result(signal?: AbortSignal) {
    const { meta, updates } = this.ctx.store.snapshot(this.ctx.name, this.ctx.sql);
    const tuples = updates.flatMap((u) => u.rows);
    if (!meta.order) return { meta, rows: tuples };
    const db = session();
    db.register('view_rows', memorySource(meta.columns, tuples));
    const { rows } = await db.query('SELECT * FROM view_rows ORDER BY ' + meta.order, { signal });
    return { meta, rows };
  }
  async read(): Promise<Row[]> {
    const { meta, rows } = await this.result();
    return objects(meta.columns, rows);
  }
  /** Emit a Lakeflow connector for merges into a dedicated keyed table. */
  changes(keys: readonly string[]) {
    const fields = [...keys];
    if (!fields.length || new Set(fields).size !== fields.length)
      throw new Error('Specify distinct grouping keys');
    return {
      id: JSON.stringify(['enzyme-changes', this.id, fields]),
      read: async (cursor?: Cursor) => {
        const { meta, updates } = await this.replay(cursor);
        if (meta.keys.length !== fields.length || !fields.every((key) => meta.keys.includes(key)))
          throw new Error('Use all projected grouping columns as merge keys');
        if (
          meta.columns.some((c) =>
            ['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id'].includes(c.name),
          )
        )
          throw new Error('Alias the reserved change-feed columns');
        const rows: ViewChange[] = [];
        for (const change of updates) {
          const before = change.before?.[0];
          const after = change.rows[0];
          if (isDeepStrictEqual(before, after)) continue;
          const record = objects(meta.columns, [after ?? before!])[0]!;
          if (fields.some((key) => record[key] === null)) throw new Error('Merge keys must be non-null');
          rows.push({
            ...record,
            _change_type: !after ? 'delete' : before ? 'update_postimage' : 'insert',
            _commit_version: BigInt(meta.version),
          });
        }
        return { rows, cursor: { generation: meta.generation, version: meta.version } };
      },
    };
  }
  /** Replay updates after a consumer's last successfully committed version. */
  async poll(cursor?: Cursor, options: RefreshOptions = {}) {
    const { meta, updates } = await this.replay(cursor, options);
    const { generation, version } = meta;
    return {
      cursor: { generation, version },
      updates: updates.map((u) => ({ key: u.key, rows: objects(meta.columns, u.rows) })),
    };
  }
  async snapshotProvider(signal: AbortSignal): Promise<Snapshot> {
    await this.refresh({ signal });
    const { meta, rows } = await this.result(signal);
    return {
      identity: JSON.stringify([this.id, meta.generation, meta.version]),
      snapshot: { format: 'enzyme', version: BigInt(meta.version) },
      source: memorySource(meta.columns, rows),
    };
  }
}

export class Enzyme {
  private readonly store: Store;
  private readonly loaders = new Map<string, Load>();
  private readonly history: number;
  constructor(options: EnzymeOptions = {}) {
    this.history = options.history ?? 128;
    if (!Number.isSafeInteger(this.history) || this.history < 1)
      throw new RangeError('Expected a positive history length');
    this.store = new Store(options.checkpoint ?? ':memory:');
  }
  private register(name: string, load: Load) {
    if (!/^[a-z_]\w*$/i.test(name) || this.loaders.has(name.toLowerCase()))
      throw new Error('Expected a unique SQL table name: ' + name);
    this.loaders.set(name.toLowerCase(), load);
    return this;
  }
  registerIceberg(name: string, input: IcebergInput) {
    return this.register(name, iceberg(input));
  }
  registerIcebergCatalog(name: string, catalog: Pick<RestCatalog, 'openTable'>, id: TableIdentifier) {
    const key = structuredClone(id);
    return this.registerIceberg(name, (signal) => catalog.openTable(key, { signal }));
  }
  registerDelta(name: string, input: DeltaInput) {
    return this.register(name, delta(input));
  }
  view(name: string, sql: string, options: ViewOptions = {}) {
    if (!name.trim() || !sql.trim()) throw new Error('Expected a view name and SQL query');
    if (options.policy && !['auto', 'incremental', 'full'].includes(options.policy))
      throw new Error('Unknown refresh policy');
    if (
      options.maxChangeRatio !== undefined &&
      (!Number.isFinite(options.maxChangeRatio) || options.maxChangeRatio < 0)
    )
      throw new RangeError('Expected a nonnegative change ratio');
    return MaterializedView.fromContext({
      name,
      sql,
      store: this.store,
      loaders: new Map(this.loaders),
      options: { ...options },
      history: this.history,
    });
  }
  close() {
    this.store.close();
  }
}

export type RefreshPlan = Awaited<ReturnType<MaterializedView['explain']>>;
export type ViewChangeSource = ReturnType<MaterializedView['changes']>;
export type PollResult = Awaited<ReturnType<MaterializedView['poll']>>;
