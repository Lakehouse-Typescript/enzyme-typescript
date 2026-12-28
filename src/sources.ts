import { isDeepStrictEqual } from 'node:util';
import { openTable, type DeltaTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { LocalTable, type IcebergTable } from 'iceberg-typescript/table';
import { icebergSource, type TableProvider, type SqlRow, type SqlValue } from 'iceberg-sql';

export type IcebergInput =
  string | URL | ((signal: AbortSignal) => Promise<IcebergTable<string | undefined>>);
export type DeltaInput = string | URL | ((signal: AbortSignal) => Promise<DeltaTable>);
export type Image = { row: SqlRow; sign: 1 | -1 };
export interface Position {
  format: 'iceberg' | 'delta';
  id: string;
  version: bigint | null;
  schema: unknown;
  files?: ReturnType<DeltaTable['files']>;
}
export interface Source {
  provider: TableProvider;
  position: Position;
  changes(from: Position): AsyncIterable<Image>;
}
export type Load = (signal: AbortSignal) => Promise<Source>;

function project(provider: TableProvider, row: object): SqlRow {
  return provider.columns
    .filter((c) => !c.hidden)
    .map((c) => {
      if (!Object.hasOwn(row, c.name)) throw new Error('Missing change column ' + c.name);
      return Reflect.get(row, c.name) as SqlValue;
    });
}

export function iceberg(input: IcebergInput): Load {
  return async (signal) => {
    const table = typeof input === 'function' ? await input(signal) : await LocalTable.open(input);
    const provider = icebergSource(table);
    const version = table.currentSnapshot()?.['snapshot-id'] ?? null;
    const id = table.uuid();
    if (!id) throw new Error('Iceberg views require table identity');
    return {
      provider,
      position: { format: 'iceberg', id, version, schema: table.schema },
      async *changes(from) {
        if (version === from.version) return;
        if (version === null || table.metadata['format-version'] < 2)
          throw new Error('Iceberg lineage requires bootstrap');
        const lineage = new Map(table.metadata.snapshots?.map((s) => [s['snapshot-id'], s]));
        let cursor: bigint | undefined = version;
        const visited = new Set<bigint>();
        while (cursor !== undefined && cursor !== from.version) {
          const snapshot = lineage.get(cursor);
          if (!snapshot || visited.has(cursor)) throw new Error('Incomplete Iceberg history');
          visited.add(cursor);
          cursor = snapshot['parent-snapshot-id'];
        }
        if (from.version !== null && (cursor !== from.version || !lineage.has(from.version)))
          throw new Error('Iceberg checkpoint is outside retained ancestry');
        for await (const change of table.scanChanges({
          mode: 'file',
          signal,
          toSnapshot: version,
          ...(from.version !== null && { fromSnapshotExclusive: from.version }),
        })) {
          signal.throwIfAborted();
          yield {
            row: project(provider, change.row),
            sign: change.type === 'INSERT' || change.type === 'UPDATE_AFTER' ? 1 : -1,
          };
        }
      },
    };
  };
}

export function delta(input: DeltaInput): Load {
  return async (signal) => {
    const table = typeof input === 'function' ? await input(signal) : await openTable(input);
    const provider = deltaSource(table);
    const cdf = table.metadata.configuration?.['delta.enableChangeDataFeed']?.toLowerCase() === 'true';
    const position: Position = {
      format: 'delta',
      id: table.metadata.id,
      version: table.version,
      schema: [table.schema, table.metadata.partitionColumns, table.protocol, table.metadata.configuration],
    };
    if (!cdf) position.files = table.files();
    return {
      provider,
      position,
      async *changes(from) {
        if (from.version === table.version) return;
        if (from.version === null || from.version > table.version) throw new Error('Delta history rewound');
        if (!cdf) {
          const prior = from.files;
          const next = position.files!;
          if (
            !prior ||
            next.length < prior.length ||
            !prior.every((f, n) => isDeepStrictEqual(f, next[n])) ||
            next.some((f) => f.deletionVector) ||
            new Set(next.map((f) => f.path)).size !== next.length
          )
            throw new Error('Delta rewrite requires a change feed');
          const paths = next.slice(prior.length).map((f) => f.path);
          if (paths.length)
            for await (const row of table.selectFiles(paths).scan({ signal }))
              yield { row: project(provider, row), sign: 1 };
          return;
        }
        if (
          provider.columns.some((c) =>
            ['_change_type', '_commit_version', '_commit_timestamp'].includes(c.name),
          )
        )
          throw new Error('Reserved change feed column');
        for await (const row of table.changes(from.version + 1n, table.version)) {
          signal.throwIfAborted();
          yield {
            row: project(provider, row),
            sign: row._change_type === 'delete' || row._change_type === 'update_preimage' ? -1 : 1,
          };
        }
      },
    };
  };
}

export async function scan(provider: TableProvider, signal: AbortSignal) {
  const rows: SqlRow[] = [];
  for await (const batch of provider.scan({ columns: provider.columns.filter((c) => !c.hidden), signal })) {
    signal.throwIfAborted();
    for (let n = 0; n < batch.rowCount; n++) rows.push(batch.vectors.map((v) => v.get(n)));
  }
  return rows;
}
