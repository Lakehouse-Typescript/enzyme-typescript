import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { FileStorage, openTable, type ByteRange, type DeltaTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { LocalTable, type IcebergTable } from 'iceberg-typescript/table';
import { icebergSource, type Column, type TableProvider, type SqlRow, type SqlValue } from 'iceberg-sql';

export type IcebergInput =
  string | URL | ((signal: AbortSignal) => Promise<IcebergTable<string | undefined>>);
export type DeltaInput = string | URL | ((signal: AbortSignal) => Promise<DeltaTable>);
export type Image = { row: SqlRow; sign: 1 | -1 };
export interface Position {
  format: 'iceberg' | 'delta';
  id: string;
  version: bigint | null;
  schema: unknown;
  // Null records a table without a mapping. Older checkpoints omit this field.
  icebergNameMapping?: string | null;
  files?: ReturnType<DeltaTable['files']>;
  deltaFingerprint?: string;
}
export interface Source {
  provider: TableProvider;
  position: Position;
  changes(from: Position, columns: readonly Column[]): AsyncIterable<Image>;
}
export type Load = (signal: AbortSignal) => Promise<Source>;

function project(columns: readonly Column[], row: object): SqlRow {
  return columns.map((c) => {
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
      position: {
        format: 'iceberg',
        id,
        version,
        schema: table.schema,
        icebergNameMapping: table.metadata.properties?.['schema.name-mapping.default'] ?? null,
      },
      async *changes(from, columns) {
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
            row: project(columns, change.row),
            sign: change.type === 'INSERT' || change.type === 'UPDATE_AFTER' ? 1 : -1,
          };
        }
      },
    };
  };
}

// Opening a snapshot, verifying its base and reading changes can all request
// the same immutable log entries. Share bytes only within this one refresh.
class RefreshStorage extends FileStorage {
  private readonly log = new Map<string, Uint8Array>();
  private remaining = 8 * 1024 * 1024;

  override async read(key: string, range?: ByteRange, signal?: AbortSignal) {
    if (!/^_delta_log\/\d{20}(?:\.json|\.checkpoint\..+)$/.test(key)) return super.read(key, range, signal);
    signal?.throwIfAborted();
    const id = range ? key + ':' + range.start + '-' + range.end : key;
    const cached = this.log.get(id);
    if (cached) return cached;
    const bytes = await super.read(key, range, signal);
    if (bytes.length <= this.remaining && this.log.size < 4096) {
      this.remaining -= bytes.length;
      this.log.set(id, bytes);
    }
    return bytes;
  }
}

// A restored copy can share a UUID and version with a different set of live
// rows. Delta checkpoints can reorder actions and decode long fields as bigint.
type DeltaFiles = ReturnType<DeltaTable['files']>;
function fileIdentity(file: DeltaFiles[number]) {
  const dv = file.deletionVector;
  const partitions = Object.keys(file.partitionValues)
    .sort()
    .map((key) => [key, file.partitionValues[key]]);
  return JSON.stringify([
    file.path,
    String(file.size),
    String(file.modificationTime),
    partitions,
    dv
      ? [dv.storageType, dv.pathOrInlineDv, dv.offset ?? null, String(dv.sizeInBytes), String(dv.cardinality)]
      : null,
  ]);
}

function deltaFingerprint(files: DeltaFiles) {
  const hash = createHash('sha256');
  for (const entry of files.map(fileIdentity).sort()) hash.update(entry);
  return hash.digest('hex');
}

export function delta(input: DeltaInput): Load {
  return async (signal) => {
    const table =
      typeof input === 'function' ? await input(signal) : await openTable(new RefreshStorage(input));
    const provider = deltaSource(table);
    const { metadata } = table;
    const cdf = metadata.configuration?.['delta.enableChangeDataFeed']?.toLowerCase() === 'true';
    const position: Position = {
      format: 'delta',
      id: metadata.id,
      version: table.version,
      schema: [table.schema, metadata.partitionColumns, table.protocol, metadata.configuration],
    };
    const files = table.files();
    if (cdf) position.deltaFingerprint = deltaFingerprint(files);
    else position.files = files;
    return {
      provider,
      position,
      async *changes(from, columns) {
        if (from.version === null || from.version > table.version) throw new Error('Delta history rewound');
        if (from.version === table.version) {
          if (
            cdf
              ? from.deltaFingerprint !== position.deltaFingerprint
              : !isDeepStrictEqual(from.files, position.files)
          )
            throw new Error('Delta snapshot changed at the checkpoint version');
          return;
        }
        let previous = from.files;
        if (cdf) {
          if (
            provider.columns.some((c) =>
              ['_change_type', '_commit_version', '_commit_timestamp'].includes(c.name),
            )
          )
            throw new Error('Reserved change feed column');
          if (!from.deltaFingerprint) throw new Error('Initialize Delta file identity with a full refresh');
          // atVersion loads snapshot metadata without reading the old data files.
          const base = await table.atVersion(from.version);
          signal.throwIfAborted();
          previous = base.files();
          if (base.metadata.id !== from.id || deltaFingerprint(previous) !== from.deltaFingerprint)
            throw new Error('Delta history diverged at the checkpoint version');
        }
        // A verified append needs only a scan of the new files. Rewrites and
        // multi-commit change feeds use Delta's own before and after images.
        if (
          previous &&
          (!cdf || (from.version + 1n === table.version && files.length > previous.length)) &&
          files.length >= previous.length &&
          !files.some((f) => f.deletionVector) &&
          previous.every((f, n) => fileIdentity(f) === fileIdentity(files[n]!)) &&
          new Set(files.map((f) => f.path)).size === files.length
        ) {
          const paths = files.slice(previous.length).map((f) => f.path);
          if (paths.length)
            for await (const row of table.selectFiles(paths).scan({ signal }))
              yield { row: project(columns, row), sign: 1 };
          return;
        }
        if (!cdf) throw new Error('Delta rewrite requires a change feed');
        for await (const row of table.changes(from.version + 1n, table.version)) {
          signal.throwIfAborted();
          yield {
            row: project(columns, row),
            sign: row._change_type === 'delete' || row._change_type === 'update_preimage' ? -1 : 1,
          };
        }
      },
    };
  };
}

export async function scan(provider: TableProvider, columns: readonly Column[], signal: AbortSignal) {
  const rows: SqlRow[] = [];
  for await (const batch of provider.scan({ columns, signal })) {
    signal.throwIfAborted();
    for (let n = 0; n < batch.rowCount; n++) rows.push(batch.vectors.map((v) => v.get(n)));
  }
  return rows;
}
