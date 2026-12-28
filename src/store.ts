import { randomUUID } from 'node:crypto';
import { dirname, resolve } from 'node:path';
import { mkdirSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { serialize, deserialize } from 'node:v8';
import { isDeepStrictEqual } from 'node:util';
import type { Column, SqlRow } from 'iceberg-sql';
import type { Position } from './sources.js';
import type { Bucket } from './aggregate.js';

export interface Cursor {
  generation: string;
  version: number;
}
export interface Meta extends Cursor {
  sql: string;
  positions: Map<string, Position>;
  columns: readonly Column[];
  order: string;
  size: number;
  inputSize: number;
  incremental: boolean;
  checkOrder: boolean;
  keys: string[];
}
export interface Update {
  key: string;
  rows: readonly SqlRow[];
  before?: readonly SqlRow[];
}
export interface Commit {
  buckets: Map<string, Bucket>;
  members: Map<string, Map<string, SqlRow[]>>;
}
function decode<T>(data: unknown): T {
  return deserialize(data as Uint8Array) as T;
}
export class Store {
  private readonly db: DatabaseSync;
  constructor(path: string) {
    if (path !== ':memory:') mkdirSync(dirname(resolve(path)), { recursive: true });
    this.db = new DatabaseSync(path);
    this.db.exec(`
      PRAGMA busy_timeout=5000;
      PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS enzyme_views(name TEXT PRIMARY KEY, data BLOB NOT NULL);
      CREATE TABLE IF NOT EXISTS enzyme_outputs(name TEXT, k TEXT, data BLOB NOT NULL, PRIMARY KEY(name,k));
      CREATE TABLE IF NOT EXISTS enzyme_members(name TEXT, source TEXT, k TEXT, data BLOB NOT NULL, PRIMARY KEY(name,source,k));
      CREATE TABLE IF NOT EXISTS enzyme_log(name TEXT, version INTEGER, data BLOB NOT NULL, PRIMARY KEY(name,version));
    `);
  }
  close() {
    this.db.close();
  }
  meta(name: string) {
    const row = this.db.prepare('SELECT data FROM enzyme_views WHERE name=?').get(name);
    return row && decode<Meta>(row.data);
  }
  bucket(name: string, key: string) {
    const row = this.db.prepare('SELECT data FROM enzyme_outputs WHERE name=? AND k=?').get(name, key);
    return row && decode<Bucket>(row.data);
  }
  members(name: string, source: string, key: string) {
    const row = this.db
      .prepare('SELECT data FROM enzyme_members WHERE name=? AND source=? AND k=?')
      .get(name, source, key);
    return row ? decode<SqlRow[]>(row.data) : [];
  }
  private all(name: string) {
    const updates: Update[] = [];
    for (const row of this.db
      .prepare('SELECT k,data FROM enzyme_outputs WHERE name=? ORDER BY rowid')
      .iterate(name))
      updates.push({ key: String(row.k), rows: decode<Bucket>(row.data).rows });
    return updates;
  }
  snapshot(name: string, sql: string, cursor?: Cursor) {
    this.db.exec('BEGIN');
    try {
      const meta = this.meta(name);
      if (!meta || meta.sql !== sql) throw new Error('Refresh the view before reading this definition');
      const { generation, version } = meta;
      if (
        cursor &&
        (cursor.generation !== generation ||
          cursor.version > version ||
          !Number.isSafeInteger(cursor.version) ||
          cursor.version < 1)
      )
        throw new Error('Checkpoint changed. Replay the view with a full refresh.');
      let updates: Update[];
      if (!cursor) updates = this.all(name);
      else {
        const latest = new Map<string, Update>();
        let expected = cursor.version;
        for (const row of this.db
          .prepare('SELECT version,data FROM enzyme_log WHERE name=? AND version>? ORDER BY version')
          .iterate(name, cursor.version)) {
          if (row.version !== ++expected)
            throw new Error('View history expired. Replay with a full refresh.');
          for (const update of decode<Update[]>(row.data)) {
            const earliest = latest.get(update.key);
            if (earliest) update.before = earliest.before ?? [];
            latest.set(update.key, update);
          }
        }
        if (expected !== version) throw new Error('View history expired. Replay with a full refresh.');
        updates = [...latest.values()];
      }
      return { meta, updates };
    } finally {
      this.db.exec('ROLLBACK');
    }
  }
  commit(
    name: string,
    prior: Meta | undefined,
    next: Omit<Meta, keyof Cursor>,
    change: Commit,
    rebuild: boolean,
    history: number,
  ) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const current = this.meta(name);
      if (current?.generation !== prior?.generation || current?.version !== prior?.version)
        throw new Error('Concurrent view update. Retry refresh.');
      const generation =
        !prior ||
        prior.sql !== next.sql ||
        !isDeepStrictEqual(prior.keys, next.keys) ||
        !isDeepStrictEqual(prior.columns, next.columns)
          ? randomUUID()
          : prior.generation;
      const version = generation === prior?.generation ? prior.version + 1 : 1;
      if (version === 1) this.db.prepare('DELETE FROM enzyme_log WHERE name=?').run(name);
      const updates: Update[] = [];
      const previous = new Map<string, readonly SqlRow[]>();
      if (rebuild) {
        if (version > 1)
          for (const { key, rows } of this.all(name)) {
            if (!change.buckets.has(key)) updates.push({ key, rows: [], before: rows });
            else previous.set(key, rows);
          }
        this.db.prepare('DELETE FROM enzyme_outputs WHERE name=?').run(name);
        this.db.prepare('DELETE FROM enzyme_members WHERE name=?').run(name);
      }
      const put = this.db.prepare(
        'INSERT INTO enzyme_outputs VALUES (?,?,?) ON CONFLICT(name,k) DO UPDATE SET data=excluded.data',
      );
      const drop = this.db.prepare('DELETE FROM enzyme_outputs WHERE name=? AND k=?');
      for (const [key, bucket] of change.buckets) {
        const before = rebuild ? previous.get(key) : this.bucket(name, key)?.rows;
        if (bucket.rows.length) put.run(name, key, serialize(bucket));
        else drop.run(name, key);
        if (!isDeepStrictEqual(before ?? [], bucket.rows))
          updates.push({ key, rows: bucket.rows, before: before ?? [] });
      }
      const index = this.db.prepare('INSERT OR REPLACE INTO enzyme_members VALUES (?,?,?,?)');
      const forget = this.db.prepare('DELETE FROM enzyme_members WHERE name=? AND source=? AND k=?');
      for (const [source, groups] of change.members)
        for (const [key, rows] of groups) {
          if (rows.length) index.run(name, source, key, serialize(rows));
          else forget.run(name, source, key);
        }
      const meta: Meta = { ...next, generation, version };
      this.db.prepare('INSERT OR REPLACE INTO enzyme_views VALUES (?,?)').run(name, serialize(meta));
      this.db.prepare('INSERT INTO enzyme_log VALUES (?,?,?)').run(name, version, serialize(updates));
      this.db.prepare('DELETE FROM enzyme_log WHERE name=? AND version<=?').run(name, version - history);
      this.db.exec('COMMIT');
      return { version, written: updates.length };
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }
}
