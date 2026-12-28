import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { memorySource } from 'iceberg-sql';
import { refresh } from '../dist/refresh.js';
import { Store } from '../dist/store.js';
import { join } from 'node:path';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
const root = await mkdtemp(join(tmpdir(), 'enzyme-joins-'));
const path = join(root, 'db');
let store = new Store(path);
const ref = new DatabaseSync(':memory:');
const key = 'a.shop = b.shop AND a.city IS NOT DISTINCT FROM b.city';
const sqls = ['LEFT', 'RIGHT', 'FULL OUTER', 'INNER'].flatMap((kind) => [
  'SELECT a.id AS aid,b.id AS bid FROM a ' + kind + ' JOIN b ON ' + key,
  'SELECT DISTINCT a.city AS home,b.shop AS branch FROM a ' +
    kind +
    ' JOIN b ON a.shop IS NOT DISTINCT FROM b.shop WHERE a.id IS NULL OR b.id IS NULL',
  'SELECT a.city AS home,b.shop AS branch,COUNT(*) AS n, COUNT(DISTINCT a.id) FILTER (WHERE b.id IS NOT NULL) AS matches,SUM(b.id) FILTER (WHERE a.id > 1) AS total FROM a ' +
    kind +
    ' JOIN b ON ' +
    key +
    ' GROUP BY a.city,b.shop',
  'SELECT COUNT(*) FILTER (WHERE a.id IS NULL OR b.id IS NULL) AS missing, SUM(DISTINCT b.id) AS total, COUNT(DISTINCT a.shop) AS n FROM a ' +
    kind +
    ' JOIN b ON a.shop = b.shop',
]);
const cols = [
  { name: 'id', type: 'bigint' },
  { name: 'shop', type: 'bigint' },
  { name: 'city', type: 'string' },
];
let seed = 72253;
// A fixed seed makes a failing version repeatable.
function gen(n) {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  return Math.floor((n * seed) / 2 ** 32);
}
const row = () => [BigInt(gen(5)), [1n, 2n, 3n, null][gen(4)], ['Oslo', 'Rio', null][gen(3)]];
// Compare multisets, including the number of duplicate null-extended rows.
const keyOf = (r) => JSON.stringify(r, (_, v) => (typeof v === 'bigint' ? ['integer', String(v)] : v));
const sort = (rows) => rows.map(keyOf).sort();
const data = { a: [], b: [] },
  loaders = new Map();
for (const name of ['a', 'b']) ref.exec('CREATE TABLE ' + name + ' (id INTEGER,shop INTEGER,city TEXT)');
let checks = 0;
try {
  for (let step = 0; step < 60; step++) {
    if (step && step % 10 === 0) {
      store.close();
      store = new Store(path);
    }
    for (const name of ['a', 'b']) {
      const rows = data[name];
      const changes = [];
      let removed = step % 13 === 0 ? rows.length : gen(5);
      while (removed-- > 0 && rows.length)
        changes.push({ row: rows.splice(gen(rows.length), 1)[0], sign: -1 });
      let added = step % 11 === 0 ? 0 : gen(6);
      while (added-- > 0) {
        const x = rows.length && gen(3) === 0 ? rows[gen(rows.length)] : row();
        changes.push({ row: x, sign: 1 });
        rows.push(x);
      }
      ref.exec('DELETE FROM ' + name);
      const insert = ref.prepare('INSERT INTO ' + name + ' VALUES (?,?,?)');
      rows.forEach((r) => insert.run(...r));
      loaders.set(name, async () => ({
        provider: memorySource(cols, rows),
        position: { id: name, format: 'delta', version: BigInt(step), schema: cols },
        async *changes() {
          yield* changes;
        },
      }));
    }
    for (const [i, sql] of sqls.entries()) {
      const name = 'v' + i;
      const report = await refresh(
        { store, name, sql, loaders, options: { policy: 'incremental' }, history: 2 },
        {},
      );
      assert.equal(report.strategy, step ? 'incremental' : 'full');
      const actual = sort(store.snapshot(name, sql).updates.flatMap((u) => u.rows));
      const query = ref.prepare(sql);
      query.setReturnArrays(true);
      query.setReadBigInts(true);
      assert.deepEqual(actual, sort(query.all()), 'step ' + step + ' ' + sql);
      checks++;
    }
  }
  console.log(checks + ' SQLite comparisons passed across 60 versions, 16 queries and 5 restarts.');
} finally {
  store.close();
  ref.close();
  await rm(root, { recursive: true, force: true });
}
