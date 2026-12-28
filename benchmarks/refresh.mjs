// npm run build && node --expose-gc benchmarks/refresh.mjs [path/to/other/dist]
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { pathToFileURL } from 'node:url';
import { memorySource } from 'iceberg-sql';

const trials = Number(process.env.TRIALS ?? 5);
assert.ok(Number.isSafeInteger(trials) && trials > 0, 'TRIALS must be a positive integer');
const columns = ['id', 'shop', 'cents'].map((name) => ({ name, type: 'integer' }));

async function build(label, dir) {
  const { refresh } = await import(new URL('refresh.js', dir));
  const { Store } = await import(new URL('store.js', dir));
  return { label, refresh, Store };
}

function workload(name, size, changed, join, skew = false) {
  const orders = Array.from({ length: size }, (_, i) => [i, skew ? 0 : i, i + 1]);
  const shops = join ? orders.slice(0, skew ? 1 : size) : [];
  // Delete from the tail in reverse order to exercise many retractions on one join key.
  const delta = skew
    ? orders
        .slice(-changed)
        .reverse()
        .map((row) => ({ row, sign: -1 }))
    : orders.slice(0, changed).map(([i, key, amount]) => ({ row: [size + i, key, amount], sign: 1 }));
  const next = skew ? orders.slice(0, -changed) : orders.concat(delta.map((d) => d.row));
  const sql =
    'SELECT o.shop, SUM(o.cents) AS total, COUNT(*) AS n FROM orders o' +
    (join ? ' JOIN shops s ON o.shop = s.id' : '') +
    ' GROUP BY o.shop';
  return { name, sql, orders, shops, next, delta, skew };
}

function source(id, rows, version = 1n, changes = []) {
  const provider = memorySource(columns, rows);
  return async () => ({
    provider,
    position: { format: 'delta', id, version, schema: columns },
    async *changes() {
      yield* changes;
    },
  });
}

function checkRows(updates, { orders, delta, skew }, after, changesOnly = false) {
  const count = skew ? 1 : changesOnly ? delta.length : orders.length;
  const seen = new Set();
  for (const { rows } of updates) {
    assert.equal(rows.length, 1);
    const [key, sum, n] = rows[0];
    assert.ok(Number.isInteger(key) && key >= 0 && key < count);
    seen.add(key);
    const copies = skew ? orders.length - (after ? delta.length : 0) : after && key < delta.length ? 2 : 1;
    assert.equal(n, BigInt(copies));
    assert.equal(sum, BigInt(skew ? (copies * (copies + 1)) / 2 : (key + 1) * copies));
  }
  assert.equal(updates.length, count);
  assert.equal(seen.size, count);
}

async function run({ refresh, Store }, input) {
  const { name, sql, orders, shops, next, delta, skew } = input;
  const dir = await mkdtemp(join(tmpdir(), 'enzyme-bench-'));
  const path = join(dir, 'views.sqlite');
  const store = new Store(path);
  try {
    const loaders = new Map([['orders', source('orders', orders)]]);
    if (shops.length) loaders.set('shops', source('shops', shops));
    const ctx = { name, sql, store, loaders, options: { policy: 'incremental' }, history: 128 };
    global.gc?.();
    const start = performance.now();
    const first = await refresh(ctx, {});
    const bootstrap = performance.now() - start;
    assert.equal(first.strategy, 'full');
    assert.equal(first.rowsRead, orders.length + shops.length);
    assert.equal(first.rowsWritten, skew ? 1 : orders.length);
    assert.equal(first.total, first.rowsWritten);
    const { meta, updates } = store.snapshot(name, sql);
    checkRows(updates, input, false);
    const db = new DatabaseSync(path, { readOnly: true });
    let bytes;
    try {
      const { page_count } = db.prepare('PRAGMA page_count').get();
      const { page_size } = db.prepare('PRAGMA page_size').get();
      bytes = page_count * page_size;
    } finally {
      db.close();
    }

    loaders.set('orders', source('orders', next, 2n, delta));
    global.gc?.();
    const updateStart = performance.now();
    const second = await refresh(ctx, {});
    const incremental = performance.now() - updateStart;
    assert.equal(second.strategy, 'incremental');
    assert.equal(second.rowsRead, delta.length);
    assert.equal(second.rowsWritten, skew ? 1 : delta.length);
    assert.equal(second.total, first.total);
    checkRows(store.snapshot(name, sql, meta).updates, input, true, true);
    checkRows(store.snapshot(name, sql).updates, input, true);
    return { bootstrap, incremental, bytes };
  } finally {
    store.close();
    await rm(dir, { recursive: true, force: true });
  }
}

function median(values) {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

const builds = [await build('current', new URL('../dist/', import.meta.url))];
if (process.argv[2]) builds.push(await build('other', pathToFileURL(resolve(process.argv[2]) + '/')));
const results = [];
for (const input of [
  workload('15k groups, 7.5k inserts', 15_000, 7_500, false),
  workload('5k join keys, 2.5k inserts', 5_000, 2_500, true),
  workload('2k orders, 700 deletes on one key', 2_000, 700, true, true),
]) {
  const samples = new Map(builds.map((b) => [b, []]));
  for (let i = 0; i <= trials; i++) {
    for (const b of i % 2 ? builds.toReversed() : builds) {
      const result = await run(b, input);
      if (i) samples.get(b).push(result);
    }
  }
  for (const [b, runs] of samples) {
    const typical = (key) => median(runs.map((run) => run[key]));
    results.push({
      workload: input.name,
      build: b.label,
      'bootstrap ms': typical('bootstrap').toFixed(1),
      'incremental ms': typical('incremental').toFixed(1),
      'initial DB bytes': typical('bytes'),
    });
  }
}
console.log(
  `Node ${process.version}, in-memory sources, SQLite file, medians of ${trials} trials after warmup`,
);
console.table(results);
