import assert from 'node:assert/strict';
import { test } from 'node:test';
import { memorySource } from 'iceberg-sql';
import { refresh } from '../dist/refresh.js';
import { Store } from '../dist/store.js';

test('bootstrap projects only referenced columns and counts inputs before filtering', async (t) => {
  const store = new Store(':memory:');
  t.after(() => store.close());
  const columns = ['id', 'unused', 'price'].map((name) => ({ name, type: 'integer' }));
  const requested = [];
  let cancel;
  const provider = {
    columns,
    async *scan(request) {
      requested.push(request.columns.map((c) => c.name).sort());
      for (const rows of [
        [
          [1, 30, 1],
          [2, 10, 20],
        ],
        [
          [3, 15, 3],
          [4, 18, 5],
        ],
      ]) {
        yield* memorySource(columns, rows).scan(request);
        cancel?.abort();
      }
    },
  };
  const name = 'totals';
  const sql = 'SELECT SUM(price) AS total FROM orders WHERE id > 2';
  const source = async () => ({
    provider,
    position: { id: 'orders', format: 'iceberg', version: 1n, schema: columns },
  });
  const ctx = { store, name, sql, loaders: new Map([['orders', source]]), options: {}, history: 2 };
  const first = await refresh(ctx, {});
  assert.equal(first.rowsRead, 4);
  assert.deepEqual(requested, [['id', 'price']]);
  const snapshot = store.snapshot(name, sql);
  assert.equal(snapshot.meta.inputSize, 4);
  assert.deepEqual(snapshot.updates[0].rows, [[8n]]);
  cancel = new AbortController();
  await assert.rejects(refresh(ctx, { full: true, signal: cancel.signal }), { name: 'AbortError' });
  assert.deepEqual(store.snapshot(name, sql), snapshot);
});

test('the join index and grouped counts use SQL integer equality after a typed scan', async (t) => {
  const store = new Store(':memory:');
  t.after(() => store.close());
  const name = 'accounts';
  const sql = `SELECT o.shop, COUNT(DISTINCT o.customer, s.city) AS buyers, COUNT(*) AS orders
    FROM orders o JOIN stores s ON o.shop = s.id GROUP BY o.shop`;
  const orders = [
    [1n, 'A'],
    [1, 'A'],
  ];
  const source = (id, fields, rows) => async () => {
    const columns = Object.entries(fields).map(([name, type]) => ({ name, type }));
    return {
      provider: memorySource(columns, rows),
      position: { id, format: 'iceberg', version: BigInt(rows.length), schema: columns },
      async *changes(from) {
        for (const row of rows.slice(Number(from.version))) yield { row, sign: 1 };
      },
    };
  };
  const loaders = new Map([
    ['orders', source('orders', { shop: 'bigint', customer: 'string' }, orders)],
    ['stores', source('stores', { id: 'bigint', city: 'string' }, [[1n, 'Oslo']])],
  ]);
  const ctx = { store, name, sql, loaders, options: { policy: 'incremental' }, history: 2 };
  await refresh(ctx, {});
  const read = () => store.snapshot(name, sql).updates.flatMap((u) => u.rows);
  assert.deepEqual(read(), [[1n, 1n, 2n]]);
  orders.push([1, 'B']);
  assert.equal((await refresh(ctx, {})).strategy, 'incremental');
  assert.deepEqual(read(), [[1n, 2n, 3n]]);
});
