import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { defineSchema, equal, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { SqlSession, icebergSource, memorySource } from 'iceberg-sql';
import { Enzyme } from 'enzyme-typescript';
import { Groups } from '../dist/aggregate.js';
import { analyze, evaluate } from '../dist/plan.js';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-distinct-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders');
  const schema = s.struct({
    id: s.long(),
    store: s.long(),
    customer: s.string().nullable(),
    cents: s.long().nullable(),
    paid: s.boolean().nullable(),
  });
  const orders = await createTable(path, schema, { changeDataFeed: true });
  const shops = join(root, 'shops');
  const stores = await LocalTable.create(
    shops,
    defineSchema([required('id', 'long'), required('city', 'string')]),
    { formatVersion: 2 },
  );
  function start() {
    return new Enzyme({ checkpoint: join(root, 'checkpoint.sqlite') })
      .registerDelta('orders', path)
      .registerIceberg('stores', shops);
  }
  async function compare(view, query) {
    const db = new SqlSession();
    db.register('orders', deltaSource(await openTable(path)));
    db.register('stores', icebergSource(await LocalTable.open(shops)));
    const { rows, columns } = await db.query(query);
    assert.deepEqual(
      await view.read(),
      rows.map((row) => Object.fromEntries(columns.map((col, i) => [col.name, row[i]]))),
    );
  }
  return { start, orders, stores, compare };
}

const order = (id, customer, cents, paid = true, store = 1n) => ({ id, customer, cents, paid, store });
const strict = { policy: 'incremental' };

test('DISTINCT uses SQL integer equality across numeric representations', async () => {
  const sql = 'SELECT COUNT(DISTINCT x), SUM(DISTINCT x), AVG(DISTINCT x) FROM orders';
  const values = [[1n], [1], [2n]];
  const source = memorySource([{ name: 'x', type: 'bigint' }], values);
  const { plan } = analyze(sql, new Map([['orders', source]]));
  const groups = new Groups(plan, 'summary', undefined, 0);
  const { rows } = await evaluate(plan, plan.projection, [values]);
  for (const row of rows) groups.add(row, 1);
  groups.finish();
  assert.deepEqual(groups.buckets.get('[]').rows, (await evaluate(plan, sql, [values])).rows);
  groups.add(rows[0], -1);
  groups.finish();
  assert.deepEqual(groups.buckets.get('[]').rows, [[2n, 3n, 1.5]]);
  groups.add(rows[1], -1);
  groups.finish();
  assert.deepEqual(groups.buckets.get('[]').rows, [[1n, 2n, 2]]);
});

test('a duplicate retraction persists across restarts even when the output stays the same', async (t) => {
  const { orders, start, compare } = await fixture(t);
  const query = `SELECT COUNT(DISTINCT customer) AS buyers, COUNT(DISTINCT paid) AS flags,
    SUM(DISTINCT cents) AS revenue, AVG(DISTINCT cents) AS mean,
    MIN(DISTINCT cents) AS lo, MAX(DISTINCT cents) AS hi FROM orders`;
  const first = await orders.append([
    order(1n, 'Alice', -3n),
    order(2n, 'Alice', -3n),
    order(3n, 'alice', 10n, false),
    order(4n, null, null, null),
  ]);
  const db = start();
  let cursor, second;
  try {
    const view = db.view('summary', query, strict);
    ({ cursor } = await view.poll());
    await compare(view, query);
    assert.deepEqual(await view.read(), [
      { buyers: 2n, flags: 2n, revenue: 7n, mean: 3.5, lo: -3n, hi: 10n },
    ]);
    second = await first.delete({ where: 'id = 1' });
    const report = await view.refresh();
    assert.equal(report.strategy, 'incremental');
    assert.equal(report.rowsRead, 1);
    assert.equal(report.rowsWritten, 0);
    assert.deepEqual((await view.poll(cursor)).updates, []);
  } finally {
    db.close();
  }
  const reopened = start();
  t.after(() => reopened.close());
  const view = reopened.view('summary', query, strict);
  const next = await second.delete({ where: 'id = 2' });
  assert.equal((await view.poll(cursor)).updates.length, 1);
  await compare(view, query);
  const last = await next.delete({ where: 'id = 3' });
  assert.equal((await view.refresh()).strategy, 'incremental');
  const empty = [{ buyers: 0n, flags: 0n, revenue: null, mean: null, lo: null, hi: null }];
  assert.deepEqual(await view.read(), empty);
  await last.overwrite([]);
  assert.equal((await view.refresh()).rowsWritten, 0);
  assert.deepEqual(await view.read(), empty);
});

test('distinct group changes account for duplicate joins, simultaneous input changes and disappearing keys', async (t) => {
  const { orders, stores, start, compare } = await fixture(t);
  const db = start();
  t.after(() => db.close());
  const query = `SELECT s.city, COUNT(DISTINCT o.id) AS orders, COUNT(DISTINCT o.customer) AS buyers,
    SUM(DISTINCT o.cents) AS amount, COUNT(*) AS matches
    FROM orders o JOIN stores s ON o.store = s.id GROUP BY s.city ORDER BY s.city`;
  const view = db.view('sales', query, strict);
  const oslo = { id: 1n, city: 'Oslo' },
    berlin = { id: 2n, city: 'Berlin' };
  const shops = await stores.append([oslo, oslo, berlin]);
  const a = order(9007199254740992n, 'Jo', 11n);
  const b = order(9007199254740993n, 'Jo', 11n);
  const c = order(3n, 'Lee', 15n, true, 2n);
  const first = await orders.append([a, b, c]);
  const feed = view.changes(['city']);
  const { cursor } = await feed.read();
  await compare(view, query);
  assert.deepEqual((await view.read())[1], {
    city: 'Oslo',
    orders: 2n,
    buyers: 1n,
    amount: 11n,
    matches: 4n,
  });
  await first.overwrite([b, { ...c, customer: 'Jo' }, order(4n, 'Dee', 23n)]);
  await shops.updateWhere(equal('id', 2n), { city: 'Oslo' });
  const report = await view.refresh();
  assert.equal(report.strategy, 'incremental');
  await compare(view, query);
  const changes = await feed.read(cursor);
  assert.deepEqual(changes.rows.map((r) => [r.city, r._change_type]).sort(), [
    ['Berlin', 'delete'],
    ['Oslo', 'update_postimage'],
  ]);
  assert.deepEqual(await view.read(), [{ city: 'Oslo', orders: 3n, buyers: 2n, amount: 49n, matches: 5n }]);
});

test('distinct sums keep exact wide integers and an overflowing refresh leaves the checkpoint intact', async (t) => {
  const { orders, start } = await fixture(t);
  const db = start();
  t.after(() => db.close());
  const max = (1n << 63n) - 1n;
  const first = await orders.append([order(1n, 'A', max), order(2n, 'B', max)]);
  const view = db.view('sum', 'SELECT sum(DISTINCT cents) AS total FROM orders', strict);
  await view.refresh();
  await first.append([order(3n, 'C', 1n)]);
  await assert.rejects(view.refresh(), /range|overflow/i);
  assert.deepEqual(await view.read(), [{ total: max }]);
});

test('multi-column counts retract the last complete tuple across checkpoint restarts', async (t) => {
  const { orders, start, compare } = await fixture(t);
  const sql = `SELECT store, COUNT(customer, cents) AS complete,
    COUNT(DISTINCT customer, cents) AS pairs,
    COUNT(DISTINCT customer, cents, paid) AS triples,
    COUNT(DISTINCT customer, cents) FILTER (WHERE paid) AS settled,
    COUNT(DISTINCT customer, paid) AS statuses, COUNT(*) AS orders
    FROM orders GROUP BY store ORDER BY store`;
  const amount = 9007199254740992n;
  const first = await orders.append([
    order(1n, 'A', amount),
    order(2n, 'A', amount),
    order(3n, 'A', amount + 1n),
    order(4n, 'A', amount + 1n, false),
    order(5n, 'B', null),
    order(6n, null, amount),
    order(7n, 'B', amount, null),
    order(8n, null, null, null, 2n),
  ]);
  const db = start();
  let next, cursor;
  try {
    const view = db.view('summary', sql, strict);
    assert.equal((await view.explain()).eligible, true);
    await view.refresh();
    await compare(view, sql);
    assert.deepEqual(await view.read(), [
      { store: 1n, complete: 5n, pairs: 3n, triples: 3n, settled: 2n, statuses: 3n, orders: 7n },
      { store: 2n, complete: 0n, pairs: 0n, triples: 0n, settled: 0n, statuses: 0n, orders: 1n },
    ]);
    next = await first.delete({ where: 'id = 1' });
    const report = await view.refresh();
    assert.equal(report.strategy, 'incremental');
    assert.equal(report.rowsRead, 1);
    await compare(view, sql);
    ({ cursor } = await view.changes(['store']).read());
  } finally {
    db.close();
  }
  const resumed = start();
  t.after(() => resumed.close());
  const view = resumed.view('summary', sql, strict);
  const last = await next.delete({ where: 'id = 2' });
  const { rows } = await view.changes(['store']).read(cursor);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].pairs, 2n);
  assert.equal(rows[0].settled, 1n);
  assert.equal(rows[0]._change_type, 'update_postimage');
  await compare(view, sql);
  await last.overwrite([]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  await compare(view, sql);
});

test('hidden tuple counts distinguish their operands across a ranked join', async (t) => {
  const { stores, orders, start, compare } = await fixture(t);
  await stores.append([
    { id: 1n, city: 'Oslo' },
    { id: 1n, city: 'Oslo' },
    { id: 2n, city: 'Berlin' },
  ]);
  const first = await orders.append([
    order(1n, 'A', 1n),
    order(2n, 'A', 2n),
    order(3n, 'A', 1n, true, 2n),
    order(4n, 'A', 2n, false, 2n),
    order(5n, 'A', 3n, true, 2n),
  ]);
  const sql = `SELECT s.city, COUNT(DISTINCT o.customer, o.cents) AS pairs
    FROM orders o JOIN stores s ON o.store = s.id GROUP BY s.city
    HAVING COUNT(DISTINCT o.customer, o.paid) >= 2
    ORDER BY pairs DESC, s.city LIMIT 1`;
  const db = start();
  t.after(() => db.close());
  const view = db.view('top', sql, strict);
  await view.refresh();
  await compare(view, sql);
  assert.deepEqual(await view.read(), [{ city: 'Berlin', pairs: 3n }]);
  const second = await first.append([order(6n, 'A', 1n, false)]);
  assert.equal((await view.refresh()).rowsWritten, 0);
  await second.delete({ where: 'id = 4' });
  assert.equal((await view.refresh()).strategy, 'incremental');
  assert.deepEqual(await view.read(), [{ city: 'Oslo', pairs: 2n }]);
  await compare(view, sql);
});

test('tuple keys preserve column boundaries and SQL integer equality', async () => {
  const sql = 'SELECT COUNT(DISTINCT a, b, c) AS n, COUNT(a, b, c) AS present FROM orders';
  const values = [
    ['a|b', 'c', 1n],
    ['a', 'b|c', 1],
    ['a', 'b|c', 1n],
    ['', '', null],
  ];
  const source = memorySource(
    [
      { name: 'a', type: 'string' },
      { name: 'b', type: 'string' },
      { name: 'c', type: 'bigint' },
    ],
    values,
  );
  const { plan } = analyze(sql, new Map([['orders', source]]));
  const groups = new Groups(plan, 'summary', undefined, 0);
  const { rows } = await evaluate(plan, plan.projection, [values]);
  for (const row of rows) groups.add(row, 1);
  await groups.finish();
  assert.deepEqual(groups.buckets.get('[]').rows, [[2n, 3n]]);
  assert.deepEqual(groups.buckets.get('[]').rows, (await evaluate(plan, sql, [values])).rows);
  for (const row of rows) groups.add(row, -1);
  await groups.finish();
  assert.deepEqual(groups.buckets.get('[]').rows, [[0n, 0n]]);
});

test('distinct expressions and floating-point tuple keys keep SQL batch semantics', async (t) => {
  const { orders, start, compare } = await fixture(t);
  const db = start();
  t.after(() => db.close());
  await orders.append([order(1n, 'A', 10n), order(2n, 'A', 10n), order(3n, 'B', 10n)]);
  const source = memorySource(
    [
      { name: 'customer', type: 'string' },
      { name: 'price', type: 'double' },
    ],
    [],
  );
  const sources = new Map([['orders', source]]);
  assert.equal(analyze('SELECT COUNT(DISTINCT customer, price) FROM orders', sources).plan, undefined);
  assert.ok(analyze('SELECT COUNT(customer, price) FROM orders', sources).plan);
  for (const expr of ['COUNT(DISTINCT customer, cents + 1)', 'SUM(DISTINCT cents + 1)']) {
    const sql = 'SELECT ' + expr + ' AS n FROM orders';
    const view = db.view(expr, sql);
    assert.equal((await view.explain()).eligible, false);
    assert.equal((await view.refresh()).strategy, 'full');
    await compare(view, sql);
  }
});
