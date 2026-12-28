import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { defineSchema, required, equal } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { SqlSession, icebergSource } from 'iceberg-sql';
import { Enzyme } from 'enzyme-typescript';

const order = (id, store, cents) => ({
  id: BigInt(id),
  store: BigInt(store),
  cents: cents === null ? null : BigInt(cents),
});
const schema = s.struct({ id: s.long(), store: s.long(), cents: s.long().nullable() });
const stores = defineSchema([required('id', 'long'), required('city', 'string')]);
const a = order(1, 1, 100),
  b = order(2, 2, 300),
  c = order(3, 2, null);
const sql =
  'SELECT s.city, SUM(o.cents) AS amount, COUNT(*) AS n, AVG(o.cents) AS mean, MIN(o.cents) AS lo, MAX(o.cents) AS hi, COUNT(o.cents) AS paid FROM orders o JOIN stores s ON o.store = s.id WHERE o.id > 0 GROUP BY s.city ORDER BY s.city';
async function fixture(t, cdf = true, version = 2) {
  const dir = await mkdtemp(join(tmpdir(), 'enzyme-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const orders = join(dir, 'orders'),
    shops = join(dir, 'stores'),
    checkpoint = join(dir, 'engine.sqlite');
  const delta = await createTable(orders, schema, { rows: [a, b, c], changeDataFeed: cdf });
  const ice = await (
    await LocalTable.create(shops, stores, { formatVersion: version })
  ).append([
    { id: 1n, city: 'Oslo' },
    { id: 2n, city: 'Berlin' },
  ]);
  const start = (opts = {}) => {
    const db = new Enzyme({ checkpoint, ...opts })
      .registerDelta('orders', orders)
      .registerIceberg('stores', shops);
    t.after(() => db.close());
    return db;
  };
  async function compare(view, query = sql) {
    const batch = new SqlSession();
    batch.register('orders', deltaSource(await openTable(orders)));
    batch.register('stores', icebergSource(await LocalTable.open(shops)));
    const result = await batch.query(query);
    assert.deepEqual(
      await view.read(),
      result.rows.map((row) => Object.fromEntries(result.columns.map((col, i) => [col.name, row[i]]))),
    );
  }
  return { start, compare, ice, delta, orders, shops, checkpoint, dir };
}
for (const format of [2, 3])
  test('Delta + Iceberg v' + format + ' joins apply both sides, retract deletes and resume', async (t) => {
    const f = await fixture(t, true, format);
    const view = f.start().view('sales', sql);
    const explanation = await view.explain();
    assert.equal(explanation.eligible, true, explanation.rule);
    assert.equal((await view.refresh()).strategy, 'full');
    await f.compare(view);
    const { cursor } = await view.poll();
    assert.equal((await view.refresh()).strategy, 'noop');
    let ice = await f.ice.updateWhere(equal('id', 2n), { city: 'Oslo' });
    let delta = await f.delta.overwrite([a, order(2, 1, 400), c, order(4, 3, 250)]);
    ice = await ice.append([{ id: 3n, city: 'Dublin' }]);
    const next = f.start().view('sales', sql);
    const report = await next.refresh();
    assert.equal(report.strategy, 'incremental', report.reason);
    await f.compare(next);
    const incremental = await next.poll(cursor);
    assert.equal(incremental.updates.filter((c) => !c.rows.length).length, 1);
    assert.deepEqual(await next.poll(cursor), incremental);
    delta = await delta.delete({ where: 'id = 2' });
    await ice.deleteWhere(equal('id', 3n));
    assert.equal((await next.refresh()).strategy, 'incremental');
    await f.compare(next);
    await delta.overwrite([]);
    await next.refresh();
    await f.compare(next);
    assert.deepEqual(await next.read(), []);
  });
test('scalar empty result, nulls, signed values and duplicate projections', async (t) => {
  const f = await fixture(t);
  const db = f.start();
  const all = [
    'SELECT SUM(cents) AS total, COUNT(cents) AS n, AVG(cents) AS mean FROM orders',
    'SELECT store FROM orders ORDER BY store',
    'SELECT store, count(*) as n FROM orders GROUP BY store ORDER BY n DESC, store',
  ];
  const views = all.map((query, i) => db.view('q' + i, query));
  let table = f.delta;
  for (const batch of [undefined, [a, a, order(4, 1, -5), c], [c], []]) {
    if (batch) table = await table.overwrite(batch);
    for (const [i, v] of views.entries()) {
      const report = await v.refresh();
      assert.equal(report.strategy, batch ? 'incremental' : 'full', report.reason);
      await f.compare(v, all[i]);
    }
  }
});
test('append-only Delta, cost decision, rewrite and SQL fallback are explicit', async (t) => {
  const f = await fixture(t, false);
  const db = f.start();
  const query = 'SELECT COUNT(*) AS n FROM orders';
  const view = db.view('n', query),
    strict = db.view('strict', query, { policy: 'incremental' }),
    cost = db.view('cost', query, { maxChangeRatio: 0.1 });
  for (const v of [view, strict, cost]) await v.refresh();
  const table = await f.delta.append([a]);
  const report = await view.refresh();
  assert.equal(report.strategy, 'incremental', report.reason);
  assert.equal(report.rowsRead, 1);
  assert.match((await cost.refresh()).reason, /Cost/);
  await table.overwrite([b]);
  assert.equal((await view.refresh()).strategy, 'full');
  await f.compare(view, query);
  await assert.rejects(strict.refresh(), /change feed/);
  assert.deepEqual(await strict.read(), [{ n: 3n }]);
  const q = 'SELECT DISTINCT store FROM orders ORDER BY store';
  const slow = db.view('fallback', q);
  assert.equal((await slow.explain()).eligible, false);
  assert.equal((await slow.refresh()).strategy, 'full');
  await f.compare(slow, q);
  await assert.rejects(db.view('refused', q, { policy: 'incremental' }).refresh(), /unavailable/);
});
test('a failed query and cancellation leave committed output intact', async (t) => {
  const f = await fixture(t);
  const db = f.start();
  const view = db.view('sales', sql);
  await view.refresh();
  const before = await view.read();
  await assert.rejects(db.view('sales', 'SELECT bad FROM orders').refresh());
  await assert.rejects(view.refresh({ signal: AbortSignal.abort() }), { name: 'AbortError' });
  assert.deepEqual(await view.read(), before);
  assert.equal((await view.refresh()).strategy, 'noop');
});
test('expired cursors require replay and changed SQL invalidates prior reader', async (t) => {
  const f = await fixture(t);
  const db = f.start({ history: 1 });
  const view = db.view('x', sql);
  const { cursor } = await view.poll();
  let table = await f.delta.append([a]);
  await view.refresh();
  await table.append([a]);
  await view.refresh();
  await assert.rejects(view.poll(cursor), /expired/);
  await db.view('x', 'SELECT id FROM orders').refresh();
  await assert.rejects(view.read(), /Refresh/);
});

test('outer joins and volatile statements run through the batch engine', async (t) => {
  const f = await fixture(t);
  const engine = f.start();
  const query =
    'SELECT store, COUNT(*) AS n FROM orders LEFT JOIN stores ON store=stores.id GROUP BY store ORDER BY store';
  const view = engine.view('outer', query);
  assert.equal((await view.explain()).eligible, false);
  await view.refresh();
  await f.delta.append([order(5, 9, 42)]);
  assert.equal((await view.refresh()).strategy, 'full');
  await f.compare(view, query);
  const now = engine.view('now', 'SELECT CURRENT_TIMESTAMP AS ts');
  await now.refresh();
  assert.equal((await now.refresh()).strategy, 'full');
});

test('signed overflow cancels publication even if a later row would cancel it', async (t) => {
  const f = await fixture(t);
  const engine = f.start();
  const max = (1n << 63n) - 1n;
  const table = await f.delta.overwrite([order(1, 1, max)]);
  const view = engine.view('exact', 'SELECT SUM(cents) AS total FROM orders');
  await view.refresh();
  await table.append([order(2, 1, 1), order(3, 1, -1)]);
  await assert.rejects(view.refresh(), /overflow|range|signed|bigint/i);
  assert.deepEqual(await view.read(), [{ total: max }]);
});

test('grouped feed collapses changes across skipped versions and includes delete images', async (t) => {
  const f = await fixture(t);
  const view = f.start().view('orders', 'SELECT store, SUM(cents) AS total FROM orders GROUP BY store');
  const feed = view.changes(['store']);
  const first = await feed.read();
  assert.equal(first.rows.length, 2);
  assert.ok(first.rows.every((r) => r._change_type === 'insert'));
  const next = await f.delta.overwrite([order(7, 1, 500), order(8, 3, 80)]);
  await view.refresh();
  await next.overwrite([order(7, 1, 400)]);
  const latest = await feed.read(first.cursor);
  assert.deepEqual(
    latest.rows.sort((x, y) => Number(x.store - y.store)),
    [
      { store: 1n, total: 400n, _change_type: 'update_postimage', _commit_version: 3n },
      { store: 2n, total: 300n, _change_type: 'delete', _commit_version: 3n },
    ],
  );
  assert.deepEqual((await feed.read(latest.cursor)).rows, []);
  await assert.rejects(view.changes(['total']).read(), /grouping/);
});

test('two writers cannot commit state based on the same old inputs', async (t) => {
  const f = await fixture(t);
  const slow = new Enzyme({ checkpoint: f.checkpoint });
  t.after(() => slow.close());
  const started = Promise.withResolvers(),
    ready = Promise.withResolvers();
  slow.registerDelta('orders', async () => {
    started.resolve();
    await ready.promise;
    return f.delta;
  });
  const query = 'SELECT COUNT(*) AS n FROM orders';
  const pending = slow.view('race', query).refresh();
  await started.promise;
  await f.delta.append([a]);
  const winner = f.start().view('race', query);
  await winner.refresh();
  ready.resolve();
  await assert.rejects(pending, /Concurrent/);
  assert.deepEqual(await winner.read(), [{ n: 4n }]);
});
