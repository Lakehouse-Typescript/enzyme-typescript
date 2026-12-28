import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { defineSchema, required, equal } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { icebergSource, SqlSession } from 'iceberg-sql';
import { Enzyme } from 'enzyme-typescript';

test('a late shop and a refund change eligibility across two tables and a restart', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'threshold-join-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const orders = join(root, 'orders');
  const stores = join(root, 'stores');
  const order = (id, cents) => ({ id, shop: 7n, cents });
  let sales = await createTable(orders, s.struct({ id: s.long(), shop: s.long(), cents: s.long() }), {
    rows: [order(1n, 450n), order(2n, 300n)],
    changeDataFeed: true,
  });
  let shops = await LocalTable.create(stores, defineSchema([required('code', 'long')]));
  const sql = `SELECT o.shop, SUM(o.cents) AS revenue FROM orders o
    LEFT JOIN stores s ON o.shop = s.code GROUP BY o.shop
    HAVING COUNT(s.code) > 0 AND COUNT(DISTINCT o.id) >= 2 AND revenue >= 700 ORDER BY o.shop`;
  const start = () =>
    new Enzyme({ checkpoint: join(root, 'state.sqlite') })
      .registerDelta('orders', orders)
      .registerIceberg('stores', stores);
  let engine = start();
  t.after(() => engine.close());
  const view = () => engine.view('eligible', sql, { policy: 'incremental' });
  let current = view();
  const initial = await current.poll();
  assert.deepEqual(initial.updates, []);
  let cursor = initial.cursor;
  async function check(type, revenue) {
    const report = await current.refresh();
    assert.equal(report.strategy, 'incremental');
    assert.equal(report.rowsWritten, 1);
    const feed = current.changes(['shop']);
    const result = await feed.read(cursor);
    assert.deepEqual(result.rows, [
      { shop: 7n, revenue, _change_type: type, _commit_version: BigInt(report.version) },
    ]);
    assert.deepEqual(await feed.read(cursor), result);
    cursor = result.cursor;
    const batch = new SqlSession();
    batch.register('orders', deltaSource(await openTable(orders)));
    batch.register('stores', icebergSource(await LocalTable.open(stores)));
    const { rows } = await batch.query(sql);
    assert.deepEqual(
      await current.read(),
      rows.map(([shop, revenue]) => ({ shop, revenue })),
    );
  }
  shops = await shops.append([{ code: 7n }]);
  await check('insert', 750n);
  sales = await sales.append([order(3n, -80n)]);
  await check('delete', 750n);
  engine.close();
  engine = start();
  current = view();
  assert.deepEqual(await current.read(), []);
  await sales.append([order(4n, 30n)]);
  await check('insert', 700n);
  await shops.deleteWhere(equal('code', 7n));
  await check('delete', 700n);
  assert.equal((await current.refresh({ full: true })).rowsWritten, 0);
  assert.deepEqual((await current.poll(cursor)).updates, []);
});

test('one append changes one of 1,024 groups and a full rebuild clears old hidden totals', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'threshold-scale-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  let sales = await createTable(root, s.struct({ shop: s.long(), cents: s.long() }), {
    changeDataFeed: true,
    rows: Array.from({ length: 1024 }, (_, i) => ({ shop: BigInt(i), cents: 400n })),
  });
  const db = new Enzyme().registerDelta('orders', root);
  t.after(() => db.close());
  const sql = 'SELECT shop FROM orders GROUP BY shop HAVING SUM(cents) >= 500';
  const view = db.view('alerts', sql, { policy: 'incremental' });
  const initial = await view.refresh();
  assert.equal(initial.rowsRead, 1024);
  assert.equal(initial.total, 0);
  assert.deepEqual((await view.poll()).updates, []);
  sales = await sales.append([{ shop: 17n, cents: 100n }]);
  const next = await view.refresh();
  assert.equal(next.strategy, 'incremental');
  assert.equal(next.rowsRead, 1);
  assert.equal(next.rowsWritten, 1);
  assert.deepEqual(await view.read(), [{ shop: 17n }]);
  sales = await sales.overwrite([]);
  assert.equal((await view.refresh({ full: true })).rowsWritten, 1);
  await sales.append([{ shop: 42n, cents: 100n }]);
  assert.equal((await view.refresh()).total, 0);
  assert.deepEqual(await view.read(), []);
});
