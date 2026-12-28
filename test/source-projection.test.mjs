import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required, equal } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Enzyme } from 'enzyme-typescript';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-metadata-'));
  let db;
  t.after(async () => {
    db?.close();
    await rm(root, { recursive: true, force: true });
  });
  const orders = join(root, 'orders');
  const shops = join(root, 'shops');
  const start = () => {
    db?.close();
    db = new Enzyme({ checkpoint: join(root, 'views.sqlite') })
      .registerDelta('orders', orders)
      .registerIceberg('shops', shops);
    return db;
  };
  return { orders, shops, start };
}
const sale = (shop, cents, ts) => ({ ts, shop, tags: ['event'], cents });
const schema = s.struct({ ts: s.timestamp(), shop: s.long(), tags: s.array(s.string()), cents: s.long() });
const strict = { policy: 'incremental' };

test('timestamps and nested values outside the report stay out of the join index', async (t) => {
  const { orders, shops, start } = await fixture(t);
  const delta = await createTable(orders, schema, {
    changeDataFeed: true,
    rows: [sale(1n, 60n, 1n), sale(1n, 60n, 2n), sale(2n, 90n, 3n)],
  });
  const stores = defineSchema([
    required('data', 'binary'),
    required('id', 'long'),
    required('city', 'string'),
  ]);
  const ice = await (
    await LocalTable.create(shops, stores, { formatVersion: 2 })
  ).append([
    { data: Uint8Array.of(1), id: 1n, city: 'North' },
    { data: Uint8Array.of(2), id: 2n, city: 'West' },
  ]);
  const sql =
    'SELECT s.city, SUM(o.cents) AS total FROM orders o JOIN shops s ON o.shop = s.id GROUP BY s.city HAVING SUM(o.cents) >= 100';
  const db = start();
  const initial = db.view('sales', sql, strict);
  assert.equal((await initial.refresh()).strategy, 'full');
  assert.deepEqual(await initial.read(), [{ city: 'North', total: 120n }]);
  const view = start().view('sales', sql, strict);
  const updated = await delta.overwrite([sale(1n, 60n, 4n), sale(2n, 90n, 5n), sale(2n, 10n, 6n)]);
  await ice.updateWhere(equal('id', 2n), { city: 'South' });
  assert.equal((await view.refresh()).strategy, 'incremental');
  assert.deepEqual(await view.read(), [{ city: 'South', total: 100n }]);
  await updated.append([sale(2n, 5n, 7n)]);
  assert.equal((await view.refresh()).rowsRead, 1);
  assert.deepEqual(await view.read(), [{ city: 'South', total: 105n }]);
});

test('a count preserves multiplicity when every source column needs SQL conversion', async (t) => {
  const { orders, start } = await fixture(t);
  const delta = await createTable(orders, s.struct({ ts: s.timestamp() }), {
    changeDataFeed: true,
    rows: [{ ts: 1n }, { ts: 2n }],
  });
  const view = start().view('counts', 'SELECT COUNT(*) AS n FROM orders', strict);
  await view.refresh();
  assert.deepEqual(await view.read(), [{ n: 2n }]);
  await delta.overwrite([{ ts: 3n }]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  assert.deepEqual(await view.read(), [{ n: 1n }]);
});

test('direct references to timestamps retain SQL conversion in every clause', async (t) => {
  const { orders, start } = await fixture(t);
  await createTable(orders, schema, { rows: [sale(1n, 60n, 123n)] });
  const db = start();
  for (const [index, sql] of [
    'SELECT ts FROM orders',
    'SELECT shop FROM orders WHERE ts IS NOT NULL',
    'SELECT COUNT(*) FILTER (WHERE ts IS NOT NULL) AS n FROM orders',
    'SELECT shop FROM orders GROUP BY shop HAVING COUNT(ts) > 0',
    'SELECT COUNT(*) AS n FROM orders GROUP BY ts',
  ].entries()) {
    const view = db.view('batch' + index, sql);
    assert.equal((await view.explain()).eligible, false, sql);
    assert.equal((await view.refresh()).strategy, 'full');
    assert.equal((await view.read()).length, 1);
  }
  await assert.rejects(db.view('strict', 'SELECT ts FROM orders', strict).refresh(), /batch conversion/);
});
