// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Enzyme } from 'enzyme-typescript';

const root = await mkdtemp(join(tmpdir(), 'enzyme-orders-'));
const shops = join(root, 'shops'),
  orders = join(root, 'orders');
const engine = new Enzyme({ checkpoint: join(root, 'views.sqlite') });
try {
  const table = await LocalTable.create(
    shops,
    defineSchema([required('id', 'long'), required('city', 'string')]),
  );
  const catalog = await table.append([
    { id: 1n, city: 'Berlin' },
    { id: 2n, city: 'Oslo' },
  ]);
  const delta = await createTable(orders, s.struct({ shop: s.long(), cents: s.long() }), {
    rows: [
      { shop: 1n, cents: 2500n },
      { shop: 2n, cents: 1800n },
    ],
    changeDataFeed: true,
  });
  const sales = engine
    .registerIceberg('shops', shops)
    .registerDelta('orders', orders)
    .view(
      'sales',
      'SELECT s.city, SUM(o.cents) AS revenue FROM orders o JOIN shops s ON o.shop = s.id GROUP BY s.city ORDER BY revenue DESC',
    );
  console.log(await sales.refresh(), await sales.read());
  const next = await delta.append([{ shop: 2n, cents: 1500n }]);
  const update = await sales.refresh();
  assert.equal(update.strategy, 'incremental');
  assert.equal(update.rowsRead, 1);
  assert.deepEqual(await sales.read(), [
    { city: 'Oslo', revenue: 3300n },
    { city: 'Berlin', revenue: 2500n },
  ]);
  console.log(update, await sales.read());

  // A late shop registration resolves both orders in one update.
  const missing = engine.view(
    'missing',
    `SELECT DISTINCT o.shop AS shop
     FROM orders o LEFT JOIN shops s ON o.shop = s.id
     WHERE s.id IS NULL ORDER BY shop`,
    { policy: 'incremental' },
  );
  await missing.refresh();
  await next.append([
    { shop: 3n, cents: 500n },
    { shop: 3n, cents: 750n },
  ]);
  const unresolved = await missing.refresh();
  assert.equal(unresolved.rowsWritten, 1);
  assert.deepEqual(await missing.read(), [{ shop: 3n }]);
  console.log('Awaiting registration', await missing.read());
  await catalog.append([{ id: 3n, city: 'Lyon' }]);
  const resolved = await missing.refresh();
  assert.equal(resolved.strategy, 'incremental');
  assert.equal(resolved.rowsRead, 1);
  assert.deepEqual(await missing.read(), []);
  console.log('After registration', await missing.read());
} finally {
  engine.close();
  await rm(root, { recursive: true, force: true });
}
