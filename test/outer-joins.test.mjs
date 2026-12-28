import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { defineSchema, optional, required, equal } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { SqlSession, icebergSource } from 'iceberg-sql';
import { Enzyme } from 'enzyme-typescript';

const strict = { policy: 'incremental' };
const order = (id, shop, price = 0) => ({ id, shop, price, region: 'EU' });
const store = (shop, city, region = 'EU') => ({ shop, city, region });

async function fixture(t, rows) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-outer-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const orders = join(root, 'orders');
  const stores = join(root, 'stores');
  const delta = await createTable(
    orders,
    s.struct({ id: s.long(), shop: s.long().nullable(), price: s.double(), region: s.string() }),
    { rows, changeDataFeed: true },
  );
  const ice = await LocalTable.create(
    stores,
    defineSchema([optional('shop', 'long'), required('city', 'string'), required('region', 'string')]),
  );
  function open() {
    return new Enzyme({ checkpoint: join(root, 'views.sqlite') })
      .registerDelta('orders', orders)
      .registerIceberg('stores', stores);
  }
  async function compare(views, strategy) {
    const db = new SqlSession();
    db.register('orders', deltaSource(await openTable(orders)));
    db.register('stores', icebergSource(await LocalTable.open(stores)));
    for (const [sql, view] of views) {
      const report = await view.refresh();
      assert.equal(report.strategy, strategy, sql + ' ' + report.reason);
      const { columns, rows } = await db.query(sql);
      assert.deepEqual(
        await view.read(),
        rows.map((row) => Object.fromEntries(columns.map((c, i) => [c.name, row[i]]))),
        sql,
      );
    }
  }
  return { delta, ice, open, compare };
}

test('outer joins update the first and last match, including duplicate and null keys on either side', async (t) => {
  const a = order(9007199254740992n, 1n);
  const b = order(9007199254740993n, null);
  const c = order(3n, 3n);
  const f = await fixture(t, [a, a, b, c]);
  const oslo = store(1n, 'Oslo');
  let shops = await f.ice.append([store(null, 'HQ'), store(2n, 'Paris'), store(1n, 'Boston', 'US')]);
  const sql = [];
  for (const kind of ['LEFT', 'RIGHT OUTER', 'FULL']) {
    const from = ' FROM orders o ' + kind + ' JOIN stores s ON o.region = s.region AND o.shop ';
    for (const equality of ['=', 'IS NOT DISTINCT FROM']) {
      sql.push('SELECT o.id AS id, s.city AS city' + from + equality + ' s.shop ORDER BY id, city');
    }
    sql.push(
      'SELECT s.city AS city, COUNT(*) AS n, COUNT(DISTINCT o.id) AS buyers, COUNT(*) FILTER (WHERE o.id IS NULL) AS missing' +
        from +
        '<=> s.shop GROUP BY s.city ORDER BY city',
    );
  }
  sql.push(
    'SELECT DISTINCT o.id AS id FROM orders o LEFT OUTER JOIN stores s ON o.shop = s.shop AND o.region = s.region WHERE s.city IS NULL ORDER BY id',
  );
  let db = f.open();
  t.after(() => db.close());
  const views = () => sql.map((q, i) => [q, db.view('v' + i, q, strict)]);
  let current = views();
  await f.compare(current, 'full');
  shops = await shops.append([oslo, oslo]);
  await f.compare(current, 'incremental');
  const added = order(4n, 2n);
  let orders = await f.delta.overwrite([a, added, b, b]);
  shops = await shops.append([store(3n, 'Rome')]);
  await f.compare(current, 'incremental');
  db.close();
  db = f.open();
  current = views();
  shops = await shops.deleteWhere(equal('city', 'Oslo'));
  await f.compare(current, 'incremental');
  shops = await shops.append([store(1n, 'Bergen')]);
  orders = await orders.overwrite([c, order(5n, 1n), c]);
  await f.compare(current, 'incremental');
  await orders.overwrite([]);
  await f.compare(current, 'incremental');
  await shops.deleteWhere(equal('region', 'EU'));
  await f.compare(current, 'incremental');
});

test('SELECT DISTINCT tracks duplicates, nulls and deletion images across a restart', async (t) => {
  const a = order(1n, 1n);
  const b = order(2n, 1n);
  const f = await fixture(t, [a, b, order(3n, null)]);
  const sql = 'SELECT DISTINCT region, shop FROM orders WHERE shop IS NOT NULL ORDER BY region, shop';
  const all = 'SELECT DISTINCT shop FROM orders ORDER BY shop NULLS LAST';
  let db = f.open();
  t.after(() => db.close());
  const view = () => db.view('shops', sql, strict);
  const feed = () => view().changes(['region', 'shop']);
  const first = await feed().read();
  assert.equal(first.rows.length, 1);
  await f.compare([[all, db.view('all', all, strict)]], 'full');
  const next = await f.delta.delete({ where: 'id = 1' });
  const report = await view().refresh();
  assert.deepEqual([report.strategy, report.rowsRead, report.rowsWritten], ['incremental', 1, 0]);
  db.close();
  db = f.open();
  await next.delete({ where: 'id = 2' });
  const changed = await feed().read(first.cursor);
  assert.deepEqual(changed.rows, [{ shop: 1n, region: 'EU', _change_type: 'delete', _commit_version: 3n }]);
  await f.compare([[all, db.view('all', all, strict)]], 'incremental');
  assert.deepEqual(await view().read(), []);
});

test('a signed-zero update keeps the join index consistent for the next deletion', async (t) => {
  const f = await fixture(t, [order(1n, 1n, 0)]);
  await f.ice.append([store(1n, 'Oslo')]);
  const db = f.open();
  t.after(() => db.close());
  const sql = 'SELECT o.id FROM orders o JOIN stores s ON o.shop = s.shop';
  const view = db.view('zeros', sql, strict);
  await view.refresh();
  const next = await f.delta.overwrite([order(1n, 1n, -0)]);
  assert.equal((await view.refresh()).rowsWritten, 0);
  await next.overwrite([]);
  await f.compare([[sql, view]], 'incremental');
});
