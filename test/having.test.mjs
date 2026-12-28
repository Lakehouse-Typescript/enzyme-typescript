import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { Enzyme } from 'enzyme-typescript';
import { SqlSession } from 'iceberg-sql';

const sale = (id, cents, shop = 'A', paid = true) => ({ id, shop, cents, paid });
const strict = { policy: 'incremental' };

async function fixture(t, rows) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-having-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const input = join(root, 'orders');
  const schema = s.struct({
    id: s.long(),
    shop: s.string().nullable(),
    cents: s.long().nullable(),
    paid: s.boolean().nullable(),
  });
  const table = await createTable(input, schema, { rows, changeDataFeed: true });
  const start = () => new Enzyme({ checkpoint: join(root, 'sales.sqlite') }).registerDelta('orders', input);
  async function compare(view, sql) {
    const db = new SqlSession();
    db.register('orders', deltaSource(await openTable(input)));
    const { columns, rows } = await db.query(sql);
    const expected = rows.map((row) => Object.fromEntries(columns.map((c, i) => [c.name, row[i]])));
    assert.deepEqual(await view.read(), expected, sql);
  }
  return { table, start, compare };
}

test('hidden groups survive restarts and emit only real threshold crossings', async (t) => {
  const { table, start } = await fixture(t, [sale(1n, 30n), sale(2n, 11n, 'B')]);
  const sql =
    'SELECT shop, SUM(cents) AS total FROM orders GROUP BY shop HAVING SUM(cents) >= 50 ORDER BY shop';
  const first = start();
  let cursor;
  let current;
  try {
    const view = first.view('sales', sql, strict);
    assert.equal((await view.explain()).eligible, true);
    assert.equal((await view.refresh()).total, 0);
    const initial = await view.poll();
    assert.deepEqual(initial.updates, []);
    cursor = initial.cursor;
    current = await table.append([sale(3n, 9n)]);
    assert.equal((await view.refresh()).rowsWritten, 0);
    assert.deepEqual((await view.poll(cursor)).updates, []);
  } finally {
    first.close();
  }
  const db = start();
  t.after(() => db.close());
  const view = db.view('sales', sql, strict);
  const feed = view.changes(['shop']);
  async function check(change, total, visible) {
    const report = await view.refresh();
    assert.equal(report.strategy, 'incremental');
    assert.equal(report.rowsRead, 1);
    assert.equal(report.rowsWritten, 1);
    assert.equal(report.total, Number(visible));
    const next = await feed.read(cursor);
    assert.deepEqual(next.rows, [
      { shop: 'A', total, _change_type: change, _commit_version: BigInt(report.version) },
    ]);
    assert.deepEqual(await feed.read(cursor), next);
    cursor = next.cursor;
    assert.deepEqual(await view.read(), visible ? [{ shop: 'A', total }] : []);
  }
  current = await current.append([sale(4n, 11n)]);
  await check('insert', 50n, true);
  current = await current.append([sale(5n, 6n)]);
  await check('update_postimage', 56n, true);
  current = await current.delete({ where: 'id = 3' });
  await check('delete', 56n, false);
  assert.equal((await view.refresh({ full: true })).rowsWritten, 0);
  assert.deepEqual(await view.poll(cursor), { cursor, updates: [] });
  current = await current.append([sale(6n, 3n)]);
  await check('insert', 50n, true);
  await current.delete({ where: "shop = 'B'" });
  assert.equal((await view.refresh()).rowsWritten, 0);
  assert.deepEqual((await view.poll(cursor)).updates, []);
});

test('HAVING uses SQL nulls, aliases, group keys and unselected measures across inserts and deletes', async (t) => {
  const { table, start, compare } = await fixture(t, []);
  const db = start();
  t.after(() => db.close());
  const queries = [
    'SELECT shop FROM orders GROUP BY shop HAVING COUNT(*) > 1 ORDER BY shop',
    'SELECT shop, SUM(cents) AS total FROM orders GROUP BY shop HAVING total >= 10 AND COUNT(*) >= 2 ORDER BY shop',
    "SELECT shop AS store, COUNT(*) AS n FROM orders WHERE id > 0 GROUP BY shop HAVING (store IS NULL OR store <> 'A') AND n > 0 ORDER BY store",
    'SELECT o.shop AS store FROM orders o GROUP BY o.shop HAVING SUM(o.cents) IS NULL OR (MIN(o.cents) < 0 AND MAX(o.cents) >= 20) ORDER BY store',
    'SELECT shop FROM orders GROUP BY shop HAVING COUNT(DISTINCT cents) FILTER (WHERE paid) > 1 ORDER BY shop',
    'SELECT shop, SUM(cents) FILTER (WHERE paid) AS amount FROM orders GROUP BY shop HAVING amount > 0 OR AVG(cents) < 2.5 ORDER BY shop',
    'SELECT COUNT(*) AS n FROM orders HAVING COUNT(cents) = 0',
    'SELECT SUM(cents) AS total FROM orders HAVING SUM(cents) > 10',
    'SELECT shop, COUNT(*) AS cents FROM orders GROUP BY shop HAVING cents = 2 ORDER BY shop',
    'SELECT shop, COUNT(*) AS n FROM orders GROUP BY shop HAVING SUM(cents) >= 9007199254740993 ORDER BY shop;',
  ];
  const views = queries.map((sql, i) => db.view('v' + i, sql, strict));
  const a = sale(1n, 30n),
    b = sale(2n, -10n),
    c = sale(3n, null, null, null);
  const d = sale(4n, 1n, 'B', false),
    e = sale(5n, 1n, 'B'),
    f = sale(6n, 9007199254740992n, 'B');
  let current = table;
  for (const rows of [null, [a, b, c, d, e], [a, a, c, e], [f], [e, f], [], [b, d, c]]) {
    if (rows) current = await current.overwrite(rows);
    for (const [i, v] of views.entries()) {
      const result = await v.refresh();
      assert.equal(result.strategy, rows ? 'incremental' : 'full', queries[i]);
      await compare(v, queries[i]);
    }
  }
});

test('complex HAVING expressions use the full SQL path and keep their results', async (t) => {
  const { start, compare } = await fixture(t, [sale(1n, 30n)]);
  const db = start();
  t.after(() => db.close());
  const sql = 'SELECT shop FROM orders GROUP BY shop HAVING SUM(ABS(cents)) > 10';
  const view = db.view('complex', sql);
  assert.equal((await view.explain()).eligible, false);
  assert.equal((await view.refresh()).strategy, 'full');
  await compare(view, sql);
  await assert.rejects(db.view('strict', sql, strict).refresh(), /Incremental refresh unavailable/);
});

test('pattern matching uses original strings and SQL nulls in filters and threshold reports', async (t) => {
  const paris = sale(1n, 11n, 'Paris');
  const lyon = sale(2n, 42n, 'Lyon');
  const { table, start, compare } = await fixture(t, [
    paris,
    lyon,
    sale(3n, 99n, null),
    sale(4n, 10n, 'Park'),
    sale(5n, 55n, 'PARK'),
  ]);
  const db = start();
  t.after(() => db.close());
  const queries = [
    "SELECT shop, SUM(cents) AS total FROM orders GROUP BY shop HAVING shop ILIKE 'par%' AND total >= 11 ORDER BY shop",
    "SELECT shop AS city FROM orders GROUP BY shop HAVING city NOT LIKE 'Par_' AND COUNT(*) > 0 ORDER BY city",
    "SELECT COUNT(*) FILTER (WHERE shop NOT ILIKE 'P%') AS others FROM orders HAVING COUNT(*) FILTER (WHERE shop LIKE 'Pa%') > 0",
    "SELECT shop FROM orders WHERE shop LIKE 'P%' GROUP BY shop HAVING MIN(cents) > 0 ORDER BY shop",
  ];
  const views = queries.map((sql, i) => db.view('pattern' + i, sql, strict));
  let current = table;
  for (const rows of [null, [paris, lyon, sale(9n, -1n, 'Paris')], [lyon], []]) {
    if (rows) current = await current.overwrite(rows);
    for (const [i, view] of views.entries()) {
      const report = await view.refresh();
      assert.equal(report.strategy, rows ? 'incremental' : 'full');
      await compare(view, queries[i]);
    }
  }
});
