import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { SqlSession } from 'iceberg-sql';
import { Enzyme } from 'enzyme-typescript';

const sql = `SELECT shop, SUM(cents) FILTER (WHERE kind IN ('sale', 'return')) AS total
  FROM orders WHERE shop NOT IN ('test', 'closed') AND cents BETWEEN -100 AND 100
  GROUP BY shop HAVING total BETWEEN 50 AND 100 AND COUNT(*) IN (2, 3, 4)
  ORDER BY shop`;

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-bands-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders');
  const schema = s.struct({
    shop: s.string().nullable(),
    kind: s.string().nullable(),
    cents: s.long().nullable(),
  });
  const table = await createTable(path, schema, { changeDataFeed: true, rows: [] });
  const start = () => new Enzyme({ checkpoint: join(root, 'views.sqlite') }).registerDelta('orders', path);
  async function verify(view, query) {
    const db = new SqlSession();
    db.register('orders', deltaSource(await openTable(path)));
    const { columns, rows } = await db.query(query);
    assert.deepEqual(
      await view.read(),
      rows.map((row) => Object.fromEntries(columns.map((c, i) => [c.name, row[i]]))),
      query,
    );
  }
  return { table, start, verify };
}

const sale = (cents, shop = 'A', kind = 'sale') => ({ shop, kind, cents });

test('report enters and leaves an inclusive band through changes and a checkpoint restart', async (t) => {
  const { table, start, verify } = await fixture(t);
  const open = (engine) => engine.view('sales', sql, { policy: 'incremental' });
  const db = start();
  let current;
  let cursor;
  try {
    const view = open(db);
    const plan = await view.explain();
    assert.equal(plan.eligible, true, plan.rule);
    current = await table.append([
      sale(35n),
      sale(85n, 'test'),
      sale(15n, 'test'),
      sale(20n, null),
      sale(60n, null),
    ]);
    const initial = await view.changes(['shop']).read();
    assert.deepEqual(initial.rows, []);
    cursor = initial.cursor;
  } finally {
    db.close();
  }
  const resumed = start();
  t.after(() => resumed.close());
  const view = open(resumed);
  const feed = view.changes(['shop']);
  async function check(next, type, total) {
    current = await next;
    const report = await view.refresh();
    assert.equal(report.strategy, 'incremental', report.reason);
    assert.equal(report.rowsRead, 1);
    assert.equal(report.rowsWritten, type ? 1 : 0);
    const batch = await feed.read(cursor);
    assert.deepEqual(
      batch.rows,
      type ? [{ shop: 'A', total, _change_type: type, _commit_version: BigInt(report.version) }] : [],
    );
    assert.deepEqual(await feed.read(cursor), batch);
    cursor = batch.cursor;
    await verify(view, sql);
  }
  await check(current.append([sale(15n)]), 'insert', 50n);
  await check(current.append([sale(50n)]), 'update_postimage', 100n);
  await check(current.append([sale(1n)]), 'delete', 100n);
  await check(current.append([sale(500n)]));
  await check(current.delete({ where: 'cents = 1' }), 'insert', 100n);
  await check(current.append([sale(-60n, 'A', 'return')]), 'delete', 100n);
  await check(current.delete({ where: 'cents = -60' }), 'insert', 100n);
  assert.equal((await view.refresh({ full: true })).rowsWritten, 0);
  assert.deepEqual(await feed.read(cursor), { cursor, rows: [] });
});

test('membership and range tests retain SQL nulls, grouping keys, hidden measures and quoted literals', async (t) => {
  const { table, start, verify } = await fixture(t);
  const db = start();
  t.after(() => db.close());
  const reports = [
    "SELECT shop FROM orders GROUP BY shop HAVING shop IN ('A', 'O''Brien', NULL) ORDER BY shop",
    "SELECT shop FROM orders GROUP BY shop HAVING shop NOT IN ('B', NULL) ORDER BY shop",
    'SELECT shop FROM orders GROUP BY shop HAVING SUM(cents) NOT BETWEEN -10 AND 9 ORDER BY shop',
    'SELECT shop FROM orders GROUP BY shop HAVING SUM(cents) BETWEEN MIN(cents) + 1 AND MAX(cents) + 10 ORDER BY shop',
    'SELECT shop FROM orders GROUP BY shop HAVING SUM(cents) IN (MIN(cents), MAX(cents), 9007199254740993) ORDER BY shop',
    'SELECT COUNT(*) AS n FROM orders WHERE cents IN (-10, 9, 9007199254740993) HAVING n NOT BETWEEN 1 AND 2',
    "SELECT shop FROM orders GROUP BY shop HAVING COUNT(*) FILTER (WHERE kind NOT IN ('sale', 'return')) IN (1, 2) ORDER BY shop",
  ];
  const views = reports.map((query, i) => db.view('r' + i, query, { policy: 'incremental' }));
  const a = sale(-10n),
    b = sale(9n),
    c = sale(null, null, null),
    d = sale(9007199254740993n, "O'Brien", 'late');
  let current = table;
  for (const rows of [null, [a, b, c, d], [a, d, sale(1n, 'B')], [b, c], []]) {
    if (rows) current = await current.overwrite(rows);
    for (const [i, view] of views.entries()) {
      assert.equal((await view.refresh()).strategy, rows ? 'incremental' : 'full', reports[i]);
      await verify(view, reports[i]);
    }
  }
  const subquery = 'SELECT shop FROM orders WHERE cents IN (SELECT MAX(cents) FROM orders)';
  assert.equal((await db.view('batch', subquery).explain()).eligible, false);
});
