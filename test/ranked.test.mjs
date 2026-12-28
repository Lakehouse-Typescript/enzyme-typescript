import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { Enzyme } from 'enzyme-typescript';
import { SqlSession } from 'iceberg-sql';

const strict = { policy: 'incremental' };
const order = (id, shop, cents, paid = true) => ({ id: BigInt(id), shop, cents, paid });

async function fixture(t, rows) {
  const dir = await mkdtemp(join(tmpdir(), 'enzyme-ranked-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'orders');
  const table = await createTable(
    path,
    s.struct({
      id: s.long(),
      shop: s.string().nullable(),
      cents: s.long().nullable(),
      paid: s.boolean().nullable(),
    }),
    { rows, changeDataFeed: true },
  );
  let db;
  function open() {
    db?.close();
    db = new Enzyme({ checkpoint: join(dir, 'state.sqlite') }).registerDelta('orders', path);
    return db;
  }
  t.after(() => db?.close());
  async function batch(sql) {
    const session = new SqlSession();
    session.register('orders', deltaSource(await openTable(path)));
    const { rows, columns } = await session.query(sql);
    return rows.map((row) => Object.fromEntries(columns.map((col, n) => [col.name, row[n]])));
  }
  return { table, open, batch };
}

test('a ranked feed promotes saved runners-up after ties, refunds, deletions and restart', async (t) => {
  let { table, open, batch } = await fixture(t, [order(1, 'A', 66n), order(2, 'B', 77n), order(3, 'C', 49n)]);
  const sql =
    'SELECT shop, SUM(cents) AS revenue FROM orders GROUP BY shop HAVING revenue BETWEEN 50 AND 100 ORDER BY revenue DESC, shop LIMIT 1';
  let view = open().view('ranking', sql, strict);
  const initial = await view.refresh();
  assert.equal(initial.total, 1);
  assert.equal(initial.rowsWritten, 1);
  let { cursor, rows } = await view.changes(['shop']).read();
  assert.deepEqual(
    rows.map((r) => r.shop),
    ['B'],
  );
  const start = cursor;
  async function step(expected, events) {
    const report = await view.refresh();
    assert.equal(report.strategy, 'incremental');
    assert.equal(report.rowsRead, 1);
    assert.equal(report.rowsWritten, events.length);
    assert.equal(report.total, expected.length);
    assert.deepEqual(await view.read(), expected);
    assert.deepEqual(await view.read(), await batch(sql));
    const feed = view.changes(['shop']);
    const change = await feed.read(cursor);
    assert.deepEqual(change.rows.map((r) => [r._change_type, r.shop, r.revenue]).sort(), events.sort());
    assert.deepEqual(await feed.read(cursor), change);
    cursor = change.cursor;
    assert.equal((await view.refresh()).total, expected.length);
  }
  table = await table.append([order(4, 'A', 12n)]);
  await step(
    [{ shop: 'A', revenue: 78n }],
    [
      ['insert', 'A', 78n],
      ['delete', 'B', 77n],
    ],
  );
  table = await table.append([order(5, 'B', 1n)]);
  await step([{ shop: 'A', revenue: 78n }], []);
  table = await table.append([order(6, 'C', 10n)]);
  await step([{ shop: 'A', revenue: 78n }], []);
  view = open().view('ranking', sql, strict);
  table = await table.delete({ where: 'id = 4' });
  await step(
    [{ shop: 'B', revenue: 78n }],
    [
      ['delete', 'A', 78n],
      ['insert', 'B', 78n],
    ],
  );
  const combined = await view.changes(['shop']).read(start);
  assert.deepEqual(
    combined.rows.map((r) => [r._change_type, r.shop, r.revenue]),
    [['update_postimage', 'B', 78n]],
  );
  table = await table.append([order(7, 'B', -2n)]);
  await step([{ shop: 'B', revenue: 76n }], [['update_postimage', 'B', 76n]]);
  table = await table.delete({ where: 'id = 2' });
  await step(
    [{ shop: 'A', revenue: 66n }],
    [
      ['delete', 'B', 76n],
      ['insert', 'A', 66n],
    ],
  );
  const rebuilt = await view.refresh({ full: true });
  assert.equal(rebuilt.rowsWritten, 0);
  assert.equal(rebuilt.version, cursor.version);
  table = await table.delete({ where: 'id = 1' });
  await step(
    [{ shop: 'C', revenue: 59n }],
    [
      ['delete', 'A', 66n],
      ['insert', 'C', 59n],
    ],
  );
  await table.delete({ where: 'id = 6' });
  await step([], [['delete', 'C', 59n]]);
});

test('ranked pages match batch SQL for nulls, direction, text prefixes, signed values and 64-bit keys', async (t) => {
  const rows = [
    order(0, 'A', null, null),
    order(1, 'A\0', -1n),
    order(2, 'A\0B', -1n),
    order(3, 'A', -7n),
    order(4, 'B', 0n, false),
    order(5, null, 9007199254740992n),
    order(6, '東京', 9007199254740993n),
    order(7, '😀', null, false),
    order(8, '\ue000', 0n, false),
    order(9, '', -1n),
    order(10, 'AA', -1n),
    order(11, 'A\0', 0n),
  ];
  let { table, open, batch } = await fixture(t, rows);
  const queries = [
    'SELECT shop, SUM(cents) AS v FROM orders GROUP BY shop ORDER BY v DESC NULLS FIRST, shop LIMIT 5 OFFSET 1',
    'SELECT shop, AVG(cents) AS v FROM orders GROUP BY shop ORDER BY v, shop DESC NULLS FIRST LIMIT 7 OFFSET 2',
    'SELECT DISTINCT shop, paid FROM orders ORDER BY paid DESC, shop ASC NULLS LAST LIMIT 20',
    'SELECT DISTINCT shop FROM orders ORDER BY shop DESC NULLS LAST LIMIT 4 OFFSET 3',
    'SELECT DISTINCT cents FROM orders ORDER BY cents DESC LIMIT 2',
    'SELECT shop AS store, MAX(cents) AS amount FROM orders GROUP BY shop HAVING COUNT(*) > 1 ORDER BY amount, store LIMIT 0',
    'SELECT shop FROM orders GROUP BY shop ORDER BY shop ASC LIMIT 2 OFFSET 20',
    'SELECT shop, paid, COUNT(*) AS n FROM orders GROUP BY shop, paid ORDER BY n DESC, shop, paid LIMIT 5;',
  ];
  const db = open();
  const views = queries.map((sql, i) => db.view('page' + i, sql, strict));
  for (let pass = 0; pass < 3; pass++) {
    if (pass === 1)
      table = await table.append([order(12, 'A', 9n), order(13, '東京', -60n), order(14, 'Z', 7n)]);
    if (pass === 2) table = await table.delete({ where: 'id <= 7' });
    for (const [i, sql] of queries.entries()) {
      const view = views[i];
      const report = await view.refresh();
      const expected = await batch(sql);
      assert.equal(report.strategy, pass ? 'incremental' : 'full', sql);
      assert.equal(report.total, expected.length, sql);
      assert.deepEqual(await view.read(), expected, sql);
      assert.deepEqual(
        (await view.poll()).updates.flatMap((u) => u.rows),
        expected,
        sql,
      );
    }
  }
});

test('partial orders and computed row counts use batch SQL, and a replacement clears the old ranking', async (t) => {
  const { open, batch } = await fixture(t, [order(1, 'A', 3n), order(2, 'B', 3n)]);
  const db = open();
  const grouped = 'SELECT shop, paid, SUM(cents) AS amount FROM orders GROUP BY shop, paid';
  const ranked = db.view('v', grouped + ' ORDER BY amount DESC, shop, paid LIMIT 1', strict);
  const { cursor } = await ranked.poll();
  for (const tail of [' LIMIT 1', ' ORDER BY amount, shop LIMIT 1', ' ORDER BY shop, paid LIMIT 1 + 1']) {
    const sql = grouped + tail;
    const view = db.view('v', sql);
    assert.equal((await view.explain()).eligible, false);
    await view.refresh();
    assert.deepEqual(await view.read(), await batch(sql));
  }
  await assert.rejects(ranked.poll(cursor), /Checkpoint changed/);
  assert.equal((await ranked.refresh({ full: true })).total, 1);
  assert.deepEqual(
    (await ranked.read()).map((r) => r.shop),
    ['A'],
  );
});

test('a zero limit binds columns without evaluating an overflowing sum', async (t) => {
  const { table, open, batch } = await fixture(t, [order(1, 'A', 9223372036854775807n), order(2, 'A', 2n)]);
  const sql = 'SELECT shop, SUM(cents) AS total FROM orders GROUP BY shop ORDER BY total, shop LIMIT 0';
  const view = open().view('empty', sql, strict);
  for (const pass of ['full', 'incremental']) {
    if (pass === 'incremental') await table.append([order(3, 'B', 3n)]);
    const report = await view.refresh();
    assert.equal(report.strategy, pass);
    assert.equal(report.rowsRead, 0);
    assert.equal(report.total, 0);
    assert.deepEqual(await view.read(), await batch(sql));
    assert.deepEqual((await view.changes(['shop']).read()).rows, []);
  }
});

test('text ranking resolves UTF-8 ties before comparing the next column', async () => {
  const { rankKey } = await import('../dist/ranking.js');
  const rows = [
    ['\ufffd', 1n],
    ['\udfff', 2n],
    ['\ud800', 3n],
    ['\udfff', 0n],
  ];
  for (const descending of [false, true]) {
    const ranking = {
      terms: [
        { at: 0, descending },
        { at: 1, descending: false },
      ],
    };
    const actual = rows.toSorted((a, b) => Buffer.compare(rankKey(a, ranking), rankKey(b, ranking)));
    const expected = rows.toSorted(([a, n], [b, m]) =>
      a === b ? Number(n - m) : (a < b ? -1 : 1) * (descending ? -1 : 1),
    );
    assert.deepEqual(actual, expected);
  }
});
