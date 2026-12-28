import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { SqlSession } from 'iceberg-sql';
import { Enzyme } from 'enzyme-typescript';

const order = (id, customer, cents, paid, store = 1n) => ({ id, store, customer, cents, paid });
const strict = { policy: 'incremental' };

async function fixture(t, rows, extra = {}) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-conditional-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders');
  const schema = s.struct({
    id: s.long(),
    store: s.long(),
    customer: s.string().nullable(),
    cents: s.long().nullable(),
    paid: s.boolean().nullable(),
    ...extra,
  });
  const table = await createTable(path, schema, { rows, changeDataFeed: true });
  function start() {
    return new Enzyme({ checkpoint: join(root, 'state.sqlite') }).registerDelta('orders', path);
  }
  async function compare(view, sql) {
    const db = new SqlSession();
    db.register('orders', deltaSource(await openTable(path)));
    const { rows, columns } = await db.query(sql);
    assert.deepEqual(
      await view.read(),
      rows.map((row) => Object.fromEntries(columns.map((col, i) => [col.name, row[i]]))),
      sql,
    );
  }
  return { table, start, compare };
}

test('each FILTER sees its own rows and keeps groups with zero matching orders', async (t) => {
  const a = order(1n, 'Jo', 10n, true);
  const b = order(2n, 'Lee', -4n, null);
  const c = order(3n, null, null, true);
  const d = order(4n, "O'Brien", 43n, false, 2n);
  const { table, start, compare } = await fixture(t, [a, b, c, d, order(0n, 'Skip', 100n, true)]);
  const db = start();
  t.after(() => db.close());
  const sql = `SELECT store, COUNT(*) AS orders, COUNT(*) FILTER (WHERE paid) AS paid_rows,
    COUNT(cents) FILTER (WHERE paid) AS prices, SUM(cents) FILTER (WHERE paid) AS revenue,
    AVG(cents) FILTER (WHERE paid AND cents IS NOT NULL) AS mean,
    MIN(cents) FILTER (WHERE paid) AS lo, MAX(cents) FILTER (WHERE paid) AS hi,
    COUNT(*) FILTER (WHERE paid IS NULL OR cents < 0) AS review,
    COUNT(*) FILTER (WHERE NOT paid AND (customer = 'O''Brien' OR customer IS NULL)) AS pending
    FROM orders WHERE id > 0 GROUP BY store ORDER BY store`;
  const view = db.view('sales', sql, strict);
  assert.equal((await view.explain()).eligible, true);
  await view.refresh();
  await compare(view, sql);
  assert.deepEqual((await view.read())[1], {
    store: 2n,
    orders: 1n,
    paid_rows: 0n,
    prices: 0n,
    revenue: null,
    mean: null,
    lo: null,
    hi: null,
    review: 0n,
    pending: 1n,
  });
  const next = await table.overwrite([{ ...a, paid: false }, { ...b, paid: true }, c, { ...d, paid: true }]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  await compare(view, sql);
  await next.overwrite([c]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  await compare(view, sql);
});

test('filtered distinct values survive duplicate deletes and checkpoint restarts', async (t) => {
  const { table, start, compare } = await fixture(t, [
    order(1n, 'Jo', 10n, true),
    order(2n, 'Jo', 10n, true),
    order(3n, 'Jo', 10n, false),
    order(4n, 'Lee', 20n, null),
    order(5n, null, null, true),
  ]);
  const sql = `SELECT COUNT(DISTINCT customer) FILTER (WHERE paid = true) AS buyers,
    SUM(DISTINCT cents) FILTER (WHERE paid) AS total,
    COUNT(DISTINCT customer) FILTER (WHERE NOT paid) AS unpaid FROM orders`;
  const db = start();
  let next;
  try {
    const view = db.view('buyers', sql, strict);
    await view.refresh();
    await compare(view, sql);
    next = await table.delete({ where: 'id = 1' });
    const report = await view.refresh();
    assert.equal(report.strategy, 'incremental');
    assert.equal(report.rowsWritten, 0);
    await compare(view, sql);
  } finally {
    db.close();
  }
  const resumed = start();
  t.after(() => resumed.close());
  const view = resumed.view('buyers', sql, strict);
  const last = await next.delete({ where: 'id = 2' });
  assert.equal((await view.refresh()).strategy, 'incremental');
  await compare(view, sql);
  assert.deepEqual(await view.read(), [{ buyers: 0n, total: null, unpaid: 1n }]);
  await last.overwrite([]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  await compare(view, sql);
});

test('columns named after SQL clauses keep pagination and HAVING on the final result', async (t) => {
  const row = (id) => ({ ...order(id, 'Jo', 10n, true), limit: 2n, offset: 1n, having: true });
  const { table, start, compare } = await fixture(t, [row(1n), row(2n), row(3n)], {
    limit: s.long(),
    offset: s.long(),
    having: s.boolean(),
  });
  const db = start();
  t.after(() => db.close());
  const queries = [
    'SELECT COUNT(*) AS n FROM orders WHERE id > 0 LIMIT 1',
    'SELECT COUNT(*) AS n FROM orders WHERE id > 0 OFFSET 1',
    'SELECT COUNT(*) AS n FROM orders WHERE id > 0 HAVING false',
    'SELECT id FROM orders WHERE id > 0 LIMIT 1',
  ];
  const views = queries.map((sql, i) => db.view('clause' + i, sql));
  for (const append of [false, true]) {
    if (append) await table.append([row(4n)]);
    for (const [i, view] of views.entries()) {
      await view.refresh();
      await compare(view, queries[i]);
    }
  }
});

test('column names matching numeric suffixes and raw string prefixes keep literal semantics', async (t) => {
  const row = (id) => ({ ...order(id, 'Jo', id, true), e2: 2n, l: 0n, r: 'other' });
  const { table, start, compare } = await fixture(t, [row(1n), row(100n)], {
    e2: s.long(),
    l: s.long(),
    r: s.string(),
  });
  const db = start();
  t.after(() => db.close());
  const queries = ['id < 1e2', 'cents < 101L', "customer = R'Jo'"].map(
    (predicate) => 'SELECT COUNT(*) AS n FROM orders WHERE ' + predicate,
  );
  const views = queries.map((sql, i) => db.view('literal' + i, sql));
  for (const append of [false, true]) {
    if (append) await table.append([row(2n)]);
    for (const [i, view] of views.entries()) {
      await view.refresh();
      await compare(view, queries[i]);
    }
  }
});
