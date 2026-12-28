import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { Enzyme } from 'enzyme-typescript';
import { memorySource, SqlSession } from 'iceberg-sql';
import { analyze } from '../dist/plan.js';

const strict = { policy: 'incremental' };
const max = (1n << 63n) - 1n;
const sale = (id, price, qty, shop = 1n, paid = true) => ({ id, price, qty, shop, paid });

test('SELECT and HAVING share the same state across spelling variations', () => {
  const source = memorySource(
    [
      { name: 'price', type: 'bigint' },
      { name: 'qty', type: 'integer' },
    ],
    [],
  );
  const sql = `SELECT SUM(O.PRICE) AS prices, AVG(o.qty * o.price) AS line
    FROM orders o HAVING SUM(o . price) > 0 AND AVG(O.QTY*O.PRICE) > 0`;
  const { plan } = analyze(sql, new Map([['orders', source]]));
  assert.equal(plan.fields.length, 2);
  assert.equal(plan.fields[0].ref, 'o.price');
});

async function fixture(t, rows) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-measures-'));
  const orders = join(root, 'orders');
  const rates = join(root, 'rates');
  const schema = s.struct({
    id: s.long(),
    shop: s.long().nullable(),
    price: s.long(),
    qty: s.integer().nullable(),
    paid: s.boolean().nullable(),
  });
  const table = await createTable(orders, schema, { rows, changeDataFeed: true });
  let engine;
  t.after(async () => {
    engine?.close();
    await rm(root, { recursive: true, force: true });
  });
  function start() {
    engine?.close();
    engine = new Enzyme({ checkpoint: join(root, 'state.sqlite') })
      .registerDelta('orders', orders)
      .registerDelta('rates', rates);
    return engine;
  }
  async function batch(sql) {
    const db = new SqlSession();
    db.register('orders', deltaSource(await openTable(orders)));
    if (sql.includes('JOIN rates')) db.register('rates', deltaSource(await openTable(rates)));
    const { columns, rows } = await db.query(sql);
    return rows.map((row) => Object.fromEntries(columns.map((c, n) => [c.name, row[n]])));
  }
  return { table, start, rates, batch };
}

test('integer measures retract refunds, restore hidden groups and rank only qualifying totals', async (t) => {
  let { table, start, batch } = await fixture(t, [
    sale(1n, 20n, 4),
    sale(2n, 13n, 2),
    sale(3n, 300n, null),
    sale(4n, 120n, 1, 2n, false),
    sale(5n, 99n, 1, 3n),
  ]);
  const sql = `SELECT shop, SUM((o.price - 1) * o.qty) FILTER (WHERE paid) AS revenue,
    AVG(-1 + o.price * o.qty) FILTER (WHERE paid) AS mean
    FROM orders o GROUP BY shop HAVING SUM(o.price * o.qty) >= 100
    ORDER BY revenue DESC, shop LIMIT 2`;
  let view = start().view('sales', sql, strict);
  async function check(strategy, count) {
    const report = await view.refresh();
    assert.equal(report.strategy, strategy);
    assert.equal(report.rowsRead, count);
    assert.deepEqual(await view.read(), await batch(sql));
    assert.equal((await view.refresh()).rowsRead, 0);
  }
  await check('full', 5);
  assert.deepEqual(await view.read(), [
    { shop: 1n, revenue: 100n, mean: 52 },
    { shop: 2n, revenue: null, mean: null },
  ]);
  const { cursor } = await view.changes(['shop']).read();
  table = await table.append([sale(6n, 10n, -1)]);
  await check('incremental', 1);
  assert.deepEqual(
    (await view.changes(['shop']).read(cursor)).rows.map((r) => r._change_type),
    ['delete'],
  );
  view = start().view('sales', sql, strict);
  table = await table.delete({ where: 'id = 6' });
  await check('incremental', 1);
  table = await table.append([sale(7n, 30n, 2, 3n)]);
  await check('incremental', 1);
  table = await table.overwrite([sale(7n, 60n, 2, 3n), sale(1n, 100n, null)]);
  await check('incremental', 8);
  await table.overwrite([]);
  await check('incremental', 2);
});

test('integer products preserve wide values and detect overflow only on contributing rows', async (t) => {
  const large = 9007199254740993n;
  let { table, start, batch } = await fixture(t, [sale(1n, large, 3), sale(2n, max, 2, 1n, false)]);
  const sql = 'SELECT SUM(price * qty) FILTER (WHERE paid) AS amount FROM orders';
  const view = start().view('sales', sql, strict);
  const initial = await view.poll();
  assert.deepEqual(await view.read(), [{ amount: large * 3n }]);
  assert.deepEqual(await view.read(), await batch(sql));
  table = await table.append([sale(3n, max, 2)]);
  await assert.rejects(view.refresh(), /range|overflow/i);
  await assert.rejects(batch(sql), /range|overflow/i);
  assert.deepEqual(await view.read(), [{ amount: large * 3n }]);
  table = await table.delete({ where: 'id = 3' });
  assert.deepEqual((await view.poll(initial.cursor)).updates, []);
  await table.append([sale(4n, max, 1)]);
  await assert.rejects(view.refresh(), /range|overflow/i);
  await assert.rejects(batch(sql), /range|overflow/i);
  assert.deepEqual(await view.read(), [{ amount: large * 3n }]);
});

test('32-bit multiplication uses the SQL input width before SUM widens the result', async (t) => {
  const { table, start, batch } = await fixture(t, [sale(1n, 1n, 46340)]);
  const sql = 'SELECT SUM(qty * qty) AS squares FROM orders';
  const view = start().view('counts', sql, strict);
  await view.refresh();
  assert.deepEqual(await view.read(), await batch(sql));
  await table.append([sale(2n, 1n, 46341)]);
  await assert.rejects(view.refresh(), /32-bit/);
  await assert.rejects(batch(sql), /32-bit/);
  assert.deepEqual(await view.read(), [{ squares: 2147395600n }]);
});

test('simultaneous join corrections evaluate products at committed versions', async (t) => {
  let { table, rates, start, batch } = await fixture(t, [sale(1n, 1n, 1), sale(2n, 10n, 1, null)]);
  let prices = await createTable(rates, s.struct({ shop: s.long(), multiplier: s.long() }), {
    rows: [{ shop: 1n, multiplier: 100n }],
    changeDataFeed: true,
  });
  const sql = `SELECT o.shop, SUM(o.price * r.multiplier) AS revenue, COUNT(*) AS n
    FROM orders o LEFT JOIN rates r ON o.shop = r.shop GROUP BY o.shop ORDER BY o.shop`;
  const view = start().view('scaled', sql, strict);
  await view.refresh();
  assert.deepEqual(await view.read(), await batch(sql));
  // max * 100 never exists in either version of the report.
  table = await table.overwrite([sale(1n, max, 1), sale(3n, 10n, 1, 3n)]);
  prices = await prices.overwrite([{ shop: 1n, multiplier: 1n }]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  assert.deepEqual(await view.read(), await batch(sql));
  const committed = await view.read();
  await table.append([sale(4n, 2n, 1, null)]);
  prices = await prices.overwrite([{ shop: 1n, multiplier: 2n }]);
  await assert.rejects(view.refresh(), /range|overflow/i);
  assert.deepEqual(await view.read(), committed);
  await prices.overwrite([{ shop: 1n, multiplier: 0n }]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  assert.deepEqual(await view.read(), await batch(sql));
});

test('decimal literals, functions and computed DISTINCT inputs retain batch SQL semantics', async (t) => {
  const { start, batch } = await fixture(t, [sale(1n, 2n, 1)]);
  const db = start();
  for (const expression of [
    'SUM(price * 0.5)',
    'SUM(qty * 9223372036854775808)',
    'AVG(ABS(price))',
    'SUM(DISTINCT price * qty)',
  ]) {
    const sql = 'SELECT ' + expression + ' AS amount FROM orders';
    const view = db.view(expression, sql);
    assert.equal((await view.explain()).eligible, false);
    assert.equal((await view.refresh()).strategy, 'full');
    assert.deepEqual(await view.read(), await batch(sql));
  }
});
