import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { Enzyme } from 'enzyme-typescript';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'enzyme-inputs-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'orders');
  const table = await createTable(path, s.struct({ id: s.long() }), {
    rows: [{ id: 1n }, { id: 2n }],
    changeDataFeed: true,
  });
  const calls = [];
  let online = true;
  function open() {
    const engine = new Enzyme({ checkpoint: join(dir, 'views.sqlite') });
    t.after(() => engine.close());
    return engine
      .registerIceberg('archive', async () => {
        calls.push('archive');
        throw new Error('Archive offline');
      })
      .registerDelta('orders', async (signal) => {
        calls.push('orders');
        signal.throwIfAborted();
        if (!online) throw new Error('Orders offline');
        return openTable(path);
      });
  }
  return { open, table, calls, offline: () => (online = false) };
}

test('a view checks only its own inputs through bootstrap, restart and outage', async (t) => {
  const { open, table, calls, offline } = await fixture(t);
  const query = 'SELECT SUM(id) AS total FROM orders';
  const view = open().view('total', query);
  assert.deepEqual((await view.explain()).sources, { orders: table.version });
  assert.equal((await view.refresh()).strategy, 'full');
  assert.equal((await view.refresh()).strategy, 'noop');
  assert.deepEqual(await view.read(), [{ total: 3n }]);
  const latest = await table.append([{ id: 4n }]);
  const resumed = open().view('total', query);
  const report = await resumed.refresh();
  assert.equal(report.strategy, 'incremental');
  assert.deepEqual(report.sources, { orders: latest.version });
  assert.deepEqual(await resumed.read(), [{ total: 7n }]);
  offline();
  await assert.rejects(resumed.refresh(), /Orders offline/);
  assert.deepEqual(await resumed.read(), [{ total: 7n }]);
  assert.deepEqual(calls, Array(5).fill('orders'));
});

test('batch queries resolve CTEs, repeated references, comments and literals with the SQL planner', async (t) => {
  const { open, table, calls } = await fixture(t);
  const db = open();
  const view = db.view(
    'ids',
    `WITH archive AS (SELECT id FROM orders)
     SELECT a.id, 'FROM archive' AS note FROM archive a
     JOIN orders b ON a.id = b.id /* JOIN archive */ ORDER BY a.id`,
  );
  assert.deepEqual((await view.refresh()).sources, { orders: table.version });
  assert.deepEqual(await view.read(), [
    { id: 1n, note: 'FROM archive' },
    { id: 2n, note: 'FROM archive' },
  ]);
  const constant = db.view('literal', "SELECT 'orders' AS label");
  assert.deepEqual((await constant.refresh()).sources, {});
  assert.deepEqual((await constant.refresh()).sources, {});
  assert.deepEqual(await constant.read(), [{ label: 'orders' }]);
  assert.deepEqual(calls, ['orders']);
  await assert.rejects(db.view('needed', 'SELECT * FROM archive').refresh(), /Archive offline/);
});
