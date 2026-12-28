import assert from 'node:assert/strict';
import { cp, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { deserialize, serialize } from 'node:v8';
import { createTable, FileStorage, openTable, s } from 'delta-typescript';
import { Enzyme } from 'enzyme-typescript';

const sql = 'SELECT city, SUM(cents) AS total FROM orders GROUP BY city';
const order = (cents) => ({ city: 'Oslo', cents });
const totals = (total) => [{ city: 'Oslo', total }];

async function fixture(t, changeDataFeed = true) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-delta-lineage-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders');
  const checkpoint = join(root, 'views.sqlite');
  const table = await createTable(path, s.struct({ city: s.string(), cents: s.integer() }), {
    changeDataFeed,
    partitionBy: ['city'],
    rows: [order(1)],
  });
  function open(input = path) {
    const db = new Enzyme({ checkpoint }).registerDelta('orders', input);
    t.after(() => db.close());
    return db;
  }
  return { open, checkpoint, path, table, root };
}

for (const cdf of [true, false]) {
  for (const advance of [false, true]) {
    const mode = cdf ? 'change feed' : 'append log';
    const version = advance ? 'a later version' : 'the same version';
    test(`Delta ${mode} recognizes a divergent copy with the same UUID at ${version}`, async (t) => {
      const { open, path, table, root } = await fixture(t, cdf);
      const fork = join(root, 'fork');
      await cp(path, fork, { recursive: true });
      const original = await table.append([order(2)]);
      let copy = await (await openTable(fork)).append([order(99)]);
      assert.equal(copy.metadata.id, original.metadata.id);
      assert.equal(copy.version, original.version);
      const initial = open();
      const { cursor } = await initial.view('sales', sql).poll();
      await initial.view('strict', sql).refresh();
      if (advance) copy = await copy.append([order(7)]);
      const resumed = open(fork);
      const strict = resumed.view('strict', sql, { policy: 'incremental' });
      await assert.rejects(strict.refresh(), /Delta|identity|change feed/);
      assert.deepEqual(await strict.read(), totals(3n));
      const auto = resumed.view('sales', sql);
      const expected = advance ? 107n : 100n;
      if (!advance) assert.equal((await auto.explain()).strategy, 'full');
      assert.equal((await auto.refresh()).strategy, 'full');
      assert.deepEqual(await auto.read(), totals(expected));
      assert.deepEqual((await auto.changes(['city']).read(cursor)).rows, [
        { ...totals(expected)[0], _commit_version: 2n, _change_type: 'update_postimage' },
      ]);
      await copy.append([order(1)]);
      assert.equal((await auto.refresh()).strategy, 'incremental');
      assert.deepEqual(await auto.read(), totals(expected + 1n));
    });
  }
}

test('Delta CDF checks checkpoint metadata and reads only newly appended data files', async (t) => {
  const { open, path, table } = await fixture(t);
  const storage = new FileStorage(path);
  const data = new Set();
  const tracked = {
    list: (dir) => storage.list(dir),
    stat: (key) => storage.stat(key),
    read(key, range, signal) {
      if (!key.startsWith('_delta_log/')) data.add(key);
      return storage.read(key, range, signal);
    },
  };
  const first = await table.append([order(2)]);
  const view = open(async () => openTable(tracked)).view('sales', sql, { policy: 'incremental' });
  await view.refresh();
  assert.equal(data.size, 2);
  data.clear();
  // A Delta checkpoint can encode numeric file metadata as bigint and reorder files.
  await first.checkpoint();
  const reordered = open(async () => {
    const latest = await openTable(tracked);
    const files = latest.files().slice().reverse();
    latest.files = () => files;
    return latest;
  }).view('sales', sql, { policy: 'incremental' });
  assert.equal((await reordered.refresh()).strategy, 'noop');
  assert.equal(data.size, 0);
  const next = await first.append([order(4)]);
  const report = await view.refresh();
  assert.equal(report.strategy, 'incremental');
  assert.equal(report.rowsRead, 1);
  assert.deepEqual(data, new Set([next.files().at(-1).path]));
  assert.deepEqual(await view.read(), totals(7n));
});

test('one verified append reads its suffix and a rewrite uses Delta change images', async (t) => {
  const { open, path, table } = await fixture(t);
  let feedReads = 0;
  const view = open(async () => {
    const current = await openTable(path);
    const read = current.changes.bind(current);
    current.changes = (...args) => {
      feedReads++;
      return read(...args);
    };
    return current;
  }).view('sales', sql, { policy: 'incremental' });
  await view.refresh();
  const next = await table.append([order(2)]);
  assert.equal((await view.refresh()).rowsRead, 1);
  assert.equal(feedReads, 0);
  assert.deepEqual(await view.read(), totals(3n));
  await next.overwrite([order(4), order(5)]);
  assert.equal((await view.refresh()).strategy, 'incremental');
  assert.equal(feedReads, 1);
  assert.deepEqual(await view.read(), totals(9n));
});

test('a legacy Delta CDF checkpoint upgrades once through a full refresh', async (t) => {
  const { table, open, checkpoint } = await fixture(t);
  const db = open();
  await db.view('sales', sql).refresh();
  const state = new DatabaseSync(checkpoint);
  try {
    const prior = deserialize(state.prepare('SELECT data FROM enzyme_views').get().data);
    delete prior.positions.get('orders').deltaFingerprint;
    state.prepare('UPDATE enzyme_views SET data=?').run(serialize(prior));
  } finally {
    state.close();
  }
  await table.append([order(2)]);
  const strict = open().view('sales', sql, { policy: 'incremental' });
  await assert.rejects(strict.refresh(), /Delta|identity|full refresh/);
  assert.deepEqual(await strict.read(), totals(1n));
  const view = open().view('sales', sql);
  assert.equal((await view.refresh()).strategy, 'full');
  assert.deepEqual(await view.read(), totals(3n));
  assert.equal((await strict.refresh()).strategy, 'noop');
});

test('an expired Delta base rebuilds in auto and keeps the prior strict checkpoint readable', async (t) => {
  const { table, path, open } = await fixture(t);
  const db = open();
  const strict = db.view('strict', sql, { policy: 'incremental' });
  const auto = db.view('sales', sql);
  await strict.refresh();
  await auto.refresh();
  const next = await table.append([order(2)]);
  await next.checkpoint();
  await rm(join(path, '_delta_log', '00000000000000000000.json'));
  await assert.rejects(strict.refresh());
  assert.deepEqual(await strict.read(), totals(1n));
  assert.equal((await auto.refresh()).strategy, 'full');
  assert.deepEqual(await auto.read(), totals(3n));
});
