import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { Enzyme } from 'enzyme-typescript';

const sql = 'SELECT city, SUM(cents) AS total FROM orders GROUP BY city';
const oslo = { city: 'Oslo', cents: 10 };

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'enzyme-cursors-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'orders');
  const table = await createTable(path, s.struct({ city: s.string(), cents: s.integer() }), {
    rows: [oslo],
    changeDataFeed: true,
  });
  let reads = 0;
  const open = () => {
    const db = new Enzyme({ checkpoint: join(dir, 'views.sqlite'), history: 1 });
    t.after(() => db.close());
    return db.registerDelta('orders', async () => {
      reads++;
      return openTable(path);
    });
  };
  return { table, open, reads: () => reads };
}

for (const mode of ['poll', 'changes']) {
  const consume = (view, cursor) =>
    mode === 'poll' ? view.poll(cursor) : view.changes(['city']).read(cursor);

  test(`${mode} rejects a stale definition before touching a replacement view or its history`, async (t) => {
    const { table, open, reads } = await fixture(t);
    const old = open().view('sales', sql);
    const { cursor } = await consume(old);
    const current = open().view('sales', 'SELECT city, COUNT(*) AS n FROM orders GROUP BY city');
    const first = await current.poll();
    await table.append([oslo]);
    await current.refresh();
    const count = reads();
    await assert.rejects(consume(old, cursor), /Checkpoint changed/);
    assert.equal(reads(), count);
    assert.deepEqual(await current.read(), [{ city: 'Oslo', n: 2n }]);
    const next = await current.poll(first.cursor);
    assert.deepEqual(next.updates[0].rows, [{ city: 'Oslo', n: 2n }]);
  });

  test(`${mode} validates the supplied cursor against the version before refresh`, async (t) => {
    const { table, open, reads } = await fixture(t);
    const view = open().view('sales', sql);
    const { cursor } = await consume(view);
    await table.append([oslo]);
    for (const invalid of [
      { ...cursor, version: cursor.version + 1 },
      { ...cursor, version: 0 },
      { ...cursor, version: 1.5 },
      { ...cursor, generation: 'another-view' },
      null,
    ])
      await assert.rejects(consume(view, invalid), /Checkpoint changed/);
    assert.equal(reads(), 1);
    assert.deepEqual(await view.read(), [{ city: 'Oslo', total: 10n }]);
    const retry = consume(view, cursor);
    cursor.version++;
    const result = await retry;
    assert.equal(result.cursor.version, 2);
    assert.equal((mode === 'poll' ? result.updates[0].rows : result.rows)[0].total, 20n);
  });

  test(`${mode} replays the oldest retained cursor through a refresh that prunes its history`, async (t) => {
    const { table, open, reads } = await fixture(t);
    const view = open().view('sales', sql);
    const { cursor } = await consume(view);
    const next = await table.overwrite([
      { ...oslo, cents: 20 },
      { city: 'Berlin', cents: 30 },
    ]);
    await view.refresh();
    const latest = await next.overwrite([{ city: 'Berlin', cents: 40 }]);
    const resumed = open().view('sales', sql);
    const batch = await consume(resumed, cursor);
    assert.equal(batch.cursor.version, 3);
    if (mode === 'poll') {
      assert.equal(batch.updates.length, 2);
      assert.deepEqual(
        batch.updates.flatMap((u) => u.rows),
        [{ city: 'Berlin', total: 40n }],
      );
    } else {
      assert.deepEqual(
        batch.rows.sort((a, b) => a.city.localeCompare(b.city)),
        [
          { city: 'Berlin', total: 40n, _change_type: 'insert', _commit_version: 3n },
          { city: 'Oslo', total: 10n, _change_type: 'delete', _commit_version: 3n },
        ],
      );
    }
    await latest.append([oslo]);
    const count = reads();
    await assert.rejects(consume(resumed, cursor), /expired/);
    assert.equal(reads(), count);
    assert.deepEqual(await resumed.read(), [{ city: 'Berlin', total: 40n }]);
    assert.equal((await consume(resumed, batch.cursor)).cursor.version, 4);
  });
}

test('full-policy retries preserve real history when the inputs and output are unchanged', async (t) => {
  const { table, open } = await fixture(t);
  const view = open().view('full', sql, { policy: 'full' });
  const feed = view.changes(['city']);
  const first = await feed.read();
  await table.append([oslo]);
  const changed = await feed.read(first.cursor);
  assert.equal(changed.rows[0].total, 20n);
  assert.equal(changed.cursor.version, 2);
  for (let retry = 0; retry < 3; retry++) assert.deepEqual(await feed.read(first.cursor), changed);
  assert.deepEqual(await feed.read(changed.cursor), { cursor: changed.cursor, rows: [] });
});
