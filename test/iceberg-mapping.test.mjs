import assert from 'node:assert/strict';
import { copyFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';
import { Enzyme } from 'enzyme-typescript';
import { icebergSource, SqlSession } from 'iceberg-sql';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';

const property = 'schema.name-mapping.default';
const mapping = (amount) => ({
  [property]: JSON.stringify([
    { 'field-id': 1, names: ['city'] },
    { 'field-id': 2, names: [amount] },
  ]),
});
const sql = 'SELECT city, SUM(cents) AS revenue FROM orders GROUP BY city ORDER BY city';
const totals = (revenue) => [{ city: 'Oslo', revenue }];

async function fixture(t, legacy = true) {
  const root = await mkdtemp(join(tmpdir(), 'enzyme-iceberg-mapping-'));
  const path = join(root, 'orders');
  const checkpoint = join(root, 'views.sqlite');
  let engine;
  t.after(async () => {
    engine?.close();
    await rm(root, { recursive: true, force: true });
  });
  const schema = defineSchema([required('city', 'string'), required('cents', 'long')]);
  let table = await LocalTable.create(path, schema, {
    formatVersion: 2,
    properties: legacy ? mapping('gross') : {},
  });
  if (legacy) {
    // One Avro record without field IDs: city=Oslo, gross=100, net=75.
    const file = join(root, 'sales.avro');
    await copyFile(new URL('./fixtures/legacy-sales.avro', import.meta.url), file);
    table = await table.appendFiles([await table.describeDataFile(file)]);
  } else table = await table.append([{ city: 'Oslo', cents: 100n }]);
  function open(policy = 'auto') {
    engine?.close();
    engine = new Enzyme({ checkpoint }).registerIceberg('orders', path);
    return engine.view('sales', sql, { policy });
  }
  async function compare(view, expected) {
    const db = new SqlSession();
    db.register('orders', icebergSource(await LocalTable.open(path)));
    const { rows } = await db.query(sql);
    assert.deepEqual(rows, [['Oslo', expected]]);
    assert.deepEqual(await view.read(), totals(expected));
  }
  return { table, checkpoint, open, compare };
}

test('a metadata-only remap corrects prior sales and the next append resumes incrementally', async (t) => {
  let { table, open, compare } = await fixture(t);
  let view = open();
  const { cursor } = await view.changes(['city']).read();
  await compare(view, 100n);
  const initial = table.currentSnapshot()['snapshot-id'];
  table = await table.updateProperties({ owner: 'retail' });
  assert.equal((await view.refresh()).strategy, 'noop');
  table = await table.updateProperties(mapping('net'));
  assert.equal(table.currentSnapshot()['snapshot-id'], initial);
  view = open('incremental');
  await assert.rejects(view.refresh(), /Iceberg name mapping changed/);
  assert.deepEqual(await view.read(), totals(100n));
  view = open();
  assert.equal((await view.explain()).strategy, 'full');
  const report = await view.refresh();
  assert.deepEqual([report.strategy, report.rowsRead], ['full', 1]);
  await compare(view, 75n);
  const changes = await view.changes(['city']).read(cursor);
  assert.deepEqual(changes.rows, [
    { city: 'Oslo', revenue: 75n, _change_type: 'update_postimage', _commit_version: 2n },
  ]);
  assert.equal((await view.refresh()).strategy, 'noop');
  await table.append([{ city: 'Oslo', cents: 10n }]);
  view = open('incremental');
  const next = await view.refresh();
  assert.deepEqual([next.strategy, next.rowsRead], ['incremental', 1]);
  await compare(view, 85n);
});

test('a remap followed by an append rebuilds from both files and a failed remap preserves the checkpoint', async (t) => {
  let { table, open, compare } = await fixture(t);
  const view = open();
  await view.refresh();
  table = await table.updateProperties(mapping('net'));
  table = await table.append([{ city: 'Oslo', cents: 10n }]);
  const report = await view.refresh();
  assert.deepEqual([report.strategy, report.rowsRead], ['full', 2]);
  await compare(view, 85n);
  table = await table.updateProperties({}, [property]);
  assert.equal((await view.explain()).strategy, 'full');
  await assert.rejects(view.refresh(), /missing required field/i);
  const recovered = open('incremental');
  assert.deepEqual(await recovered.read(), totals(85n));
  await table.updateProperties(mapping('gross'));
  await recovered.refresh({ full: true });
  await compare(recovered, 110n);
  assert.equal((await recovered.refresh()).strategy, 'noop');
});

for (const legacy of [true, false]) {
  test(
    'older checkpoints initialize once on tables ' + (legacy ? 'with' : 'without') + ' a mapping',
    async (t) => {
      const { open, checkpoint, table, compare } = await fixture(t, legacy);
      await open().refresh();
      const state = new DatabaseSync(checkpoint);
      try {
        const meta = deserialize(state.prepare('SELECT data FROM enzyme_views').get().data);
        delete meta.positions.get('orders').icebergNameMapping;
        state.prepare('UPDATE enzyme_views SET data=?').run(serialize(meta));
      } finally {
        state.close();
      }
      if (legacy) await table.updateProperties(mapping('net'));
      const strict = open('incremental');
      await assert.rejects(strict.refresh(), /Initialize Iceberg name mapping/);
      assert.deepEqual(await strict.read(), totals(100n));
      const auto = open();
      assert.equal((await auto.refresh()).strategy, 'full');
      await compare(auto, legacy ? 75n : 100n);
      assert.equal((await open('incremental').refresh()).strategy, 'noop');
    },
  );
}
