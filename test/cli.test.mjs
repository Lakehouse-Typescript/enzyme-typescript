import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';

test('CLI persists across processes and resolves paths relative to its config', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'enzyme-cli-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const config = join(dir, 'view.json');
  await writeFile(
    config,
    JSON.stringify({
      name: 'v',
      sql: 'SELECT SUM(cents) AS total FROM orders',
      tables: { orders: { format: 'delta', path: 'orders' } },
      checkpoint: 'state.sqlite',
    }),
  );
  const table = await createTable(join(dir, 'orders'), s.struct({ cents: s.long() }), {
    rows: [{ cents: 9007199254740993n }],
    changeDataFeed: true,
  });
  const cli = (...args) =>
    spawnSync(process.execPath, [fileURLToPath(new URL('../dist/cli.js', import.meta.url)), ...args], {
      encoding: 'utf8',
    });
  function run(command, ...flags) {
    const proc = cli(command, config, ...flags);
    assert.equal(proc.status, 0, proc.stderr);
    return JSON.parse(proc.stdout);
  }
  assert.equal(run('explain').strategy, 'full');
  assert.equal(run('refresh').strategy, 'full');
  await table.append([{ cents: 2n }]);
  assert.deepEqual(run('read'), [{ total: '9007199254740993' }]);
  assert.equal(run('refresh').strategy, 'incremental');
  assert.deepEqual(run('read'), [{ total: '9007199254740995' }]);
  assert.equal(run('refresh', '--full').strategy, 'full');
  assert.equal(cli('read', config, '--full').status, 1);
  assert.equal(cli('--bogus').status, 1);
});
