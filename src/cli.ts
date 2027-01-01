#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { Enzyme, type ViewOptions } from './index.js';

const usage = `Usage: enzyme <command> <view.json> [--full]
Aliases: enzyme-ts, enzyme-typescript

  explain    Show source versions and the planned refresh strategy
  refresh    Commit an incremental update or bootstrap the view
  read       Read the last successful result

  --full         Rebuild from current inputs during refresh
  -h, --help     Show this help
  -v, --version  Print the installed version

Example:
  enzyme explain view.json

Paths in the JSON file are relative to that file. Integers wider than
the JavaScript safe range and other bigint values print as decimal strings.`;

interface Spec {
  name: string;
  sql: string;
  checkpoint: string;
  tables: Record<string, { format: 'iceberg' | 'delta'; path: string }>;
  options?: ViewOptions;
}

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean', short: 'v' },
      full: { type: 'boolean' },
    },
  });
  if (values.help || !process.argv.slice(2).length) return console.log(usage);
  if (values.version)
    return console.log(
      JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8')).version,
    );
  const [cmd, file] = positionals;
  if (
    !cmd ||
    !['refresh', 'explain', 'read'].includes(cmd) ||
    !file ||
    positionals.length !== 2 ||
    (values.full && cmd !== 'refresh')
  )
    throw new Error(usage);
  const base = dirname(resolve(file));
  const spec: Spec = JSON.parse(await readFile(file, 'utf8'));
  if (!spec?.name || !spec.sql || !spec.checkpoint || !spec.tables || Array.isArray(spec.tables))
    throw new Error('Provide name, sql, checkpoint and tables in the view definition');
  const db = new Enzyme({ checkpoint: resolve(base, spec.checkpoint) });
  try {
    for (const [name, input] of Object.entries(spec.tables)) {
      if (!input.path) throw new Error('Missing table path for ' + name);
      const path = resolve(base, input.path);
      if (input.format === 'iceberg') db.registerIceberg(name, path);
      else if (input.format === 'delta') db.registerDelta(name, path);
      else throw new Error('Choose iceberg or delta for ' + name);
    }
    const view = db.view(spec.name, spec.sql, spec.options);
    const output =
      cmd === 'read'
        ? await view.read()
        : cmd === 'explain'
          ? await view.explain()
          : await view.refresh({ full: !!values.full });
    console.log(JSON.stringify(output, (_, v) => (typeof v === 'bigint' ? String(v) : v), 2));
  } finally {
    db.close();
  }
}
main().catch((err: unknown) => {
  if (err instanceof Error && 'code' in err && err.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    console.error(err.message.split('. To specify a positional argument')[0] + '\nRun enzyme --help for usage.');
  } else console.error(err instanceof Error ? err.message : err);
  process.exitCode = 1;
});
