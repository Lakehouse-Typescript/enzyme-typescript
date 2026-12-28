# Maintain a SQL view

[Quick start](../README.md) · [Working example](../examples/orders.mjs)

## Register inputs

Create an `Enzyme` instance, register all required inputs, then call `view(name, sql, options)`. A view captures its registrations at definition time. A refresh opens each source at one committed version. The report records each version independently. For related Iceberg writes, Lakebranch can publish several tables in a single REST catalog transaction.

Use a local directory, a file URL, or an async loader that accepts an abort signal and returns a fresh table handle. Give each input a distinct SQL identifier. Use `refresh({ signal })` to cancel a running update.

- Iceberg v2 and v3 tables supply file-level before and after images. Matching rows cancel during file rewrites. Keep the last processed snapshot and the intervening lineage for incremental reads.
- Delta tables with change data feed supply inserts, deletes and both update images. With ordinary Delta append logs, Enzyme verifies the old file prefix and reads the new suffix. A rewrite can use a full refresh.
- For a new source identity, changed schema or expired history, the automatic policy rebuilds the view from current data.

## Use a REST catalog

Use a configured Iceberg client with access to the catalog and its data files. The client opens a table handle with a pinned metadata version.

```ts
import { RestCatalog } from 'iceberg-typescript/rest';
import { Enzyme } from 'enzyme-typescript';

const catalog = await RestCatalog.connect(process.env.CATALOG_URL!, {
  token: process.env.ICEBERG_BEARER_TOKEN!,
});
const engine = new Enzyme({ checkpoint: './views.sqlite' });
engine.registerIcebergCatalog('sales', catalog, { namespace: ['retail'], name: 'sales' });
try {
  const count = engine.view('size', 'SELECT COUNT(*) AS n FROM sales');
  console.log(await count.refresh(), await count.read());
} finally {
  engine.close();
}
```

## Incremental SQL

Use plain table and column identifiers with optional aliases. Enzyme binds the original SQL through `iceberg-sql` and uses the same engine for predicates and joins.

- Project individual columns and filter with deterministic comparisons, boolean expressions and null checks.
- Aggregate with `COUNT(*)`, `COUNT(column)` and integer `SUM`, `AVG`, `MIN` and `MAX`. Include each grouping key once in the projection. An empty scalar aggregate retains its single row. A grouped aggregate removes its last row when the group empties.
- Join two distinct tables with an inner equality join on one matching key. Enzyme applies left-side changes against the previous right side and right-side changes against the updated left side. This counts simultaneous inserts exactly once and preserves duplicate matches.
- Sort by a selected key or alias with `ORDER BY`. Use explicit ordering for stable display. Each output column needs a unique name.

The incremental path accepts integer, bigint, boolean, string and double source columns. Choose integers, strings or booleans as stable keys. Additional SQL supported by the SQL engine, including outer joins, distinct aggregates and complex schemas, uses the full query path. Keep SQL definitions trusted and use exact integers for financial amounts.

## Choose a refresh policy

`await view.explain()` shows source versions, eligibility and the initial decision. `await view.refresh()` returns the actual strategy and reason after reading the changes. `rowsRead` counts input rows or raw change images. `rowsWritten` counts changed result keys, including deleted groups. `total` counts current output rows.

| Policy | Behavior |
| --- | --- |
| `auto` | Bootstrap from snapshots, skip unchanged eligible inputs, and use changes when available. The default cost heuristic rebuilds above the larger of 4,096 row changes and 65% of the previous row count. |
| `incremental` | Bootstrap an eligible view once. Require subsequent refreshes to use retained changes. A failed refresh preserves the previous checkpoint. |
| `full` | Recompute on every refresh. |

Set `maxChangeRatio` to override the automatic threshold. For example, `{ maxChangeRatio: 0.25 }` favors a rebuild above one changed row per four previous input rows. The estimate uses net row changes after cancellation. `refresh({ full: true })` requests a one-time rebuild. Large integer sums near the signed 64-bit limits may require a batch check in SQL encounter order.

## Restore a view

Reopen the checkpoint and register the inputs under their original names. `read()` returns the last committed result. Call `refresh()` to advance it. In-memory storage lasts for the engine's lifetime. Save SQLite files on trusted local storage. Each successful update commits its join indexes, accumulators, output, change log and source positions together. Concurrent writers compare checkpoint versions at publication. Retry a conflict against the new version.

Budget memory for the full input and projected rows during bootstrap, for changed rows and matching join keys during subsequent updates, and for the result when reading. SQLite stores one index entry per join key and the matching rows on each side. Minima and maxima retain value frequencies. Equal projection rows retain their multiplicities.

`poll(cursor)` refreshes and returns a new cursor plus replacements for affected keys. An empty row array removes a group. Save the cursor after accepting the rows. A call with an empty cursor returns the current view. The checkpoint retains 128 versions of changes by default. Set `history` in the engine options to tune this. After a definition change, schema change or expired cursor, replay the current view and reconcile downstream tables.

## Publish and query results

Build the matching Lakeflow and Reyden checkouts and install their local archives. Pass the same `sales` view from the quick start to both consumers.

```ts
import { Pipeline } from 'lakeflow-typescript';
import { Reyden } from 'reyden-typescript';

const pipeline = new Pipeline('daily', { checkpoint: './pipeline.sqlite' });
const totals = pipeline.incrementalView('totals', sales);
await pipeline.run();
console.table(pipeline.read(totals));

const db = new Reyden().registerSnapshot('totals', signal => sales.snapshotProvider(signal));
console.log(await db.query('SELECT * FROM totals ORDER BY revenue DESC'));
```

To publish the grouped output to a dedicated, initially empty Delta table, use every projected grouping column as a non-null merge key. Create a separate stream for changes and give each destination an independent delivery name.

```ts
import { openTable } from 'delta-typescript';
import { mergeDelta } from 'lakeflow-typescript/delta';

const publish = new Pipeline('publish', { checkpoint: './pipeline.sqlite' });
const keys = ['city'];
const feed = publish.connect('changes', sales.changes(keys));
await publish.run();
await publish.deliver('sales-delta', feed, async rows =>
  mergeDelta(await openTable('./city-sales'), rows, keys));
```

Use `mergeIceberg` from `lakeflow-typescript/iceberg` with a fresh local or REST table handle for Iceberg. The connector emits inserts, updated values and complete delete images. Delivery retries can repeat a batch. Both merge helpers reconcile by key. When rebuilding from a new cursor, initialize a fresh destination or reconcile the complete output.

## Command line

A JSON file defines one view. Resolve table and checkpoint paths relative to the JSON file.

```json
{
  "name": "revenue",
  "checkpoint": "views.sqlite",
  "tables": { "orders": { "format": "delta", "path": "orders" } },
  "sql": "SELECT shop, SUM(cents) AS revenue FROM orders GROUP BY shop",
  "options": { "policy": "auto" }
}
```

Save it as `revenue.json` next to the orders directory. From a built checkout run the following commands.

```sh
node dist/cli.js explain revenue.json
node dist/cli.js refresh revenue.json
node dist/cli.js read revenue.json
node dist/cli.js refresh revenue.json --full
```

The installed commands are `enzyme`, `enzyme-ts` and `enzyme-typescript`. JSON output uses decimal strings for bigint values.

## Development

Use `npm ci`, `npm test` and `npm run format:check`. Run `npm pack` to build a local archive.
