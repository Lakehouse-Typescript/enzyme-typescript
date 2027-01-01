# Maintain a SQL view

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Register inputs](#register-inputs) · [Use a REST catalog](#use-a-rest-catalog) · [Incremental SQL](#incremental-sql) · [Choose a refresh policy](#choose-a-refresh-policy) · [Restore a view](#restore-a-view) · [Publish and query results](#publish-and-query-results) · [Command line](#command-line) · [Development](#development)

[Working example](../examples/orders.mjs)

## Register inputs

Create an `Enzyme` instance, register all required inputs, then call `view(name, sql, options)`. A view captures its registrations at definition time. Each refresh opens only the tables referenced by the SQL and reports their committed versions. A view over `orders` can keep refreshing while a separately registered archive is offline. Repeated references to one table share a snapshot. For related Iceberg writes, Lakebranch can publish several tables in a single REST catalog transaction.

Use a local directory, a file URL, or an async loader that accepts an abort signal and returns a fresh table handle. Give each input a distinct SQL identifier. Use `refresh({ signal })` to cancel a running update.

- Iceberg v2 and v3 tables supply file-level before and after images. Matching rows cancel during file rewrites. Keep the last processed snapshot and the intervening lineage for incremental reads.
- For imported files that use column names, Enzyme saves the Iceberg `schema.name-mapping.default` property with each source position. A change to this property can point a column at a different value in existing files. Automatic refresh rebuilds the view even when the snapshot ID stays the same. Other property edits alone keep the saved result.
- Delta tables with change data feed supply inserts, deletes and both update images. Enzyme checks the active files at the saved version before replay, so a restored copy with a different history triggers a rebuild. With ordinary Delta append logs, Enzyme verifies the old file prefix and reads the new suffix.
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

- Project individual columns, choose unique rows with `SELECT DISTINCT` and filter with deterministic comparisons, boolean expressions and null checks.
- Aggregate with `COUNT(*)`, `COUNT(column)` and integer `SUM`, `AVG`, `MIN` and `MAX`. Include each grouping key once in the projection. An empty scalar aggregate retains its single row. A grouped aggregate removes its last row when the group empties.
- Join two distinct tables with `INNER`, `LEFT`, `RIGHT` or `FULL` joins. Combine equality comparisons with `AND`. Each pair uses the same type on both sides. Enzyme applies left-side changes against the previous right side and right-side changes against the updated left side. This counts simultaneous inserts exactly once and preserves duplicate matches.
- Sort by a selected key or alias with `ORDER BY`. Use explicit ordering for stable display. Each output column needs a unique name.

Incremental queries can reference integer, bigint, boolean, string and double columns. The same table can hold timestamps, nested data and binary values alongside them. For example, a report on shop and amount can refresh incrementally from a Tableflow table that also records the Kafka timestamp. Choose integers, strings or booleans as stable keys. Additional SQL supported by the SQL engine, including range joins, computed projections and direct references to complex values, uses the full query path. Keep SQL definitions trusted and use exact integers for financial amounts.

### Find unmatched orders

The following view lists each shop code that still needs a matching shop. The first matching shop removes the code. Deleting the last match brings it back while orders for that code remain.

```sql
SELECT DISTINCT o.shop AS shop
FROM orders o LEFT JOIN shops s ON o.shop = s.id
WHERE s.id IS NULL AND o.shop IS NOT NULL
ORDER BY shop
```

`SELECT DISTINCT` treats the selected columns together as a key. A second order for a missing shop keeps the same output. The last deletion removes it. Use `view.changes(['shop'])` to publish each transition.

### Compare metrics in one view

Each aggregate can select its own rows with `FILTER`. This view counts all orders and shows how many reached 2,000 cents. A shop with only smaller orders keeps its row with a count of zero and a null sum.

```sql
SELECT shop, COUNT(*) AS orders,
       COUNT(*) FILTER (WHERE cents >= 2000) AS large_orders,
       SUM(cents) FILTER (WHERE cents >= 2000) AS large_revenue
FROM orders
GROUP BY shop
ORDER BY shop
```

Use `WHERE` for conditions shared by every metric. A filter contributes to its aggregate only when its condition is true. For example, `COUNT(DISTINCT customer) FILTER (WHERE paid)` counts each paying customer once.

### Calculate line totals

Compute revenue from unit prices and quantities as sales arrive. This view shows shops with at least 10,000 cents in paid sales. A return uses a negative quantity.

```sql
SELECT shop,
       SUM((price - discount) * quantity) AS revenue,
       AVG((price - discount) * quantity) AS mean_line
FROM orders
WHERE paid
GROUP BY shop
HAVING revenue >= 10000
ORDER BY revenue DESC, shop
```

Use integer columns and literals, parentheses, unary signs, addition, subtraction and multiplication in `SUM` and `AVG`. A correction retracts the previous line amount and adds the replacement. SQL evaluates each expression with its original integer width and skips null results. A value outside the supported range leaves the previous checkpoint available for a retry.

These expressions also work in filtered aggregates, joins and measures used only in `HAVING`. Decimal, floating-point and computed `DISTINCT` measures use full SQL evaluation. For an existing batch view, run `refresh({ full: true })` once to initialize the new state and start the grouped feed with a fresh cursor.

### Track a sales threshold

Use `HAVING` to publish shops once they reach a sales target. This view shows the total for each shop with at least two buyers and 10,000 cents in sales.

```sql
SELECT shop, SUM(cents) AS revenue
FROM orders
GROUP BY shop
HAVING COUNT(DISTINCT customer) >= 2 AND revenue >= 10000
ORDER BY revenue DESC, shop
```

Enzyme keeps each shop's totals in the checkpoint, including shops below the target. Each incremental refresh checks only the affected groups. A qualifying shop enters `view.changes(['shop'])` as an insert. A refund that takes it below the target produces a delete with the previous values. Later sales can bring it back, including after a restart.

Use group keys, aliases, aggregate calls, comparisons and boolean conditions in `HAVING`. Measures used only for the condition stay private. For an existing batch view, call `refresh({ full: true })` once to initialize the groups and start the keyed feed with a fresh cursor.

To follow one family of shops, add a pattern to the condition. For example, `HAVING shop ILIKE 'north%' AND revenue >= 10000` includes both `North` and `NORTHWEST`. Use `LIKE` for a case-sensitive match. These patterns also work in `WHERE` and aggregate `FILTER` conditions. Enzyme checks up to 4,096 affected groups at a time and keeps the remaining groups ready for later sales.

### Keep a ranked shortlist

Use a grouping key to settle ties. This view follows the ten shops with the most sales among shops with at least two orders.

```sql
SELECT shop, SUM(cents) AS revenue
FROM orders
GROUP BY shop
HAVING COUNT(*) >= 2
ORDER BY revenue DESC, shop ASC
LIMIT 10
```

Enzyme saves an ordered SQLite index of qualifying groups. A refund can promote the next shop from the checkpoint, including after a restart. `read()` returns the selected page in order. `changes(['shop'])` publishes entries, exits and changes to visible values. A change below the cutoff advances the input checkpoint and keeps the feed quiet.

For incremental ranking, include every grouping key in `ORDER BY`, using projected keys or aliases. `SELECT DISTINCT` works the same way with all selected columns as keys. Use a whole-number `LIMIT` and add `OFFSET` for a later page. Use `NULLS FIRST` or `NULLS LAST` to choose where nulls appear. For other orderings the automatic policy runs the full SQL query. An existing batch view can initialize the index with `refresh({ full: true })`, followed by a fresh consumer cursor.

### Track a range of totals

Use `BETWEEN` to include both endpoints of a range and `IN` to choose a set of values. Both work in `WHERE`, aggregate `FILTER` and `HAVING`. This view follows shops with two to four orders and a net total from 50 through 100 cents.

```sql
SELECT shop, SUM(cents) FILTER (WHERE kind IN ('sale', 'return')) AS total
FROM orders
WHERE shop NOT IN ('test', 'closed')
GROUP BY shop
HAVING total BETWEEN 50 AND 100 AND COUNT(*) IN (2, 3, 4)
ORDER BY shop
```

Starting with 35 cents, sales of 15 and 50 cents bring the shop into the report at 50 and update it at 100. One more cent takes the shop out of the report. Reversing that sale brings it back at 100. Each change uses the saved totals, including after a restart.

For nullable keys, use an explicit `IS NULL` branch to include them. For example, `shop IS NULL OR shop NOT IN ('test', 'closed')` keeps unassigned orders. Membership subqueries use the full SQL path.

### Count unique customers

A store with three orders from one customer has one buyer. Deleting the first two orders keeps that buyer in the count. Deleting the third removes the buyer. The checkpoint preserves these counts across restarts, even when the displayed total stays the same.

```sql
SELECT store, COUNT(DISTINCT customer) AS buyers, COUNT(*) AS orders
FROM orders
GROUP BY store
ORDER BY buyers DESC, store
```

When two tenants can assign the same customer ID, count the pair together. For example, two orders from tenant A's customer 7 and one from tenant B's customer 7 give three complete orders and two buyers.

```sql
SELECT store, COUNT(tenant, customer) AS complete_orders,
       COUNT(DISTINCT tenant, customer) AS buyers
FROM orders
GROUP BY store
ORDER BY buyers DESC, store
```

Both counts include rows where every argument is present. Use one or more integer, bigint, string or boolean columns for distinct counts. Each group keeps a frequency per distinct combination. Add `FILTER (WHERE paid)` to count paying buyers, or use `HAVING COUNT(DISTINCT tenant, customer) >= 2` to show stores with at least two buyers.

Integer and bigint columns also support `SUM`, `AVG`, `MIN` and `MAX` with `DISTINCT`. For a view previously computed in batch, run `refresh({ full: true })` once to build the counts and start grouped consumers with a fresh cursor.

### Match stores within each tenant

When tenants reuse store codes, join on the tenant and the code together. Here a null code represents the tenant's default store. Ordinary `=` requires a known tenant. `IS NOT DISTINCT FROM` (also written `<=>`) lets two null codes match.

```sql
SELECT o.tenant, s.city, SUM(o.cents) AS revenue
FROM orders o JOIN stores s
  ON o.tenant = s.tenant AND o.store IS NOT DISTINCT FROM s.code
GROUP BY o.tenant, s.city
ORDER BY o.tenant, s.city
```

Enzyme indexes each tenant and code together. A change to one store looks up its orders using that pair. For a grouped change feed, use `view.changes(['tenant', 'city'])` with non-null tenant and city values. When upgrading an existing batch view, run `refresh({ full: true })` once to build the index, then start the grouped feed with a fresh cursor.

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

Single-table bootstrap requests the columns the query needs and accumulates projected batches as they arrive. Joins keep the supported scalar columns for later matches and deletions. Budget memory for groups, value frequencies and join indexes during bootstrap, changed rows and matching keys during updates, and the result when reading. SQLite stores one index entry per join key and the matching rows on each side.

For Delta change feeds, retain the transaction log through the saved base version. Verification reads snapshot metadata before applying the new images. Local paths and file URLs share up to 8 MiB of immutable log entries within one refresh. Custom loaders manage their own storage. Checkpoints created before Delta file verification upgrade on the first automatic rebuild. With strict incremental policy, run `await view.refresh({ full: true })` once to initialize verification. Previously batch-computed queries that now qualify for incremental refresh can use the same upgrade step.

Older Iceberg checkpoints need one full refresh to save the current name mapping, including tables that use field IDs exclusively. Automatic refresh performs this upgrade. With strict incremental policy, call `await view.refresh({ full: true })` once for the upgrade and after each mapping change. The last committed result remains available until the refresh succeeds.

`poll(cursor)` validates your position before loading inputs and returns a new cursor plus replacements for affected keys. An empty row array removes a group. Save the cursor after accepting the rows. Call `poll()` to read the current view. The checkpoint retains 128 versions of changes by default. Set `history` in the engine options to tune this. A full refresh with identical inputs, state metadata and output keeps the same cursor. After a definition change, schema change or expired cursor, replay the current view and reconcile downstream tables.

## Publish and query results

Build the matching Lakeflow and Reyden checkouts and install their local archives. Pass the same `sales` view from the quick start to both consumers.

```ts
import { Pipeline } from 'lakeflow';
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
import { mergeDelta } from 'lakeflow/delta';

const publish = new Pipeline('publish', { checkpoint: './pipeline.sqlite' });
const keys = ['city'];
const feed = publish.connect('changes', sales.changes(keys));
await publish.run();
await publish.deliver('sales-delta', feed, async rows =>
  mergeDelta(await openTable('./city-sales'), rows, keys));
```

Use `mergeIceberg` from `lakeflow/iceberg` with a fresh local or REST table handle for Iceberg. The connector emits inserts, updated values and complete delete images. Delivery retries can repeat a batch. Both merge helpers reconcile by key. When rebuilding from a new cursor, initialize a fresh destination or reconcile the complete output.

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

After building, run the optional local comparisons on Node.js 24.

```sh
node scripts/compare-joins.mjs
node --expose-gc benchmarks/refresh.mjs
```

The join comparison checks 16 queries against SQLite across 60 input versions and five restarts. The benchmark measures bootstrap, incremental refresh and initial SQLite size with in-memory sources and a file-backed checkpoint. Pass another checkout's built `dist` directory as the final argument to alternate the two builds. Set `TRIALS` to adjust the five measured repetitions per workload.
