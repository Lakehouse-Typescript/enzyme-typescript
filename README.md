# Enzyme TypeScript - Refresh materialized views on Iceberg and Delta Lake

Enzyme keeps SQL materialized views in sync with Apache Iceberg and Delta Lake tables. It saves group totals, join indexes and table versions in SQLite. Each refresh tells you which strategy it used, how many rows it read and which groups changed.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/enzyme-typescript/blob/main/FEATURES.md) · [Guide](docs/views.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="run-a-mixed-table-view"></a>

## Quick start

Run the [orders example](examples/orders.mjs) from the repository root to see how one sale changes the ranking of two cities.

```sh
npm ci
npm run demo
```

The first refresh joins Delta orders with Iceberg stores. The next refresh reads a single 1,500-cent order for Oslo and updates just that city’s total.

| City | First refresh (cents) | Second refresh (cents) |
| --- | ---: | ---: |
| Berlin | 2,500 | 2,500 |
| Oslo | 1,800 | 3,300 |

Two more orders arrive before Lyon registers as a shop. A `LEFT JOIN` with `DISTINCT` lists the shop once. Add Lyon to the Iceberg table and the next refresh matches both orders.

## Refresh your own view

Use a Delta `orders` table with change data feed enabled and an Iceberg v2 or v3 `shops` table. The query joins `orders.shop` to `shops.id` and sums `orders.cents` by city. Keep `views.sqlite` with your application data.

```ts
import { Enzyme } from 'enzyme-typescript';

const engine = new Enzyme({ checkpoint: './views.sqlite' })
  .registerDelta('orders', './orders')
  .registerIceberg('shops', './shops');
try {
  const sales = engine.view('sales', `
    SELECT s.city, SUM(o.cents) AS revenue
    FROM orders o JOIN shops s ON o.shop = s.id
    GROUP BY s.city ORDER BY revenue DESC
  `);
  console.log(await sales.explain());
  console.log(await sales.refresh());
  console.table(await sales.read());
} finally {
  engine.close();
}
```

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `enzyme`.

For your own view definition, run `node dist/cli.js explain view.json` to see the source versions and refresh strategy. The [sales dashboard](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/lakehouse-engines.md) follows a changed order through a refresh.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `enzyme`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `enzyme` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/enzyme" --version
```

## Guides

Follow the [top ten shops](docs/views.md#keep-a-ranked-shortlist), track [unmatched orders](docs/views.md#find-unmatched-orders), [count unique buyers](docs/views.md#count-unique-customers) or [compare filtered metrics](docs/views.md#compare-metrics-in-one-view).

[Refresh policies](docs/views.md#choose-a-refresh-policy) · [REST catalog](docs/views.md#use-a-rest-catalog) · [Lakeflow and Reyden](docs/views.md#publish-and-query-results) · [CLI](docs/views.md#command-line)

This independent implementation draws on the [Enzyme paper](https://arxiv.org/abs/2603.27775).
