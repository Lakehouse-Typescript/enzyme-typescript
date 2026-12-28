# Enzyme TypeScript — Incremental SQL materialized views

Maintain SQL results across Apache Iceberg and Delta Lake commits. Follow the [top ten shops](docs/views.md#keep-a-ranked-shortlist), track [unmatched orders](docs/views.md#find-unmatched-orders), [count unique buyers](docs/views.md#count-unique-customers) and [compare filtered metrics](docs/views.md#compare-metrics-in-one-view). Enzyme saves group totals, join indexes and input versions in SQLite. A refresh reports the strategy it used, the rows it read and the result groups that changed.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/enzyme-typescript/blob/main/FEATURES.md) · [Guide](docs/views.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="run-a-mixed-table-view"></a>

## Quick start

Run the [orders example](examples/orders.mjs) from this checkout.

```sh
npm ci
npm run example
```

The first refresh joins Delta orders with Iceberg stores. A new order for 1,500 cents moves Oslo into first place. The second refresh reads one change and updates one group.

| City | First refresh | Second refresh |
| --- | ---: | ---: |
| Berlin | 2,500 | 2,500 |
| Oslo | 1,800 | 3,300 |

The example then tracks two orders for an unregistered shop. A distinct left join lists the shop once. Adding Lyon to the Iceberg table clears both orders from the list in one incremental refresh.

## Refresh your own view

Use an existing Delta table with change data feed enabled and an Iceberg v2 or v3 table. Store the checkpoint alongside your application data.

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

[Refresh policies](docs/views.md#choose-a-refresh-policy) · [REST catalog](docs/views.md#use-a-rest-catalog) · [Lakeflow and Reyden](docs/views.md#publish-and-query-results) · [CLI](docs/views.md#command-line)

This independent implementation takes inspiration from the [Enzyme paper](https://arxiv.org/abs/2603.27775).
