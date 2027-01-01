# Enzyme features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line)

| Task | API | Behavior |
| --- | --- | --- |
| [Follow tables](docs/views.md#register-inputs) | `registerIceberg`, `registerIcebergCatalog`, `registerDelta` | Pin input versions, follow Iceberg snapshot ancestry and Delta change data, and detect table replacement. |
| [Maintain SQL](docs/views.md#incremental-sql) | `view`, `explain`, `refresh`, `read` | Apply inserts, updates and deletes to projections, unique rows, grouped aggregates and joins on [one or more keys](docs/views.md#match-stores-within-each-tenant). |
| [Find unmatched orders](docs/views.md#find-unmatched-orders) | `LEFT JOIN`, `RIGHT JOIN`, `FULL JOIN`, `SELECT DISTINCT` | Follow orders as their first matching shop arrives and their last match disappears. |
| [Compare metrics](docs/views.md#compare-metrics-in-one-view) | `FILTER (WHERE …)` | Give each aggregate its own condition and keep groups with zero matching orders. |
| [Calculate line totals](docs/views.md#calculate-line-totals) | `SUM(price * quantity)`, `AVG(price * quantity)` | Apply integer prices, discounts and quantities to changed rows and retract earlier amounts after corrections. |
| [Track a sales threshold](docs/views.md#track-a-sales-threshold) | `HAVING` | Publish groups when they qualify, withdraw them after refunds and keep their totals across restarts. |
| [Keep a ranked shortlist](docs/views.md#keep-a-ranked-shortlist) | `ORDER BY`, `LIMIT`, `OFFSET` | Promote the next qualifying group from the checkpoint and publish changes to the selected page. |
| [Count unique customers](docs/views.md#count-unique-customers) | `COUNT(DISTINCT customer)`, `COUNT(DISTINCT tenant, customer)` | Count buyers across tenants through duplicate orders, deletes and checkpoint restarts. |
| [Choose a strategy](docs/views.md#choose-a-refresh-policy) | `policy`, `maxChangeRatio`, `full` | Choose automatic planning, require incremental updates, or request a complete rebuild. |
| [Recover](docs/views.md#restore-a-view) | `checkpoint`, `history`, `poll` | Save view state and input positions atomically. Replay keyed changes for independent consumers. |
| [Publish](docs/views.md#publish-and-query-results) | `changes`, `snapshotProvider` | Send grouped changes into Lakeflow merge sinks and serve immutable snapshots through Reyden. |
| [Operate](docs/views.md#command-line) | `enzyme explain`, `enzyme refresh`, `enzyme read` | Inspect and refresh a file-backed view across processes. |
