# Enzyme features

| Task | API | Behavior |
| --- | --- | --- |
| [Follow tables](docs/views.md#register-inputs) | `registerIceberg`, `registerIcebergCatalog`, `registerDelta` | Pin input versions, follow Iceberg snapshot ancestry and Delta change data, and detect table replacement. |
| [Maintain SQL](docs/views.md#incremental-sql) | `view`, `explain`, `refresh`, `read` | Apply inserts, updates and deletes to projections, grouped aggregates and two-table inner joins. |
| [Choose a strategy](docs/views.md#choose-a-refresh-policy) | `policy`, `maxChangeRatio`, `full` | Choose automatic planning, require incremental updates, or request a complete rebuild. |
| [Recover](docs/views.md#restore-a-view) | `checkpoint`, `history`, `poll` | Save view state and input positions atomically. Replay keyed changes for independent consumers. |
| [Publish](docs/views.md#publish-and-query-results) | `changes`, `snapshotProvider` | Send grouped changes into Lakeflow merge sinks and serve immutable snapshots through Reyden. |
| [Operate](docs/views.md#command-line) | `enzyme explain`, `enzyme refresh`, `enzyme read` | Inspect and refresh a file-backed view across processes. |
