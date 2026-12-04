# Python SQLite query index

`IndexedStore` wraps a Temporaless store with a rebuildable local query
index. The bucket owns the protobuf records. Query results load canonical
records from the wrapped store.

## Where the index lives

- **In memory:** Use `IndexedStore.from_opendal(operator)` for a short-lived
  query or retention task. Rebuild it from the bucket before use. A rebuild
  reads the entire v2 record tree, so size the job for that scan.
- **In a SQLite file:** Set `db_path` for a long-lived process with local
  storage. Writes commit to the bucket first. Out-of-band writes and failed
  SQLite updates require reconciliation.

```python
from temporaless_indexstore import IndexedStore

index = IndexedStore.from_opendal(operator)
try:
    await index.rebuild()
    # Query the rebuilt index or run a qualified retention sweep.
finally:
    await index.close()
```

One rebuild per database stages rows and merges them atomically. A failed
rebuild leaves the previous index visible. If a crashed rebuild leaves a
stale coordinator, confirm it is gone before recreating the derived index.
Offset pagination can shift while the index changes.

Use `await IndexedStore.from_executor(store, executor, operator=operator)`
to supply a SQLite-compatible transaction executor. It is borrowed unless
`owns_executor=True`. Stop in-flight queries and rebuilds before close.
Closing drains accepted SQL transactions. The bucket and borrowed executor
stay open.

[Git install](../../../docs/sdks.md#install-python-adapters-from-git) ·
[Query contract](../../../docs/storage-rpc.md#query-surface) ·
[Production projections](../../../docs/clickhouse-iceberg.md)
