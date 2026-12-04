# OpenDAL scan queries

`New(operator, point, claims)` builds a `storage.QueryStore` for tests, small
buckets, and offline index rebuilds. Use the
[Temporaless OpenDAL binding](../../../third_party/opendal-go/README.md)
when constructing the operator.

The adapter scans the bucket and verifies protobuf record keys against their
object paths. It provides collection scans without ordered pagination.
Production search and retention use an explicit, rebuildable index behind
`RecordQueryService`.

[Query contract](../../../docs/storage-rpc.md#query-surface)
