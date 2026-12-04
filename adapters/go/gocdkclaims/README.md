# GoCDK create-only claims

Use `NewStore(bucket)` as the claims adapter alongside the authoritative
protobuf record store. GoCDK's `IfNotExist` requests conditional creation.
The adapter supports acquisition, run-scoped listing, and orderly deletion.

Use a driver with native create-if-absent for distributed execution, such as
S3 or GCS. The file driver is a development fixture. Its mutex protects calls
on one adapter instance only. Set
`fileblob.Options{Metadata: fileblob.MetadataDontWrite}` for local use.

Create-only claims remain busy after lease expiry. Recover a stale claim with
an operator procedure or provide a backend and contract that supports
conditional takeover.

[Claims and recovery](../../../docs/claims.md)
