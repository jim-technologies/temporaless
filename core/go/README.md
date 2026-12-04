# Temporaless for Go

The Go SDK runs typed workflow and activity handlers. Use `workflow.Run`
with a record store, caller-owned IDs, and a constructor for the response.
Pass the caller's context through storage and activity calls.

Construct the default store with Temporaless's OpenDAL Go binding and
Apache's filesystem or S3 companion scheme. Claim coordination and atomic
event delivery depend on the selected backend.
[Go example](../../examples/go/fetch-prices) ·
[OpenDAL Go binding](../../third_party/opendal-go/README.md) ·
[Claims](../../docs/claims.md)

Use `connectworkflow.Handle` to mount a generated Connect handler.
Use the read-only console or inspection RPC to follow a run.
[Connect workflow adapter](../../adapters/go/connectworkflow/README.md) ·
[Console](../../docs/console.md)

[Git install](../../README.md#install-from-git) · [SDK reference](../../docs/sdks.md)
