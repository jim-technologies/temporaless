# Temporaless for Rust

The experimental Rust SDK reads canonical v2 records and runs basic
workflow and activity replay. It also provides an in-process dispatcher.
Install the crate from the repository's Git workspace.
[Git install](../../../README.md#install-from-git)

Use `OpenDALStore` with a native OpenDAL operator. The crate enables the
filesystem service. Messages used for workflow or activity replay implement
`prost::Name` so the stored type identity matches Go and Python.
[Cross-language replay test](tests/interop.rs)

Use Go or Python for claim-aware execution, durable timers and backoff,
event waits, and Connect serving. See the [SDK reference](../../../docs/sdks.md)
before moving pending runs across runtimes.

```sh
flox activate -- make test-rs
```
