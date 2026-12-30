# SDKs

| Language | Supported role |
| --- | --- |
| [Go](../core/go/README.md) | Workflow runtime, OpenDAL store, Connect clients and handlers, operator adapters |
| [Async Python](../core/py/README.md) | Workflow runtime, OpenDAL store, Connect clients and handlers, operator adapters |
| [TypeScript](../core/ts/README.md) | Generated protobuf and Connect clients, record and query wrappers, visualization, Invariant projection |
| [Rust](../core/rs/temporaless/README.md) | Experimental workflow and activity replay, OpenDAL point storage, in-process dispatcher |

Use the [Git install commands](../README.md#install-from-git) with the same
revision across the packages you consume.

## Compatibility invariant

Go, Python, and Rust share protobuf state and [flat v2 record paths](storage-rpc.md).
Replay matches the caller-owned key and the full protobuf names of the request
and response. For example, a workflow can record its type as
`workflow:example.v1.FetchRequest->example.v1.FetchResponse`.
Changing input bytes alone still reuses a matching terminal result.

The [Rust interoperability test](../core/rs/temporaless/tests/interop.rs)
checks terminal replay against the shared format. Pending work also needs a
handler and runtime that implement every boundary used by that run.
Rust message types used by the runtime implement `prost::Name`.

## Runtime APIs

| Task | Go | Python | Rust |
| --- | --- | --- | --- |
| Point store | `storage.NewOpenDALStore` | `OpenDALStore` | `OpenDALStore::new` |
| Execute a workflow | `workflow.Run` | `await run(...)` | `workflow::run(...).await` |
| Execute an activity | `workflow.ExecuteActivity` or `workflow.Activity` | `workflow.execute_activity` or `workflow.activity` | `workflow::execute_activity(...).await` |
| Wrap a Connect handler | `connectworkflow.Handle` | `wrap_workflow_method` | Use the Rust runtime API directly |

Construct the Go operator with [Temporaless's OpenDAL binding](../third_party/opendal-go/README.md)
and Apache's companion scheme. Python uses the `opendal` package. Rust uses
the native `opendal` crate.

Go and Python provide durable timers, event waits and polling, activity retry
backoff, claim-aware execution, and the Connect storage and operator adapters.
Backend capabilities govern atomic claims and event delivery. Go's direct
OpenDAL store reports create-once event delivery as unsupported. A capable
remote store can provide it. See [claims](claims.md) and [scheduling](scheduling.md).

Rust covers canonical point records, `_latest` pointers, `_due` timer ledgers,
`if_not_exists` atomic claims and event delivery, workflow/activity replay,
`sleep`, `wait_event`, and a distroless `temporaless-server` binary over
OpenDAL `fs`. Use Go or Python for runtime claim coordination, concurrency
keys, durable activity retry backoff, S3/object-store OpenDAL features, and
full Connect HTTP/JSON serving.

TypeScript exports generated records, store and query wrappers, and visual plan
helpers. Use `@jim-technologies/temporaless/invariant` to serve the descriptor
through Invariant Protocol. See the [TypeScript README](../core/ts/README.md).

## Install Python adapters from Git

Install the core and adapter together at the same revision.

```sh
pip install \
  "temporaless @ git+https://github.com/jim-technologies/temporaless.git@COMMIT_SHA#subdirectory=core/py" \
  "temporaless-connectworkflow @ git+https://github.com/jim-technologies/temporaless.git@COMMIT_SHA#subdirectory=adapters/py/connectworkflow"
```

| Package | Git subdirectory |
| --- | --- |
| `temporaless-cloudevents` | `adapters/py/cloudevents` |
| `temporaless-connectworkflow` | `adapters/py/connectworkflow` |
| `temporaless-indexstore` | `adapters/py/indexstore` |
| `temporaless-prefectcompat` | `adapters/py/prefectcompat` |
| `temporaless-temporalcompat` | `adapters/py/temporalcompat` |

The [Dagster fixture](../adapters/py/dagstercompat/README.md) tests a real
Dagster job calling a generated RPC into a separate Temporaless process.
It is a development-only project.

## Choose an adapter

| Need | Adapter |
| --- | --- |
| Remote point storage or workflow invocation | [Storage RPC](storage-rpc.md) and [Connect handlers](canonical-workflows.md) for Go and Python |
| Create-only claims | [GoCDK claim store](../adapters/go/gocdkclaims/README.md) or a capable Python OpenDAL store |
| Schedule or inspect runs | [Scheduling](scheduling.md) and [operator tools](operator-cli.md) |
| Read-only console | [Go inspection and console](console.md) |
| Publish record changes or build a query index | [Go and Python CloudEvents](cloudevents.md), [Go scan query](../adapters/go/scanquery/README.md), or [Python SQLite index](../adapters/py/indexstore/README.md) |
| Run through an external orchestrator | [Go or Python Temporal](temporal-adapter.md), or [Python Prefect](orchestrator-adapters.md) |

The Python core ships standard-library operational helpers such as scheduling,
dispatch, and inspection. The Go equivalents live under [adapters](../adapters/go/).
They build on the same authored protobuf contract.
