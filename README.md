# Temporaless

Durable workflow replay for unary protobuf handlers. Go and async Python are
the execution runtimes. The TypeScript SDK provides generated clients and
projection helpers. The Rust runtime is experimental.

A workflow records its activity results, timers, events, and claims in object
storage. Reinvoking the same run reuses terminal records and resumes pending
work with the current handler. The application supplies run identities and
triggers. The [readiness reference](docs/readiness.md) describes recovery,
side-effect idempotency, and deployment responsibilities.

## Install from Git

The root `VERSION` sets the version of every package released under `vX.Y.Z`.

Pick one immutable Git commit for every Temporaless package in your project.
Replace `COMMIT_SHA` in the examples. Published releases share a single
repository tag, `vX.Y.Z`.

```sh
go get github.com/jim-technologies/temporaless@COMMIT_SHA
pip install "temporaless @ git+https://github.com/jim-technologies/temporaless.git@COMMIT_SHA#subdirectory=core/py"
npm install --allow-git=all "github:jim-technologies/temporaless#COMMIT_SHA"
```

```toml
[dependencies]
temporaless = { git = "https://github.com/jim-technologies/temporaless.git", rev = "COMMIT_SHA" }
```

The TypeScript install uses npm to build the pinned Git source. Its install
also resolves the pinned Invariant Protocol Git dependency. The Python
[SDK and adapter reference](docs/sdks.md) lists the separately installable
adapter subdirectories.

## Write a workflow

1. Define a unary protobuf request and response. Use the generated types in
   the implementation.
2. Supply the record store and stable business IDs to the workflow wrapper.
   Give each durable activity an ID that stays stable on replay.
3. Invoke the generated method, or call the runtime from a queue consumer or
   cloud function. Have the application invoke the same run when an event or
   timer makes it ready.

Start with the [Go example](examples/go/fetch-prices) or the
[Python example](examples/py/fetch_prices.py). The
[walkthrough](docs/getting-started.md) adds retries, durable sleeps, and
external events. The [application service guide](docs/canonical-workflows.md)
shows how to keep business handlers typed and expose the same protobuf
contract through ConnectRPC and Invariant Protocol.

A workflow is useful when an operation needs replay, such as a refresh,
migration, or approval. Keep ordinary service reads on their direct
application path.

## Guarantees

| Boundary | Behavior |
| --- | --- |
| Replay | Terminal results are reused by run and activity identity. A pending run resumes the current handler. |
| Live concurrency | A caller-provided claim owner and an atomic claim store opt a run into single-flight. Without claims, pending work has at-least-once semantics. |
| Timers | Durable sleep records a wake and returns a typed pending result. The application delivers the next invocation. |
| Events | `SendEvent` / `send_event` requires atomic create support. Identical repeats are accepted and conflicting payloads are refused. |
| External side effects | An application idempotency key or outbox covers the gap between an external write and its stored result. |
| Inspection | Bucket records are authoritative. Optional query indexes and CloudEvents consumers derive views from those records. |

See [claims](docs/claims.md), [scheduling](docs/scheduling.md), and
[deployment](docs/deployment.md) for backend capabilities and operational
details. [Fenced execution](docs/fenced-execution.md) is a reserved contract.
Runtime requests that enable it are refused.

## Repository map

| Path | Responsibility |
| --- | --- |
| [`api/`](api) | Authored protobuf contracts for records, storage, queries, and inspection |
| [`core/`](core) | Workflow replay and consumer-owned ports, generated types, and point storage |
| [`adapters/`](adapters) | ConnectRPC, scheduling, claims, inspection, and external runtimes |
| [`cmd/`](cmd) | Local operator CLI and optional read-only console |
| [`examples/`](examples) | Runnable service and workflow compositions |

Workflow packages are the business layer. Adapters translate at the boundary,
and commands wire the dependencies. Use the [console](docs/console.md) to
inspect stored runs, history, and pending work. Its
[run observation API](docs/console.md#observe-a-run) streams summaries for a
selected run. The
[documentation map](docs/README.md) links production guides, backend contracts,
the SDK matrix, and operator tools.

## Develop

```sh
flox activate -- make help
flox activate -- make validate
flox activate -- make audit
```

`make validate` is the local and CI gate. `make audit` uses networked
dependency sources and verifies Git installs. Use `make generate` after
changing protobuf contracts. See [AGENTS.md](AGENTS.md) for contributor rules
and [MAKEFILE-CONTRACT.md](MAKEFILE-CONTRACT.md) for the release verbs.

[Apache-2.0](LICENSE)
