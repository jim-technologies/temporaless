# Temporaless

Durable workflow replay for unary protobuf handlers. Go and async Python
execute workflows, TypeScript provides typed clients and projections, and Rust
offers experimental replay.

Persist workflow records in object storage. Reinvoke a run with the same
business IDs to reuse terminal results and continue pending work. Your
application supplies triggers and makes external side effects idempotent.

## Install from Git

Use one Git revision across the SDKs and adapters you install. Replace
`COMMIT_SHA` with a full commit or a release tag. One root `VERSION` applies to
every package in a `vX.Y.Z` release.

**Go**

```sh
go get github.com/jim-technologies/temporaless/core/go/workflow@COMMIT_SHA
```

**Python**

```sh
pip install "temporaless @ git+https://github.com/jim-technologies/temporaless.git@COMMIT_SHA#subdirectory=core/py"
```

**TypeScript**

```sh
npm install --allow-git=all "github:jim-technologies/temporaless#COMMIT_SHA"
```

**Rust**

```toml
[dependencies]
temporaless = { git = "https://github.com/jim-technologies/temporaless.git", rev = "COMMIT_SHA" }
```

The [SDK reference](docs/sdks.md) lists the Python adapter install paths and
the supported capabilities in each language.

## Write a workflow

1. Define unary protobuf request and response types.
2. Wrap the handler with a record store and stable run and activity IDs.
3. Invoke it from your API, queue consumer, or scheduler. Reinvoke the same
   run when a timer or external event makes it ready.

Use the [Go example](examples/go/fetch-prices), the
[Python example](examples/py/fetch_prices.py), or the
[walkthrough](docs/getting-started.md).

## Operate

- [Readiness](docs/readiness.md) describes replay, claims, and recovery.
- [Deployment](docs/deployment.md) covers storage backends and triggers.
- [Console](docs/console.md) covers read-only inspection and run observation.
- [Documentation](docs/README.md) links contracts, SDKs, and operator guides.

## Develop

```sh
flox activate -- make validate
```

CI runs the same gate. Use `make generate` after protobuf changes and
`make audit` for dependency and Git-install checks. See the
[contributor instructions](AGENTS.md) and [Makefile contract](docs/MAKEFILE-CONTRACT.md).

[Apache-2.0](LICENSE)
