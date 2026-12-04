# Dependencies and toolchains

The [Flox manifest](../.flox/env/manifest.toml) and its lock are the source for
local and CI tools. The lock covers Linux on x86-64 and ARM64 and macOS on
ARM64. Go's directive and Flox pin must agree. The console and Python images
pin their build and runtime images in the [Dockerfile](../Dockerfile).

| Surface | Sources |
| --- | --- |
| Go | [go.mod](../go.mod) and [go.sum](../go.sum) |
| Python | [Core project](../core/py/pyproject.toml), adapter projects, and their uv locks |
| Rust | [Workspace lock](../Cargo.lock) and [SDK manifest](../core/rs/temporaless/Cargo.toml) |
| TypeScript | [Root npm manifest](../package.json) and [lock](../package-lock.json) |
| Console UI | [UI manifest](../cmd/temporaless-console/ui/package.json) and [lock](../cmd/temporaless-console/ui/package-lock.json) |
| Protobuf | [Buf module](../buf.yaml) and [pinned generation plugins](../buf.gen.yaml) |

## Boundaries

- Go uses the [patched OpenDAL binding](../third_party/opendal-go/README.md)
  with Apache's native companion schemes and libffi. GoCDK conditional writes
  belong in the claims adapter. Keep the Temporal SDK in its adapter.
- Python uses OpenDAL for point storage and the locked ConnectRPC runtime for
  generated RPCs. The generator is pinned in the core development project.
  Keep Prefect, Temporal, and the CloudEvents SDK in their own adapter projects.
- The Dagster integration fixture runs a generated RPC across two environments.
  Both use protobuf 7. The Dagster process depends on the application bindings.
  The server process loads Temporaless.
- Rust uses the native OpenDAL crate. The Git workspace packages the SDK
  directly.
- Node 26 is the build and test runtime. The SDK's consumer floor is
  `engines.node` in the root npm manifest. The Go and TypeScript integrations
  pin the same Invariant Protocol Git revision. The version check compares
  lock metadata, and `make audit` asks Go to resolve the full TypeScript
  commit and compares the selected module version.

## Update and verify

1. Change the owning manifest and regenerate its lock. Keep version values in
   the manifests and locks so they stay current as dependencies change.
2. After protobuf changes, run `flox activate -- make generate` to refresh
   bindings and descriptor images together. CI verifies the committed
   descriptors and tests generated consumers. For local release verification,
   set `TEMPORALESS_REQUIRE_BUF_GENERATE=1` to require remote Buf generation.
3. Run `flox activate -- make validate` and `flox activate -- make audit`.
   Maintainers also run `make image-check` for a console image build, smoke
   test, and scan.

One repository `VERSION` and one `vX.Y.Z` Git tag cover every SDK and adapter.
Use `make version-set VERSION=X.Y.Z` to update release metadata together.
Follow the [Makefile contract](../MAKEFILE-CONTRACT.md) for tag guards.
