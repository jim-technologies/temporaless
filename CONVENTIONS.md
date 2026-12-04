# Development conventions

Use [AGENTS.md](AGENTS.md) for repository rules and the
[Makefile contract](MAKEFILE-CONTRACT.md) for shared commands.

| Concern | Source of truth |
| --- | --- |
| Toolchain | [Flox manifest](.flox/env/manifest.toml) |
| SDK dependencies | [Dependency policy](docs/dependencies.md) and ecosystem locks |
| Protobuf and compatibility | [Authored schemas](api/temporaless/v1/), [Buf module](buf.yaml), [generation](buf.gen.yaml) |
| Layer boundaries | [Architecture](docs/architecture.md), [validation script](scripts/validate) |
| Git release | [Version marker](VERSION), [version check](scripts/check_versions.py), [release script](scripts/release) |

Run `flox activate -- make validate` before review. Use
`flox activate -- make audit` for supply-chain and Git-install checks.
Maintainers use `make image-check` to build, smoke-test, and scan the console
image before release.
