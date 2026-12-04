# Conventions

[AGENTS.md](AGENTS.md) defines the contributor rules. The
[Makefile contract](MAKEFILE-CONTRACT.md) defines the shared verbs. Use this
page to find the corresponding repository checks.

| Concern | Source |
| --- | --- |
| Reproducible tools | [Flox manifest](.flox/env/manifest.toml) and ecosystem locks |
| Core and adapter boundaries | [Architecture](docs/architecture.md) and [validate script](scripts/validate) |
| Protobuf formatting and compatibility | [Buf module](buf.yaml), [generation](buf.gen.yaml), and [breaking check](scripts/check_buf_breaking.py) |
| Cross-language replay | [SDK reference](docs/sdks.md) and its linked interoperability tests |
| Claims and crash recovery | [Claim contract](docs/claims.md) and [recovery guide](docs/hard-cases.md) |
| Git distribution | [Root version](VERSION), [version checks](scripts/check_versions.py), and [release script](scripts/release) |

Run `flox activate -- make validate` for the offline gate. Run
`flox activate -- make audit` for networked dependency and Git-install checks.
Maintainers use `make image-check` for the console image smoke and scan.
