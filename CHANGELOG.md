# Changelog

All notable changes to Temporaless are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

The framework is **pre-1.0** — wire-format changes will be called out clearly when they happen, and there's no backwards-compatibility commitment until v1.0.0.

Starting with v0.5.0, Go, Python core, every Python adapter, Rust, and
TypeScript share the repository-root `VERSION` and ship from one plain
`vX.Y.Z` repository tag. Earlier tags remain immutable and predate this
lockstep policy.

## [Unreleased]

## [0.14.0] - 2026-12-30

### Added

- Add qualified automatic CAS-fenced execution and stale-claim takeover across
  Go, Python, Rust, and TypeScript (`FencedStore`, transactional claim fencing,
  and fenced workflow sessions).
- Add OpenDAL S3 backend support and `ConnectStore` client/server parity in
  Rust (`core/rs/temporaless`).
- Enforce `protovalidate` constraints on console configuration.

### Fixed

- Preserve pre-epoch and fractional workflow timestamps across Go, Python, and
  Rust storage backends, and release cancellation test barriers on timeouts.

### Changed

- Update the locked Rust `serde_json` dependency to 1.0.157.
- Remove the Git-history credential scan from the dependency and Git-install
  audit.

## [0.13.0] - 2026-12-04

### Added

- Observe an authorized run through native Connect, gRPC, and MCP
  Streamable HTTP. The observation returns the current summary and checks
  for updates every 3 seconds within a 15-second window.
- Run inspection identifies incomplete pending evidence when record limits
  truncate the response.

### Changed

- Install the Go and TypeScript projections against InvariantProtocol
  v0.18.0. Both consumers resolve to the same Git commit.
- Refresh the framework toolchains and dependencies, including Node.js
  26.14.0 and Go 1.27.4. Rebuild the Python unary bindings for ConnectRPC
  0.13.0.
- Use croniter 7 for Python schedules. Stepped field maxima can fire at
  different times, and the parser rejects some expressions previously
  accepted. Review the [upstream migration notes](https://github.com/pallets-eco/croniter/blob/7.0.0/CHANGELOG.rst#upgrading-to-70)
  before reusing affected expressions.
- Construct the experimental Rust `OpenDALStore` with an OpenDAL 0.59
  `Operator`.
- Use the dashboard record grid for column sizing and full-value tooltips.
- Clarify Git installs, SDK capability boundaries, deployment, and recovery
  guidance.

### Security

- Harden console JWT key selection, key refresh, and loopback browser origins.
- Correct the native OpenDAL result buffers for filesystem and object-store
  listing metadata. Go consumers constructing an operator now import the
  [patched binding in this repository](third_party/opendal-go/README.md) and
  can continue using Apache's filesystem and S3 scheme packages.
- Update gRPC-Go to 1.85.0, Rust `rustix` to 1.1.6, and the console's
  transitive DOMPurify to a patched version. Use the nonroot distroless
  console runtime without its unused OpenSSL libraries.
- Apply Debian OpenSSL and zstd fixes in the Python runtime image and
  remove its unused pip and ensurepip installers.

## [0.12.4] - 2026-11-10

### Fixed

- Fresh Python wheel installations bound ConnectRPC below 0.13 to match the
  generated client's `MethodInfo` ABI. The wheel gate now exercises a real
  ConnectRPC capability handshake from an unseeded consumer environment.

## [0.12.3] - 2026-10-24

### Security

- Refresh the digest-pinned Debian 13 distroless console runtime after the
  actual-image check reported fixed HIGH OpenSSL vulnerabilities.

- Update both locked UI build graphs to `source-map-js` 1.2.2 to address
  GHSA-68fv-2mgg-jv7q without suppressing the dependency audit.

### Added

- Reserve a protobuf execution-fencing contract: run/incarnation/owner/generation
  tokens, conditional acquire/renew/release, bounded typed mutation batches and
  durable operation receipts. Shared Go/Python validation fixtures reject
  cross-run mutations and inconsistent receipt identities.
- This is a disabled foundation: bundled record services report unsupported, the new RPCs
  return UNIMPLEMENTED, and Go/Python/Rust reject the new workflow option before
  accessing records or running user code. Existing stores and record layouts
  retain their semantics. Durable backends, execution sessions, retention and
  timer-repair fencing remain required before any capability can be enabled.
- Experimental Rust struct-literal users must set the new
  `WorkflowOptions.fenced_execution` field to `None`; constructor users are
  unaffected. Exhaustive error matches and custom generated service
  implementations must account for the additive APIs.
- Document the complete mutation audit, future crash/takeover/stale-holder proof
  matrix, migration boundaries and the limit on external provider side effects.

### Changed

- Go builds require 1.27.2, including the digest-pinned console builder.
  The locked HTTP/2 dependency moves to `golang.org/x/net` 0.60.0 to address
  the reachable vulnerabilities reported by the October 9 audit.
- The optional Python SQLite index accepts an injected async transaction executor
  through `IndexedStore.from_executor`. Existing constructors, memory/file
  defaults, per-operation commits, query tokens and derived schema are unchanged.
  Explicit owned/borrowed close and cancellation draining preserve connection
  ownership; failed rebuild cleanup now rolls back its DDL atomically. No remote
  backend, buffering, core SQL dependency or execution fencing is introduced.
- Flox installs Go 1.27.2 directly (`go_1_27`), and the version check now
  requires the Flox Go pin to equal `go.mod`'s `go` directive.
- Toolchain currency: Go 1.27.3 (Flox `go_1_27`, `go.mod`, and the
  digest-pinned console builder), Rust 1.99.0, Python 3.14.8, uv 0.13.1,
  Node.js 24.21.0, buf 1.73.0 and Trivy 0.76.0; every container base image
  (Node, Go, Debian, distroless, Python and uv) is re-pinned to its current
  digest. CI uses the SHA-pinned Flox 2.7.0 installer.
- Dependency currency: Invariant Protocol v0.16.8 (commit `79ead872`) for Go
  and TypeScript, OpenTelemetry-Go 1.47.0, the Temporal SDK 1.50.0,
  gocloud.dev 0.47.0, `golang.org/x/net` 0.61.0 and the current cloud SDKs;
  every Python project relocks (OpenTelemetry API 1.45.1, protovalidate
  2.1.0), and the Prefect adapter targets Prefect 3.9.0, which bounds FastAPI
  below 0.151 (FastAPI 0.162 breaks the Prefect 3.8.6 server); `@bufbuild/protobuf` 2.16.0 and Vitest 5; the console UI moves to
  React 19.3.1, MapLibre GL 6.15.0, Vite 8.3.5 and Vitest 5, and its lock
  takes DOMPurify 3.4.17 (GHSA-cg2g-xh64-v4q7, GHSA-mrv2-3pqr-j5jr,
  GHSA-c6gr-qvv4-5v3f). `google.golang.org/grpc` stays held at 1.83.2 (no
  patched 1.84.x yet).
- Context managers are annotated with `Generator`/`AsyncGenerator`, as ty
  0.0.91 deprecates `Iterator` return annotations on `@contextmanager`.
- The Python core requires `protobuf-py>=0.3,<0.7`: `connectrpc` 0.12.1, the
  newest release, imports `protobuf.wkt` names that `protobuf-py` 0.7.0
  (released 2026-10-22) removed, so a fresh install failed at import time.

### Removed

- The `GOTOOLCHAIN=go1.27.2+auto` Flox variable, which downloaded that
  toolchain at run time on top of a Flox Go 1.26.4 bootstrap, and the
  dependency-document text describing that arrangement.

## [0.12.2] - 2026-09-28

### Fixed

- The Python wheel no longer owns `buf.validate`. It uses the official Buf
  generated Python and typing wheels, pinned by immutable URL and SHA256,
  so installing or removing this version leaves the shared schema intact.
  The generated schema is byte-identical to the previous Temporaless copy;
  protobuf contracts, validation rules and stored records are unchanged.
- The ordinary validation gate installs a clean wheel, exercises real local
  storage and validation, and checks shared schema ownership after uninstall
  and reinstall. It also tests the supported upgrade from the actual 0.12.1
  wheel: uninstall old schema owners before installing the new packages.
- Upgrades from 0.12.1 or earlier require a fresh environment or explicit
  uninstall of all old `buf.validate` owners first. An ordinary in-place pip
  upgrade may delete files belonging to the new shared dependency; the Python
  README documents the migration and repair path.

## [0.12.1] - 2026-09-28

### Added

- `make validate` guards the import direction: it fails when a non-test Go
  package under `core/go` depends on `adapters/` or `cmd/` (`go list -deps`)
  or when `core/py/src` imports a `temporaless_*` adapter package. Both hold
  today; core tests that exercise an adapter are outside the guard.
- `make image-check` (`scripts/image-check`), the maintainer step before
  `make release`. It builds the `console` target from the committed `HEAD`
  (`git archive`) with the OCI labels set from `VERSION` and the commit, runs
  it the way `docs/console.md` deploys it (uid 65532, read-only root
  filesystem, all capabilities dropped, `no-new-privileges`, a 64 MB
  exec-capable tmpfs at `/tmp`, configuration and credentials mounted
  read-only), and requires `-check` to pass without a network, `/healthz`
  and `/readyz` to answer, an authenticated `GetInspectionCapabilities` to
  succeed and an unauthenticated one to get 401, and SIGTERM to exit 0. It
  then scans the image with `trivy image` for fixed HIGH and CRITICAL
  vulnerabilities and fails when Trivy recognised no Go modules in the
  binary or no Debian packages in the base. It needs a Docker daemon, so
  `make validate` and CI never run it. Trivy 0.74.0 joins the Flox manifest
  in its own `trivy` group; its database is cached under
  `~/.cache/temporaless/trivy` (`TRIVY_CACHE_DIR` overrides it).
- `docs/cloudevents.md` shows a CloudEvents publisher that bridges each
  observation to one OpenTelemetry log record (structured CloudEvent JSON as
  the body, the event type as the event name, the CloudEvents attributes
  under the OpenTelemetry semantic-convention keys), in Go and Python; both
  examples were run against the official SDKs.
- `docs/production-checklist.md` asks scale-to-zero fleets to run the cron
  scheduler, timer scanner, and janitor as platform jobs and to leave the
  in-process background helper unconfigured on serving replicas, and states
  how a janitor on a pod uses the bundled index.

### Changed

- `MAKEFILE-CONTRACT.md` carries the fleet-wide `make release` row: after the
  same guards in every public repository (clean tree, `HEAD` pushed to
  `origin/main`, `VERSION` equal to the first changelog heading, tag absent)
  the verb creates and pushes the annotated `v<VERSION>` tag and exits 0; the
  tag is the distribution. A new paragraph states that `run` and `deploy` are
  not part of the contract. `scripts/release` already does exactly this, so
  only the words change; CONVENTIONS.md states it.
- The Makefile is a router, as `MAKEFILE-CONTRACT.md` asks: `fmt`, `test`,
  `build`, `fmt-check`, and the `fmt-<lang>` and `test-<lang>` sub-verbs each
  call one script (`scripts/fmt`, `scripts/test`, `scripts/build`,
  `scripts/gofmt-check`), and the gate calls `scripts/gofmt-check` too. The
  seven Python uv projects and their ruff paths are listed once, in
  `scripts/python-projects`, which `make fmt`, `make test`, `make validate`,
  and `make audit` read; the four copies of that list are gone. `make test-go
  GO_PKGS=...` still narrows the Go packages.
- The `Dockerfile` pins each base image once, as the `NODE_IMAGE`,
  `GO_IMAGE`, `DEBIAN_IMAGE`, `DISTROLESS_IMAGE`, `PYTHON_IMAGE`, and
  `UV_IMAGE` build arguments (same tags and digests; the Python base is no
  longer written twice). Both runtime stages carry the OCI
  `org.opencontainers.image.*` labels (`title`, `description`, `source`,
  `licenses`, `base.name`, and `version`, `revision`, `created` from the
  `IMAGE_VERSION`, `IMAGE_REVISION`, and `IMAGE_CREATED` build arguments).
  The console binary is copied with `--chmod=0555`, and the Python image
  runs as `USER 10001:10001` instead of the named `app` user, which
  Kubernetes' `runAsNonRoot` refuses unless the pod sets `runAsUser`. The
  Docker `HEALTHCHECK` stays.
- `temporaless-indexstore`: `db_path` is optional in `IndexedStore(...)` and
  `IndexedStore.from_opendal(...)` and defaults to `":memory:"`. Without a
  path the index is a working copy in process memory that a job rebuilds
  from the bucket, queries, and closes, writing nothing to local disk; the
  adapter README documents that as the supported posture on pods and
  scale-to-zero jobs, and a file path as the write-through choice for a host
  that owns its disk. Callers that pass a path are unchanged.

### Removed

- The Makefile's `GOFMT` and `GOFLAGS` variables and its inline shell loops.
  `make test-go GOFLAGS=...` still works, because a command-line variable
  reaches the environment and `go` reads `GOFLAGS` from there.
- The CONVENTIONS.md note that the image build, scan, and smoke "left CI"
  with a bare `docker build` as the operator path; `make image-check` is
  that path now.

## [0.12.0] — 2026-09-26

### Added

- `temporaless.v1.RunInspectionService`, a read-only inspection contract in
  `api/temporaless/v1/inspection.proto`: store capabilities, configured
  namespaces, the latest-run workflow directory, runs of one workflow, the
  due-ledger wake view, and `DescribeRun` with history and pending state
  derived from record timestamps (`RunHistoryEvent`, `RunPendingState`) and
  descriptor-rendered payloads. No method writes, repairs, claims, or
  deletes. Go generates into `core/go/gen/temporaless/v1/inspectionv1` with
  gRPC stubs (so `temporalessv1` never links a transport), Python into
  `temporaless.v1.inspection_pb2`/`inspection_connect`, TypeScript into the
  new `./gen/temporaless/v1/inspection` export. See `docs/inspection.md`.
- `adapters/go/inspection` serves `RunInspectionService` directly over
  OpenDAL bucket stores. The workflow directory reads latest-run pointers,
  `ListWorkflowRuns` lists one workflow's run directories (refusing past
  `MaxListedRuns`), `ListScheduledWakes` reads the due ledger and reports
  canonical-timer disagreement, torn entries, and quarantined entries without
  repairing anything, and `DescribeRun` returns bounded, parallel point reads
  with `DeriveHistory`/`DerivePending` and descriptor-set payload rendering
  (well-known and linked types always; opaque bytes otherwise; redaction when
  the caller may not see payloads). Callers are scoped per store and
  namespace through `Options.Access`; page tokens are bound to method, store,
  namespace, and filters. Table-driven tests on `fs` temp dirs cover every
  pending reason and fingerprint the store to prove no call writes.
- `adapters/go/console`, the optional read-only console backend. A
  `TerminalService` facade projects `RunInspectionService` onto the public
  terminal-core dashboard contract (vendored at v0.6.0 under `third_party/`,
  Go bindings in `internal/terminalv1`) with sources for stores, namespaces,
  the workflow directory, runs, scheduled wakes, and a run's summary,
  pending state, derived history, per-boundary table, payloads, and
  DescribeRun JSON, plus the `executions.json` template that renders them.
  Only `Get` and `ListSources` are implemented and projected. Authentication
  is loopback-only, a static bearer from a mounted file, or ES256/RS256 JWTs
  against a JWKS (configurable claims); `ScopedAccess` forces store scope
  from the verified tenant and checks read and payload relations through an
  `Authorizer` such as the bundled OpenFGA HTTP client (cached, fail-closed);
  `MACPageTokens` bind page tokens to method, store, namespace, filters,
  tenant, and expiry. Tests cover the JWT matrix, JWKS rotation, OpenFGA,
  scoping, token replay, the projected method set, and an end-to-end HTTP
  run that proves the store is unchanged.
- `cmd/temporaless-console`, the optional read-only console server. It
  reads a protobuf-defined configuration
  (`adapters/go/console/proto/temporaless/console/v1/config.proto`, YAML or
  JSON, unknown fields rejected, every credential a mounted file), opens
  OpenDAL `fs` or `s3` stores, and serves `RunInspectionService` and the
  dashboard facade over Connect/HTTP and MCP (plus optional native gRPC),
  `/healthz` and `/readyz`, `/ui/config`, and an embedded UI. The UI host in
  `cmd/temporaless-console/ui` renders the executions template with
  terminal-core v0.6.0 (pinned to the vendored contract's commit), keeps a
  bearer token in tab memory only, and follows the light or dark theme.
  `-check` validates the configuration and opens every store. OpenDAL's
  unpacked native libraries are deleted from `TMPDIR` (which must allow
  execution) once the stores are open, so the process writes nothing else. `make build-console` builds the
  UI and the binary; `docker build --target console .` builds a distroless
  image. See `docs/console.md`, which records the S3 service check and a
  measured cold start of about 0.25 s to the first page.
- `temporaless.v1.OpaquePayload` (`type_url`, `value`, `redacted`), the
  stand-in a `DescribeRunResponse` record carries for a payload the server
  cannot render as ProtoJSON or the caller may not see, and
  `console.RegisterPayloadTypes`, which registers a store's
  `payloadDescriptorsFile` types process-wide (refusing, not overwriting, a
  conflicting file or declaration) so the JSON projections render them.

### Changed

- Go protobuf generation follows each file's `go_package` under the module
  root (`module=` instead of `paths=source_relative`); the generated record
  packages are unchanged. `google.golang.org/grpc` is now a direct module
  requirement.
- The TypeScript projection pins `@jim-technologies/invariant-protocol`
  0.16.4 (commit `f5922050`), which moves the lock to
  `@bufbuild/protovalidate` 1.3.0 and `@grpc/grpc-js` 1.14.5, and
  `engines.node` states the `>=24.18.0` floor Invariant Protocol declares.
- The console's pending hints read relative times ("next attempt in 24s",
  "44m late") instead of clock times.
- The console moves to terminal-core v0.6.0 (tag `v0.6.0`, commit
  `5b86bb0e`): the vendored contract, its Go bindings and descriptor set, and
  the UI pin move together, and the UI lock records the new tarball's
  integrity. The DescribeRun JSON panel is the `json` widget over the
  contract's new `DataResponse.json` case (`google.protobuf.Value`), so
  `temporaless.run.json` answers with the whole `DescribeRunResponse` as one
  ProtoJSON document (`SHAPE_JSON`), and its title says that it is raw, with
  keys A–Z, and that unresolved or redacted payloads are `OpaquePayload`. The
  keys are alphabetical at every level because the contract's
  `google.protobuf.Value` objects are `Struct` maps, which have no member
  order and which ProtoJSON writes sorted; the run panels before it (summary,
  pending state, history, per-boundary table, payloads) are the curated
  reading order, and the source description says `DescribeRun` itself
  answers in field order. A facade test pins every source to
  the payload case its declared shape names, and every template widget to a
  source of its shape.
- The console UI host adopts terminal-core v0.6.0's transport and states.
  Every call goes through the product transport (`createProductFetch`): it
  carries an `X-Request-Id`, which the console's access log records, and a
  `traceparent`, and a call with no response after 30 s fails as
  unavailable instead of stalling its panel's polling. Failed panels render
  the typed states (a denied namespace reads "You don't have access", a
  missing run "Not found", each with the server's reason, code, and request
  ID under Details) instead of "Unable to load · HTTP 403". Bearer sign-in
  uses the signed-out state and checks the token with one
  `GetInspectionCapabilities` call before the dashboard opens, so a wrong
  token is refused once instead of with a 401 in every panel; a token the
  console refuses mid-session shows the session-expired state and reopens
  the same selection once a new token is given, and a late 401 for a
  replaced token is ignored. The configuration load shows a typed error with
  Retry. The page renders inside the `.mtc-root` that `DesignSystemProvider`
  draws around the app, with the standard density, tokens v2, and the
  vendored Inter and JetBrains Mono fonts, which the build emits as files,
  so the console's CSP allows fonts from its own origin only
  (`font-src 'self'`). `<html>` and `<body>` carry no terminal-core class,
  so the rem stays 16 px and the density tokens resolve at their designed
  sizes (`--mtc-row-height` 32 px, `--mtc-control-height-md` 28 px); the
  document only follows the theme's color scheme and paints its canvas with
  the app's `--mtc-bg`. Measured on the rendered elements in Chromium at
  1280 and 1440 px, both themes: 13 px page text, 14 px panel titles, 12 px
  list text in 38 px rows, 14 px text in the Pending and per-boundary
  tables' 41 px rows, 33 px selects, 24 px header buttons, and a 28 px token
  field and button at the sign-in gate. Rows and selects are taller than the
  tokens, and status chips and "N shown" counts (10 px) and the run panel's
  "read-only" and "derived history" tags (9 px) are below the 11 px floor of
  the type scale, because terminal-core v0.6.0's record grid, table, and
  select widgets use their own padding and fixed sizes there;
  `docs/console.md` lists them. The raw DescribeRun JSON panel is the wider
  one of its row so its long type URLs fit, and its title reads "raw, keys
  A–Z · OpaquePayload where unresolved or redacted", short enough not to be
  clipped at 1280 px.
- The console's lists (Workflows, Runs, Scheduled wakes) keep one line per
  row at the 16 px rem, as the executions list is designed: times and ids no
  longer wrap or break mid-token ("2026-09-26" over "05:45:34",
  "2026-09-01..2026-09-" over "24"), which had pushed the Workflows rows to
  51 px and three of nine workflows behind the panel's inner scroll. The
  dashboard contract carries no column widths, so the UI host's stylesheet
  sets them for terminal-core's record grids: each column is as wide as its
  widest value (up to 20rem, instead of terminal-core's 9rem minimum) and
  never wraps; the last column, each list's free text, which the server
  orders last, takes the width left over; and a value wider than its column
  ends in an ellipsis, with the whole value as the tooltip the UI host sets
  when the pointer or focus reaches the cell. The Workflows list drops its
  Ordered at column (the Run panel's Timing still shows the run order time)
  and its panel grows to 495 px; the Runs list spans the page, so its six
  columns fit without a sideways scroll; the Run and Pending panels share a
  row; and History spans the page at 460 px, so a failed run's final
  "Workflow failed" event is in view. Measured in Chromium at 1280 and
  1440 px, both themes: no list cell wraps, no list scrolls sideways, and
  nine workflows show without an inner scroll, with the whole Workflows
  panel inside a 1440×900 window; at 1280 px a long failure is clipped and
  carries its tooltip. At 390 px a list scrolls sideways inside its panel,
  and the page does not. A facade test pins each list's column order, and a
  UI test the tooltip.

  Known limitation: panels are not marked stale yet. The template's
  per-panel `staleAfterMs` (three poll intervals) is the input terminal-core
  documents for its stale marker, but terminal-core v0.6.0 drops it when it
  resolves a `source_id` source; the marker appears once the console moves
  to the terminal-core release that carries `staleAfterMs` through
  `resolveSource`.
- The documentation says what ships: core has no UI and depends on none, and
  the optional read-only console projects records (`docs/console.md`,
  `docs/comparisons.md`, the inspector README, the README layout and adapter
  table, the SDK adapter matrix, `AGENTS.md`, and a console section in
  `docs/production-checklist.md`).
- `make build` also builds the console; `make validate` lints and
  format-checks the console configuration schema, type-checks the console UI
  and runs its tests (so does `make test`),
  and `scripts/check_versions.py` requires the UI's terminal-core dependency
  and the vendored contract to come from one commit, locked in the form
  `npm install` writes. `make audit` also audits the console UI lockfile.
- Tests pin guards that had no test failing without them: `ScopedAccess`
  keeping a store from a principal of another workspace even when the
  authorizer allows that principal everything in its own workspace (unit and
  end-to-end over HTTP), and inspection's identity-from-payload checks, where
  an activity, event, or claim record, a latest-run pointer, or a workflow
  record stored under another record's key is rejected (DescribeRun reports
  DataLoss) or skipped and counted by the listings.
- The console UI host has tests (`npm test` in `cmd/temporaless-console/ui`:
  Vitest 4.1.11 with jsdom 30.1.1, both exact dev dependencies). They render
  the app in jsdom with the real dashboard against a fake console passed in
  as the app's `fetch`, and pin that a bearer console stays signed out until
  one `GetInspectionCapabilities` check accepts a token and then sends that
  token on every panel call; that a refused check shows the session-expired
  state after exactly one call; that a mid-session 401 returns to the gate,
  keeps the selection in the URL, and reopens it with a new token; that a
  late 401 for a replaced token is ignored while the same 401 for the current
  token ends the session, which the test checks by the sign-in gate
  replacing the dashboard (terminal-core draws a session-expired state in any
  panel that gets a 401, so that state alone does not show the session
  ended); that loopback access sends no token; and that the configuration
  load retries through the same transport. The UI host moves from
  `main.tsx` into `app.tsx` so the tests can render it; `main.tsx` only
  mounts it.

### Removed

- The console UI host's `mtc-root` class, `data-theme`, and `--mtc-bg` body
  rule on the document root. `.mtc-root` sets its own font size, so on
  `<html>` it made the rem 13 px and shrank every token to 13/16 (9.75 px
  table text, 26 px rows, 22.75 px controls), and terminal-core styles only
  its own root, never `<html>` or `<body>`.
- The console's DescribeRun object-view fallback, which split the response
  into one JSON property per response field because the terminal contract
  had no JSON payload, and the `docs/console.md` paragraph that described it
  and planned the switch. The json widget renders the whole response.
- The console UI's hand-drawn header mark and the gate's own heading and
  muted-text styles, replaced by the terminal-core `workflow` icon and the
  signed-out and session-expired states, and the console's `compact`
  density override (terminal-core's `standard` density is the default).
- The "A UI / dashboard: the S3 / GCS console is the dashboard" entry under
  what Temporaless deliberately does not ship, and the inspector README's
  "does not ship a UI" wording. Core still ships no UI; the optional
  read-only console supersedes both statements.

### Fixed

- `DescribeRun` works over Connect/HTTP JSON and MCP, and in the console's
  DescribeRun JSON panel, for runs whose records hold application-typed
  payloads. The response kept each stored Any, and the projections'
  ProtoJSON encoder resolves Any only through the process registry, so any
  non-well-known payload failed the whole call with `unable to resolve`, even
  with the type in the store's `payloadDescriptorsFile` and even for a
  viewer whose payloads were redacted. Records now keep a stored Any only
  when it marshals with the process-wide types (the console registers each
  store's descriptor set there); every other payload, and every redacted one,
  is a `temporaless.v1.OpaquePayload`, the form `docs/inspection.md`
  documents. Tests call DescribeRun through the real Connect JSON and MCP
  surfaces with a registered type, an unknown type, and a redacted viewer.
  The console still names every payload by the type it was stored as: the
  per-boundary table's event Detail and the payloads panel read it from the
  `RenderedPayload` at the same path (marked "· redacted" for a redacted
  viewer), never from the stand-in, so an unregistered or redacted payload no
  longer shows as `OpaquePayload`. `docs/inspection.md` tells other clients to
  do the same, and the DescribeRun JSON panel says records may carry an
  `OpaquePayload`. Facade tests over Connect cover an unregistered type, a
  Struct, and a payload stored as an `OpaquePayload`, for a payload reader
  and a redacted viewer.
- Inspection keeps the documented per-request read concurrency. Each request
  now resolves its store through a view whose point reads, listings, and raw
  reads share one semaphore of `Limits.Concurrency` slots; before, a
  directory page read its pointers eight at a time and every in-progress
  entry read its run eight at a time again, up to 64 reads at once. The
  quarantined-ledger count now refuses past `MaxListedObjects` like the
  ledger listing, and the `Limits` documentation states which listings each
  bound covers (timers come from the point store's `ListTimers`, and the
  namespace presence probe is unbounded).
- The console shows times in UTC by default everywhere, with a UTC / Local
  switch in the header. Tables and object views used to render datetime
  fields in the browser's zone without saying so, beside UTC history and
  timestamp-shaped run IDs. The facade's timed sources take a `tz` parameter
  (UTC or an IANA zone; `Local` and malformed names are refused), format
  every time server-side, label each time column with its zone ("Started
  (UTC)"), and give event timestamps their offset; the UI host binds the
  template's `tz` source parameters to the viewer's choice rather than making
  it a dashboard context value, so the choice never lands in the page URL and
  a copied link opens in the recipient's own choice. The binary embeds the
  zone database.
- Waiting and outcome states read correctly. Before a store, workflow, or run
  is picked, the runs, pending, history, per-boundary, and wakes panels show
  the server's prompt instead of "No matching records", "No data", or "No
  events", and the runs panel is no longer titled "Runs of" with nothing
  after it. A failed run's summary shows "Failure" instead of listing the
  failure under "Waiting on"; a finished run's pending table says why it is
  empty. Timer durations use the same "4m 30s" form as every other duration.
- The console page background is the terminal-core `--mtc-bg` token in both
  themes: the document root carries the token scope, replacing hard-coded
  colors (the light one did not match the token).
- `package-lock.json` is again exactly what `npm install` writes. npm records
  the GitHub-hosted Invariant Protocol dependency under its canonical
  `git+ssh` source (it still clones the public repository over HTTPS), and
  the version check now requires that form, pinned to the SHA `package.json`
  declares, instead of a hand-edited `git+https` source that the next
  `npm install` rewrote. Two narrow `.public-surface-allow` rules name the
  lockfile field and the check's template.
- `make audit` no longer fails at gitleaks. `.gitleaks.toml` allowlists the
  synthetic high-entropy fixture in `scripts/public-surface-check-test`
  (exact rule, exact assignment, exact file), the same narrow exception
  Invariant Protocol carries, so the scheduled audit reaches the Git-SHA
  installability checks again.
- The `docs/sdks.md` adapter audit lists the `cloudevents`,
  `connectworkflow`, `scanquery`, and `indexstore` adapters, and the
  capability matrix gains a CloudEvents row. The audit no longer claims every
  adapter ships for both Go and Python.

### Known limitations

- The console serves its waiting prompts as data rows, because the
  terminal-core widgets it renders with have no server-driven empty state
  (v0.6.0 still has none). Before a workflow is picked, the runs grid shows
  the prompt in a sortable "Next step" column and counts it ("1 shown"), the
  history panel shows its event filter above a single prompt event, the
  DescribeRun JSON panel shows a one-key `next_step` document, and the
  prompt's type size still differs between the record grid and the table
  widget. The prompts move to the terminal-core v0.7.0 empty-state
  components.

## [0.11.1] — 2026-09-25

### Fixed

- The Python core declares `protobuf>=7.36.2`, the gencode version stamped
  into the `temporaless.v1` and `buf.validate` modules it ships. v0.11.0
  regenerated them with the `protocolbuffers/python` 36.2 plugin but kept the
  7.35.1 floor, so importing `temporaless.v1` on protobuf 7.35.1 through
  7.36.1 raised `VersionError`. A core test now fails whenever the declared
  floor is older than any shipped generated module's gencode stamp.

## [0.11.0] — 2026-09-25

### Added

- Optional CloudEvents storage-server interceptors: `adapters/go/cloudevents`
  (`NewInterceptor`) and the Git-distributed `temporaless-cloudevents` Python
  package (`adapters/py/cloudevents`, `RecordStoreInterceptor`) emit CNCF
  CloudEvents 1.0 carrying deterministic protobuf record keys after successful
  mutating `RecordStoreService` calls. Downstream consumers own logs, query
  indexes, and analytical tables, with Iceberg as the preferred optional
  analytical convention. Publication is best-effort and requires
  reconciliation; the feed is not a durable audit journal.
  `docs/cloudevents.md` is the envelope and delivery contract. The Go module
  gains a direct dependency on `github.com/cloudevents/sdk-go/v2`.
- `docs/readiness.md` consolidates what ships against the application-owned
  responsibilities for serverless resumption, scheduling, side effects, and
  projections, and `docs/README.md` maps the documentation by task.

### Changed

- The single-tick cron deployment examples (`docs/deployment.md`,
  `docs/scheduling.md`, `examples/py/stocks_cron.py`) restore stable
  application-supplied initial anchors before overlaying `LastFiresFromRuns` /
  `last_fires_from_runs`, so a fresh one-shot process bootstraps a schedule
  that has no stored run. Cross-process Go and Python tests cover the recipe.
- Go and TypeScript bindings are regenerated from Protovalidate schema commit
  `511051f7`, matching the refreshed `buf.lock`. No wire-format change.
- Dependency currency: the TypeScript projection pins
  `@jim-technologies/invariant-protocol` 0.16.3 (commit `535d6ca5`) and
  moves to `@bufbuild/protobuf` 2.15 and `@connectrpc/connect` 2.2; Go moves
  to `buf.build/go/protovalidate` 1.4.0 (now on `cel.dev/cel-go`),
  `connectrpc.com/connect` 1.21.0, and `go.temporal.io/sdk` 1.49.0; the
  Python locks move to protobuf 7.36.2, `connectrpc` 0.12.1, and
  `protovalidate` 2.0.0, whose runtime is now `protobuf-py` instead of
  `cel-python` and `google-re2`; the strict adapters exact-pin `temporalio`
  1.33.0 and Prefect 3.8.6, and the Dagster process-boundary proof runs
  Dagster 1.13.24. Buf plugins move in lockstep (`connectrpc/go` 1.21.0,
  `protocolbuffers/python` and `pyi` 36.2, `bufbuild/es` 2.15.0) and every
  binding is regenerated.
- The Python core requires `connectrpc` 0.12.1 or newer: its Connect stubs
  are generated by `protoc-gen-connectrpc` 0.12.1 and import the 0.12 server
  API. Other declared floors are unchanged.
- The Flox manifest aligns with Invariant Protocol: schema 1.12.0, one lock
  for `aarch64-darwin`, `aarch64-linux`, and `x86_64-linux` (Intel macOS
  developers use native toolchains), Python 3.14.6, uv `>=0.11.26`, buf
  1.72.0, and Node 24.20.0, with the Go bootstrap and
  `GOTOOLCHAIN=go1.26.6+auto` unchanged. The production image moves to the
  same uv release the manifest locks. buf 1.72.0 reformats nested option
  literals in `temporaless.proto`, and the checked-in descriptor set is
  rebuilt for the moved source locations; no schema change.
- The CI and audit workflows pin the fleet-standard action releases:
  `actions/checkout` v7.0.1, `flox/install-flox-action` v2.6.0, and
  `actions/cache` v6.1.0, each by commit SHA.

### Fixed

- Go releases the activity claim when the authoritative refresh after claim
  acquisition fails — a transient read error or cancellation — before the
  activity body starts, so another invocation can retry instead of waiting for
  operator recovery. Python already behaved this way; regression coverage
  added for both cases.
- `temporaless_prefectcompat.PrefectActivity` declares its type parameters
  inline so the request is contravariant and the response covariant, which
  `ty` 0.0.84 requires of a protocol; `PrefectActivity[Req, Resp]`
  annotations are unchanged.

### Removed

- The one-shot `temporaless-migrate-v1-to-v2` console script and the
  `temporaless.migrate_v1_to_v2` module, together with the legacy full-bucket
  walk benchmark cases. Buckets still on the v1 layout must migrate with a
  0.10.x release before upgrading.

## [0.10.7] — 2026-08-29

### Added

- Buf lint now also enforces comment documentation on the public API surface
  (`COMMENT_SERVICE`, `COMMENT_RPC`, `COMMENT_MESSAGE`, `COMMENT_FIELD`), and
  every public message and field in `temporaless.v1` carries a doc comment,
  regenerated into the Go and TypeScript bindings. `CONVENTIONS.md` records
  the buf/protobuf conventions audit. No wire-format change.

### Changed

- The public-surface guard is now the shared implementation used by every
  public repository in the organisation: `scripts/public-surface-check` scans
  the content of every tracked file, every tracked path, and the commit
  messages a push would publish, and it self-validates before each scan so it
  cannot pass by having stopped checking. `scripts/public-surface-check-test`
  runs from the same `validate` step. Exceptions are justified one-liners in
  `.public-surface-allow`; the brand-isolation terms this repository denies on
  top of the fleet baseline are in `.public-surface-deny`.
- Git install instructions use HTTPS rather than SSH remotes, which is the
  form that works for every reader of a public repository.
- `docs/architecture.md` describes the ingestion and derivation pipeline shape
  the framework is built for, instead of naming a particular operator's
  workloads. The `stocks-pipeline` and `quant-service` examples are unchanged.
- Dependency currency: the Temporal compatibility adapters test Go's direct
  SDK requirement `go.temporal.io/sdk` 1.48.0 and exact-pin `temporalio`
  1.32.0, the Prefect adapter targets exactly Prefect 3.8.4, the Dagster
  process-boundary proof runs Dagster 1.13.20, and Go moves to
  `buf.build/go/protovalidate` 1.3.0 and `google.golang.org/protobuf` 1.36.12.

## [0.10.6] — 2026-08-18

### Changed

- The repository adopts the jim-technologies open-source Makefile contract
  (`MAKEFILE-CONTRACT.md`). `make validate` is now the one gate verb — it
  replaces both `make check` and `make gate` and delegates to
  `scripts/validate` (renamed from `scripts/check`), exactly what CI runs.
- `make fmt` now rewrites every language in place (Go, protobuf, Python, and
  Rust when installed), and `make test` runs every language suite via the new
  `test-go`, `test-ts`, `test-py`, and `test-rs` sub-verbs.
- The public-surface guard now scans code, top-level docs, and the Makefile
  itself, not just README/docs/examples.
- CI is consolidated onto the Flox-only standard: `ci.yml` is a single job
  whose only command is `flox activate -- make validate`, with every toolchain
  — Node 24 and the Rust 1.97.1 toolchain included — coming from the Flox
  manifest instead of setup actions. `rust-toolchain.toml` is removed in
  favor of the manifest pin.
- The dependency/vulnerability scans, the Git history secret scan, and the
  per-SDK Git-SHA install checks moved from CI-only jobs into `make audit`
  (`scripts/audit`), run weekly by the new secretless `audit.yml` and
  runnable locally at any time.

### Added

- `make build` produces the Go, TypeScript, and Rust artifacts locally.
- `make release` publishes the single root `vX.Y.Z` Git tag and refuses a
  dirty or unpushed tree; CI still never publishes.

### Security

- Go moves to the 1.26.6 security patch (`go.mod` and
  `GOTOOLCHAIN=go1.26.6+auto` together): `make audit`'s govulncheck found four
  reachable Go 1.26.5 standard-library vulnerabilities — including
  GO-2026-6089, GO-2026-6090, and GO-2026-5972 — all fixed in 1.26.6.

### Removed

- Workflows hold zero secrets: the main-branch `BUF_TOKEN` regeneration proof
  left CI. Maintainers prove a trusted BSR regeneration locally with
  `TEMPORALESS_REQUIRE_BUF_GENERATE=1` before releasing schema changes; every
  gate still validates the checked-in descriptor and compiles and tests every
  generated consumer.
- The container image build/scan/smoke CI job was removed with the Flox-only
  consolidation: it needs a Docker daemon, which the Flox manifest cannot
  supply. `docker build` from the repository `Dockerfile` remains the
  operator path.

## [0.10.5] — 2026-08-12

### Added

- A production integration contract now defines ClickHouse as an optional
  low-latency `RecordQueryService` projection and Iceberg as a batched
  analytics/archive projection. It covers source-version ordering, typed
  delete identity, reconciliation, latest-row resolution, pagination epochs,
  authoritative hydration, timer/sweep safety, and per-run archive manifests
  without adding database clients or SQL dependencies to core.
- The local operator CLI now provides `describe-run`, which reads one bounded
  run from the point-store surface and emits a deterministic protobuf-aware
  snapshot of its workflow, activities, timers, events, and inspectable claims.
- A separately locked Dagster 1.13.17 process-boundary proof now executes a
  real Dagster job through a generated, test-only application ConnectRPC
  client under protobuf 6 against a separate protobuf-7 process running the
  real Temporaless `OpenDALStore` and `connectworkflow` wrapper. It proves that
  a duplicate invocation preserves explicit workflow/run IDs, replays the
  persisted response, and executes the workflow body side effect only once.
  Buf descriptor checks keep both generated sides aligned with their one
  application proto.

### Changed

- The Temporal compatibility adapters now test Go's direct SDK requirement
  (`go.temporal.io/sdk` 1.47.0) and exact-pin Python (`temporalio` 1.31.0), with stronger real-SDK
  coverage for caller-owned activity IDs, retries, timeout propagation, task
  queues, and durable sleeps.
- The Prefect compatibility adapter now targets exactly Prefect 3.8.2; its
  flow/task, deployment reload, protobuf envelope, retry, and Temporaless
  replay-composition suites remain compatible without an API workaround.
- Scheduler integration is now documented as three replaceable protobuf
  handoffs: application workflow RPCs for starts/resumes, `DueTimers` for
  durable wakes, and `DeliverEvent` plus re-invocation for external events.
  Queue acknowledgement remains distinct from consuming a durable timer.
- Current documentation and examples no longer prescribe a particular query
  database. Cross-run search and retention use the backend-neutral
  `RecordQueryService`; any rebuildable index may implement it, while the
  bundled SQLite adapter remains an optional reference implementation.
- The audited npm transitive dependency graph is refreshed while preserving
  Git-only Temporaless and Invariant Protocol installation.

### Fixed

- The SQLite reference query index now uses complete identity tie-breakers,
  query-bound opaque page tokens, and authoritative metadata reselection so a
  stale sort field cannot duplicate or omit records within one page.
- SQLite rebuild setup and cleanup are database-wide and owner-scoped. A
  mutation journal preserves concurrent successful updates/deletes, run-level
  tombstones prevent child resurrection after `DeleteRun`, competing rebuild
  coordinators fail closed, cancellation cleans staging state, and cleanup
  failures cannot be reported as successful rebuilds.

## [0.10.4] — 2026-07-31

### Changed

- Invariant Protocol is pinned to its immutable v0.14.0 release commit
  `f924e602582402476f257571852fabb0e1e1cf43`.
- Protobuf validation now caps activity retry policies at 100 attempts and
  workflow concurrency pools at 1,000 slots, preventing unbounded retry,
  allocation, and claim-probe work from one options message. The limits live
  in protobuf `RuntimeDefaults` so every runtime consumes one canonical value.

### Fixed

- Python durable retries now reject policy deadlines that cannot form a valid
  protobuf timestamp before activity execution. An unschedulable dynamic
  `retry_after` discovered after an activity failure is persisted as a terminal
  typed failure instead of leaking `OverflowError` or losing the failed
  attempt.
- Go, Python, and the experimental Rust SDK now validate the complete bounded
  exponential retry schedule before activity execution, so coefficient
  overflow or precision underflow cannot strand an activity in `RETRYING`.
- Go now contains panics from user workflow, activity, result-constructor, and
  fan-out callbacks as typed errors. Workflow and activity body panics persist
  the protobuf-defined failure marker, activity panics are non-retryable,
  replay reconstructs the typed cause, and fan-out drains every sibling before
  returning.
- Background-worker documentation now states the actual at-least-once behavior
  of duplicate operators, and the SDK matrix reports Prefect compatibility as
  Python-only.
- The Go Git-SHA consumer gate keeps Temporaless on its immutable Git source
  while resolving third-party modules through the checksum-verified Go proxy,
  with clean retries instead of depending on every vanity-domain VCS endpoint.

## [0.10.3] — 2026-07-28

### Fixed

- Release tags now use the non-cancelable full gate as their single Go
  authority instead of running an identical standalone `go-check`; branches
  and pull requests retain the fast parallel check without reducing tag
  coverage.

## [0.10.2] — 2026-07-28

### Fixed

- The committed Rust dependency graph advances to `displaydoc` 0.2.7, removing
  the current lock drift from fresh downstream Git consumers.
- The Rust Git-SHA consumer gate now reflects Cargo library semantics:
  compatible registry resolution may advance independently, while Temporaless
  still requires the exact source SHA and version, preserves audited
  third-party Git revisions, and compiles the generated consumer lock.

## [0.10.1] — 2026-07-28

### Changed

- Invariant Protocol is pinned to its immutable v0.13.0 release commit
  `80c1f2cf511a1c3af121763ed5b2b7708eb43a34`.
- Python type checking advances to ty 0.0.64, with compatible lock refreshes
  across the core and adapter environments.

## [0.10.0] — 2026-07-26

### Added

- Go, Python, and TypeScript visual-plan helpers now provide an opt-in,
  fail-closed application validation primitive that resolves every callable
  against an application-supplied protobuf descriptor registry, requires an
  exact operation allowlist, rejects streaming methods, type mismatches, and
  unknown protobuf fields, and verifies the approved deterministic plan digest.
  Protobuf-declared 64-node/128-edge limits and a cheap Python collection
  preflight bound untrusted-plan validation work; the non-portable annotation
  key `__proto__` is rejected across SDKs, including before Protobuf-ES decodes
  raw binary maps. Structural validation remains available for display-only
  plans, and cross-SDK digest fixtures cover Unicode and numeric-looking
  protobuf map keys.

### Documentation

- The visual-workflow guide now separates resource reconciliation from
  workflow replay: Terraform/OpenTofu-style or SQL-migration planners can emit
  concrete protobuf actions for Temporaless without adding generic
  `Get`/`Set`/`Diff`/`Delete` semantics to the core.

### Changed

- The lockstep repository version is now 0.10.0 for every Go, Python,
  TypeScript, and Rust SDK or adapter.
- Invariant Protocol is pinned to its immutable v0.12.0 release commit
  `1af06b2febf321ba19bdff097d88a4a8ad5f8c9d`.
- Direct dependency baselines and locks advance to Prefect 3.8.0, Ruff 0.16.0,
  ty 0.0.63, `ulid` 2.1.2, and Temporal API 1.63.4.
- The Rust lock captures the current compatible downstream graph, including
  `cc` 1.4.0, `either` 1.17.0, and `jiff` 0.2.35.

### Upgrade notes

- Repin every Go, Python, TypeScript, and Rust consumer to the same Temporaless
  v0.10.0 Git tag or its immutable commit SHA.
- Plans approved for execution must pass descriptor-aware validation against
  the application's exact operation allowlist. Structural validation remains
  appropriate only for display-only plans.
- Update plan producers that exceed the new size limits or emit `__proto__`
  annotation keys. TypeScript consumers that decode raw untrusted plan bytes
  should use `decodeWorkflowPlan`; authoritative execution approval remains a
  trusted Go or Python service responsibility.
- This release does not change v2 workflow storage keys or durable workflow,
  activity, timer, event, or claim record layouts.

## [0.9.0] — 2026-07-23

### Added

- `PollOptions` and `TIMER_KIND_POLL` let event and workflow-dependency waits
  opt into a caller-identified durable polling wake. Omitting the options keeps
  the existing storage-only/manual re-invocation model. Poll timers use the
  same compact due ledger and crash-safe acknowledgement protocol as durable
  sleeps, so no coordinator or always-on scheduler is required.
- `DeliverEvent`, event-delivery capabilities, success dispositions, and
  structured failure details provide an atomic create-once signal boundary.
  Identical deterministic protobuf payloads are idempotent, conflicting
  payloads fail closed, and backends without conditional creation report the
  limitation instead of emulating it with check-then-write.
- Python `gather_activities` and Go `AllActivities` provide structured,
  all-settled parallel activity fan-out. They preserve input order, wait for
  every started branch to reach its durable boundary, retain continuation
  semantics, and aggregate multiple terminal failures.
- Go, Python, and TypeScript storage clients now expose the event-delivery
  capability and operation generated from `RecordStoreService`.
- Optional protobuf-native visual workflow support adds `WorkflowPlan`
  node/edge metadata, deterministic cross-SDK plan validation and digests, and
  plan-versus-record projections for Go, Python, and TypeScript dashboards.
  The plan is an approval/topology contract rather than a second execution
  language; existing workflow activities, timers, events, and dependencies
  remain the runtime.

### Changed

- The lockstep repository version is now 0.9.0 for every Go, Python,
  TypeScript, and Rust SDK or adapter.
- Invariant Protocol is pinned to the immutable v0.10.0 release commit
  `44ba977dab0c9f43700b652c3b6b3dce62081fba`. Temporaless projections now use
  Invariant's globally unambiguous `package.Service.Method` identities, and
  the shared Protobuf-ES runtime advances to 2.13.0.
- The experimental Rust gate now uses Rust 1.97.1, the patch release that fixes
  an LLVM miscompilation affecting 1.97.0. Cargo's committed graph was
  refreshed under that exact compiler and is aligned with a clean downstream
  Git-SHA consumer.
- Compatible Go, Python, Rust, and TypeScript dependency locks were refreshed
  to their current patch or minor releases.
- Application-facing `SendEvent` / `send_event` now require an
  `EventDeliveryStore` and use atomic create-once semantics. `PutEvent` /
  `put_event` remain explicit low-level replace operations for storage
  services, migrations, and operator repair.
- Core claim coordination now accepts only the capability its current
  lifecycle RPCs can prove: atomic create-only claims. The CAS enum remains
  reserved on the wire, but adapters that advertise it are rejected until
  fencing and conditional refresh/release operations exist.
- Caller cancellation, deadline expiry, and dependency-store outages are
  workflow continuations: the parent remains `IN_PROGRESS` and can be
  re-invoked instead of recording a misleading terminal business failure.
- Application `code_version` fields and replay gates are removed. An
  `IN_PROGRESS` run resumes with the handler supplied by its current
  invocation, completed activity results remain authoritative, and
  applications create incompatible/versioned behavior with caller-owned
  workflow, run, or activity IDs. Build provenance belongs in annotations,
  logs, or traces rather than durable identity.

### Fixed

- A resolved sleep or poll wake remains scheduled until the invocation commits
  a later durable wake or terminal workflow record. A crash between observing
  the condition and committing its successor therefore cannot consume the
  run's only redelivery path.
- Poll validation rejects protobuf durations that cannot round-trip exactly
  through Go's `time.Duration` or Python's `timedelta`, preventing overflow,
  saturation, and sub-microsecond busy loops. Persisted poll records are
  checked for complete identity, kind, interval, timestamps, and lifecycle
  state before they can be reused or resolved.
- Event delivery and consumption reject incomplete records, mismatched remote
  error details, unknown capabilities or dispositions, typed-nil payloads, and
  corrupt existing delivery state. Remote corruption is preserved as
  `DATA_LOSS` rather than being mistaken for an ordinary conflict.
- Workflow-dependency helpers validate keys, poll options, and protobuf result
  factories before storage I/O, and preserve storage outages as retryable
  infrastructure continuations. Completed upstream records with missing or
  malformed results are now classified as storage corruption, while a valid
  result of the wrong protobuf type is a workflow conflict.
- Protobuf generation now has one reproducible `scripts/generate` command that
  refreshes every generated SDK plus the checked-in descriptor consumed by
  Invariant Protocol.
- The Rust Git-SHA install gate and committed `Cargo.lock` now resolve the same
  third-party graph.

### Upgrade notes

- Repin every Go, Python, TypeScript, and Rust consumer to the same Temporaless
  v0.9.0 Git tag or, for production, its immutable commit SHA. Temporaless
  packages remain Git-only and continue to share one release version.
- Remove `code_version` / `CodeVersion` from workflow options and record
  construction. The deleted protobuf field names and numbers are reserved;
  v0.8 binary records remain readable because their old scalar fields decode
  as unknown data. This is nevertheless an application API and protobuf-JSON
  breaking change. Quiesce v0.8 workers, deploy v0.9 across all languages as
  one cutover, and do not roll an old worker back after v0.9 has written
  records.
- Existing `IN_PROGRESS` runs may combine stored activity results with current
  handler code and the current invocation's input. Preserve boundary/input
  meaning for compatible deploys; use a fresh caller-owned ID or the quiesced
  child-first reset procedure for incompatible reprocessing.
- Go callers must pass a final `*PollOptions` argument to `WaitEvent` and
  `dependencies.WaitForWorkflow`; pass `nil` to preserve manual
  re-invocation. Python exposes the equivalent optional `poll_options`
  keyword.
- Implementers of generated `RecordStoreService` servers must add
  `DeliverEvent` and return `event_delivery_capability` from
  `GetStoreCapabilities`. Custom local stores used by application-facing event
  delivery must implement the corresponding optional `EventDeliveryStore`
  seam.
- Python OpenDAL backends advertise event delivery only when the binding
  reports native `if_not_exists` writes. Go OpenDAL does not currently expose
  that conditional-write primitive, so direct Go `SendEvent` fails as
  unsupported; use a `ConnectStore` backed by a genuinely conditional service
  or a narrow backend-specific adapter.
- Existing v2 storage keys and well-formed workflow, activity, timer, event,
  and claim records remain readable. Event records consumed as deliveries must
  now contain both `payload` and a valid `received_at`. An idempotent retry
  against a pre-v0.9 map-bearing event can conflict if its previously stored
  `Any` bytes were not canonical; quiesce the run and redeliver or repair that
  event explicitly rather than replacing it concurrently.
- Invariant Protocol tool allowlists and selectors must use fully qualified
  `package.Service.Method` identities.
- Adapters that previously advertised `CAS_CLAIMS` must report
  `CREATE_ONLY_CLAIMS` only when they truly provide atomic create-if-absent,
  or `NO_CLAIMS` otherwise.

## [0.8.2] — 2026-07-17

### Added

- TypeScript integration coverage now executes generated Temporaless service
  implementations through the real Invariant Protocol CLI and MCP stdio
  projections, including MCP initialization, filtered tool discovery, and a
  protobuf request/response call.
- Cross-language Rust tests now inspect Rust-authored workflow and activity
  records and reject replay records whose protobuf `Any` type URL does not
  match the declared response message.
- Dispatcher lifecycle coverage now exercises repeated and concurrent
  shutdown, external producer flush failures, and submissions already active
  when shutdown begins.

### Changed

- The lockstep repository version is now 0.8.2.
- Invariant Protocol is pinned to the immutable v0.8.3 commit
  `e1fb753ae72b0eb33f9de00fe319a1a2ab55dffd`. Its main and annotated-tag
  release gates are green, and Temporaless now inherits its stricter
  descriptor validation, cross-runtime hardening, and deterministic outbound
  deadline ownership.
- Active operator documentation now describes `cmd/temporaless` as the
  deliberately local-filesystem CLI it is; production cloud operation remains
  behind authenticated RecordStore/RecordQuery clients or generated remote
  tooling.

### Fixed

- Rust now writes canonical protobuf `Any` URLs using the descriptor full name
  and validates stored result URLs before workflow or activity replay. Records
  authored in Rust are therefore consumable by Go and Python without a
  shortened Rust-only message name.
- Go, Python, and Rust dispatch shutdown now closes an external queue exactly
  once so buffered sends and producer resources are not abandoned. Repeated or
  concurrent shutdown shares one finalization path, and queue-close failures
  cannot bypass handler draining. All three SDKs account for producer
  submissions admitted before shutdown and report sends that remain blocked
  after queue close.
- Go dispatcher shutdown is genuinely idempotent; repeated calls no longer
  risk closing the tracker stop channel twice.

### Upgrade notes

- Every Go, Python, Rust, and TypeScript Temporaless consumer must repin to the
  new repository tag or commit; all SDKs and adapters continue to share one
  release version.
- Custom dispatcher queues should expect `Close` / `close` to be invoked once
  during shutdown and must make overlap with an already-admitted producer send
  safe. Go queues must honor the shutdown context and release blocked `Submit`
  calls; Python and Rust queue close is bounded by `drain_timeout`, and their
  close implementations must be cancellation-safe.
- Experimental Rust records authored by v0.8.1 or earlier used shortened
  `Any.type_url` values. v0.8.2 fails closed when replaying those noncanonical
  results; drain/export them with the old SDK or reset and recompute the
  affected Rust-authored workflow/activity record. Go/Python-authored records
  already used canonical URLs.
- There is no protobuf schema, storage-key, or first-class Go/Python workflow
  API migration in this release.

## [0.8.1] — 2026-07-17

### Added

- TypeScript integration coverage now sends a real `GetWorkflow` request
  through Invariant Protocol's HTTP projection into a generated ConnectRPC
  `RecordStoreService` over TCP.
- Rust Git-install CI now creates an independent downstream crate, resolves
  Temporaless from the exact repository commit, compiles a public SDK use, and
  verifies the resolved Temporaless version, source SHA, and third-party lock
  identities.

### Changed

- The lockstep repository version is now 0.8.1.
- The experimental Rust SDK pins the official OpenDAL v0.58.0 release commit
  by full HTTPS Git SHA. This preserves the existing 0.58 API and audited
  dependency graph without relying on its yanked crates.io artifact.
- Release checks enforce the OpenDAL repository, full commit SHA, minimal
  filesystem feature set, lockfile sources, and an empty `Unreleased` section
  for tags.
- Invariant Protocol remains pinned to immutable public v0.8.1 commit
  `973990f2a0dd3d70262497389da3c9a042b20aeb`; unreleased upstream work is
  intentionally deferred to a later Temporaless patch.

### Fixed

- The TypeScript Invariant server wrapper now rejects simultaneous
  `descriptorPath` and `descriptorBytes` inputs instead of silently choosing
  one, and treats a supplied empty path as an explicit invalid path.
- Python Temporal compatibility tests no longer turn embedded Temporal server
  startup failures into local skips; engine-backed retry, timeout, sleep, and
  portability coverage now fails closed.
- Fresh Rust Git consumers no longer fail dependency resolution because of
  OpenDAL's yanked registry artifact.
- Active documentation now distinguishes Temporaless's framework-specific
  Invariant helpers from Invariant Protocol's generic application-descriptor
  projection.

### Upgrade notes

- Every Go, Python, Rust, and TypeScript Temporaless consumer must repin to the
  new repository tag or commit; all SDKs and adapters continue to share one
  release version.
- TypeScript callers must provide at most one of `descriptorPath` and
  `descriptorBytes` when constructing the Temporaless Invariant server.
- Rust consumer lockfiles will record OpenDAL's immutable Git release source
  instead of its yanked registry artifact; no OpenDAL API migration is
  required.
- There is no core protobuf schema, storage-key, stored-record, or workflow API
  migration in this release. The checked-in descriptor changed only because a
  source comment was corrected.

## [0.8.0] — 2026-07-17

### Added

- Canonical-workflow guidance now shows how an application-generated unary
  protobuf service method becomes a durable Temporaless workflow through the
  existing ConnectRPC wrappers, and how Invariant Protocol projects that same
  application descriptor into tools without introducing a second workflow
  schema or registry.
- Prefect deployment, schedule, event-trigger, async-dispatch, and
  fresh-process entrypoint coverage now proves that deployment models retain
  a concrete request as deterministic protobuf binary and reload the declared
  protobuf response boundary.
- Integration tests now execute a wrapped Python workflow through a generated
  ConnectRPC ASGI service and register both Go wrapper values with Temporal's
  real SDK test environment.

### Changed

- The lockstep repository version is now 0.8.0.
- Invariant Protocol is pinned to the immutable v0.8.1 release commit. The
  generated-service registration, Connect HTTP, MCP, CLI, and tool-catalog
  APIs used by Temporaless remain compatible.
- Orchestrator documentation now defines the shipped Temporal and Prefect
  adapters as outbound adapters for Temporaless-shaped handlers. Arbitrary
  framework-native workflows do not become Temporaless workflows through an
  import substitution.
- Dagster integration is explicitly process-isolated through the canonical
  application ConnectRPC service while Dagster 1.13.14 requires protobuf
  below version 7.

### Fixed

- Prefect deployments no longer persist protobuf inputs as display
  placeholders. The adapter validates a versioned, typed, JSON-safe envelope,
  decodes only the declared request message, preserves Prefect's sync/async
  deployment APIs, and keeps worker entrypoints importable.
- The Python getting-started guide now mounts the generated application
  service rather than incorrectly mounting Temporaless's framework
  `RecordStoreService` ASGI application as the application workflow service.
- Temporal and Prefect compatibility claims now distinguish reusable unary
  protobuf activity/business bodies from orchestration code that still needs
  a small runtime-specific rewrite.

### Upgrade notes

- Every Go, Python, Rust, and TypeScript Temporaless consumer must repin to the
  new repository tag or commit; all SDKs and adapters continue to share one
  release version.
- Prefect workflow and activity handlers must declare exactly one concrete
  protobuf request annotation and one concrete protobuf response annotation.
  Deployment callers that bypass the wrapped flow and call
  `run_deployment` directly must first use the wrapped flow's
  `serialize_parameters` method.
- There is no core protobuf schema, storage-key, or stored-record migration in
  this release.

## [0.7.3] — 2026-07-16

### Changed

- The lockstep repository version is now 0.7.3.
- Invariant Protocol is pinned to the immutable v0.8.0 commit. Its server,
  projection, registration, MCP, CLI, HTTP, and tool-catalog APIs used by
  Temporaless remain compatible; the reported Invariant server version is now
  0.8.0.

### Fixed

- Git-source CI now runs Python, Go, Rust, and npm installation checks on
  isolated runners so their large tool and dependency caches cannot exhaust a
  shared ephemeral disk or prevent later SDK checks from running.
- The Rust Git-source job checks out the exact immutable commit from the local
  bare origin and compiles every target against the repository's committed
  lockfile. This preserves the Git distribution boundary without introducing
  a fresh, externally mutable registry resolution into the release gate.

### Upgrade notes

- There are no Temporaless runtime, protobuf, storage, or SDK API changes from
  v0.7.2. Git consumers only need to repin Temporaless.
- Invariant Protocol's separate data-schema bundle format moved from IR and
  mapping version 1 to version 2. Temporaless neither consumes nor re-exports
  those data-schema APIs, so this does not require a Temporaless migration.

## [0.7.2] — 2026-07-16

### Changed

- The lockstep repository version is now 0.7.2.

### Fixed

- Git-SHA installation CI retries the Rust clean-consumer check from a fresh
  consumer directory after bounded registry or transport failures. The exact
  Temporaless commit remains immutable, and deterministic compile failures
  still fail after three attempts.

### Upgrade notes

- There are no runtime, protobuf, storage, or SDK API changes from v0.7.1.
  Git consumers only need to repin Temporaless.

## [0.7.1] — 2026-07-16

### Changed

- The lockstep repository version is now 0.7.1.
- Invariant Protocol is pinned to the immutable v0.7.1 commit. Temporaless now
  inherits its stricter MCP validation, absolute Connect deadlines and
  disconnect cancellation, bounded responses, preserved rich errors and
  metadata, and corrected remote-service reflection. The server, projection,
  registration, and tool-catalog APIs used by Temporaless remain compatible.

### Upgrade notes

- There are no Temporaless protobuf, storage, Go, Python, or runtime API
  migrations in this patch. Git consumers only need to repin Temporaless.
- TypeScript callers constructing the re-exported `JsonRpcRequest` must omit
  `id` for notifications instead of setting it to `null`, matching strict MCP
  JSON-RPC request semantics.
- `includeOperatorMethods` filters MCP, CLI, HTTP/Connect, and tool-catalog
  projections; it is not native-gRPC authorization. Secure any native gRPC
  server separately with per-RPC authorization.

## [0.7.0] — 2026-07-16

### Added

- CI now runs weekly Go, Python, npm, Rust, secret-history, and production
  container vulnerability checks. The repository also publishes a confidential
  vulnerability-reporting policy in `SECURITY.md`.
- The Go background timer scanner accepts an explicit namespace partition.
  Empty still means the all-namespace operator scope.
- Production container CI now proves the server becomes healthy with a
  read-only root filesystem, no Linux capabilities, `no-new-privileges`, and
  only explicit writable tmpfs mounts.

### Changed

- The lockstep repository version is now 0.7.0.
- The Invariant Protocol projection is read-only by default. Record mutation,
  claim coordination, timer repair, retention sweeps, and deletes require the
  explicit `includeOperatorMethods: true` opt-in and an operator-authorized
  boundary.
- Python `OpenDALStore` validates the backend's required point-operation
  capabilities at construction and advertises create-only claims only when the
  operator reports atomic `write_with_if_not_exists` support.
- Python cron catch-up generates and dispatches one fire at a time instead of
  materializing an unbounded in-memory plan after a long outage.
- The production image keeps application code and its virtual environment
  root-owned while continuing to run as UID 10001.
- Git-only Python installation CI now exercises ordinary `pip` against one
  immutable repository commit for the core and every adapter.
- Python and npm packages now carry complete license, repository, homepage,
  and issue metadata; the Rust lockfile uses Tokio 1.52.4.
- The transitional operator CLI now accurately advertises its bundled
  filesystem-only backend. Cloud operation belongs behind authenticated
  RecordStoreService / RecordQueryService clients.
- Production documentation now makes the unpaginated point-store scan boundary
  explicit: bound runs and namespace timer partitions, and use an indexed or
  external scheduler for very large backlogs.

### Fixed

- Go workflow and activity bodies that return a nil protobuf result now
  persist a terminal failure, release claims, and replay that failure instead
  of leaving an unrecorded ambiguous execution.
- Go and Python due-timer scans now surface a corrupt parent workflow as typed
  storage corruption rather than silently dropping a wake.
- Workflow annotations written before a timer, event, claim, dependency, or
  infrastructure continuation boundary now survive replay in Go and Python.
- Python production RPC logs now include the exact Connect procedure on
  successful, Connect-error, and unhandled-error outcomes.
- Go timer discovery now preserves the caller's namespace instead of always
  scanning every namespace.
- Operator JSONL exports write through a mode-`0600` temporary file and
  atomically replace the destination, avoiding symlink/hardlink clobbering and
  surfacing final sync/close failures.
- The Buf registry token is exposed only to trusted main-branch protobuf
  regeneration and is stripped from local generator subprocesses.

### Upgrade notes

- Go callers of `timerscanner.DueTimers` must pass the namespace as the fourth
  argument. Use `""` only for an intentional all-namespace operator scan.
- Invariant consumers that intentionally need mutation or retention methods
  must set `includeOperatorMethods: true` and protect that facade with
  operator-scoped authentication and per-RPC authorization.
- Python OpenDAL backends without atomic create-if-absent now report
  `CLAIM_CAPABILITY_NO_CLAIMS`; deployments that require single-flight claims
  must select a capable object backend or provide a dedicated claim adapter.

## [0.6.0] — 2026-07-16

### Added

- The TypeScript Invariant Protocol facade can now register generated
  `RecordStoreService` and `RecordQueryService` implementations directly,
  while retaining descriptor-backed Connect HTTP proxy support.

### Changed

- The lockstep development version is now 0.6.0.
- Invariant Protocol is pinned to the immutable v0.7.0 commit. The TypeScript
  facade now exposes the unified Connect `Interceptor`, `serveMcpStdio`, and
  the public MCP types. The removed upstream-internal `mcpDispatch` export and
  the old split unary/stream interceptor aliases are no longer exported;
  Invariant error codes now use the upstream `canceled` spelling.
- Go now declares 1.26.5 and selects that patched release through Go's
  checksum-verified toolchain mechanism while retaining Flox's portable
  1.26.4 bootstrap. gRPC and Genproto were promoted to their current patches.
- Python ConnectRPC was promoted to 0.11.1, every Python distribution is
  explicitly marked private/Git-only, and adapter wheels now carry `py.typed`.
- npm 12 Git installation examples now explicitly opt in to Git dependencies,
  which is required for both Temporaless and its immutable Invariant Protocol
  dependency.

### Fixed

- Go cron dispatch no longer runs while holding the scheduler state mutex, so
  callbacks can safely inspect, snapshot, seed, or restore scheduler state.
- Python treats malformed stored protobuf bytes as permanent record corruption
  rather than a transient workflow infrastructure outage.
- Python validates workflow and activity response messages against their
  declared protobuf result type before persisting completion; invalid activity
  results fail terminally instead of entering retry loops or poisoning replay.
- Python Connect-backed and cached timer listings reject records whose status
  does not match the requested filter.
- Activity-ID documentation now matches runtime semantics: the caller-owned ID
  is the de-duplication contract, even when a later invocation supplies
  different input bytes.
- Release validation now proves that the Invariant dependency, npm lock, and
  install-script allowlist use one full immutable Git SHA, and that Flox
  selects the Go patch declared by `go.mod`.

### Upgrade notes

- A latest-run pointer originally written before v0.5 has no
  `run_order_time` and is rejected by current storage validation. Before
  upgrading such a bucket, quiesce workflow writers and scanners, preserve an
  inventory of the referenced canonical workflow records, remove the affected
  derived `temporaless/v2/{namespace}/_latest/{workflow_id}.binpb` objects, and
  rebuild each pointer by re-putting the intended latest `WorkflowRecord`
  through the upgraded store. If losing scheduler seed memory is acceptable,
  the next new workflow run can recreate the pointer instead.
- `run_order_time` is part of workflow replay identity once supplied. Existing
  records that lack it must continue replaying without it, use a new run ID, or
  be migrated while quiesced from application-owned schedule metadata before
  upgraded callers begin supplying the field. Temporaless does not infer
  ordering from opaque run IDs.

## [0.5.0] — 2026-07-15

### Added

- Durable activity backoff now uses caller-supplied `retry_timer_id` values in
  both SDKs. Timer-first publication, reciprocal activity ownership, replay
  repair, and scanner redelivery keep long retries wakeable without retaining
  a worker process.
- Batch processing needs no separate checkpoint service: each stable
  `activity_id` is an independently replayable protobuf checkpoint, and
  operator reset helpers can re-run failed partitions while completed records
  remain reusable.
- Activity records now persist the normalized effective `RetryPolicy`, letting
  resumed `RETRYING` activities reject policy drift and reconstruct the same
  ordinal backoff schedule in Go and Python.
- Go bucket storage now uses the flat v2 record layout and compact due-timer
  ledger, with non-destructive malformed-entry quarantine, authoritative stale
  filtering, and all-namespace timer discovery.
- Workflow storage/coordination outages now return typed infrastructure errors
  and leave parent workflows `IN_PROGRESS`; ambiguous durable-sleep writes are
  authoritatively reread so a committed timer remains wakeable.

### Changed

- Release versioning is now lockstep across every SDK and adapter. A root
  `VERSION`, exact internal Python requirements, one-command synchronizer, and
  CI drift/tag checks replace independently managed package versions. The
  existing v0.4.0 tag remains historical; v0.5.0 is the first unified line.
- Temporaless-owned packages are now explicitly Git-only distributions. npm
  and Cargo registry publication are disabled, and repository policy excludes
  PyPI, npm, crates.io, and other language registries as release channels.
- Workflow, run, activity, retry-timer, and claim-owner identities are now
  consistently application-supplied. Runtime function-name inference and
  retry-timer ID derivation were removed.
- Latest-run ordering uses the caller's protobuf `run_order_time`, with
  lifecycle timestamps as fallback; runtime code no longer parses opaque run
  IDs.
- Go core bucket storage is now strictly point/run-scoped. Cross-run workflow
  and activity listing plus exact retention use the explicit `QueryStore`
  boundary; `adapters/go/scanquery` provides an offline/development fallback.
- Due activity-retry timers remain `SCHEDULED` while a resumed attempt is
  ambiguous. Due workflow sleeps likewise remain redeliverable until a later
  scheduled wake or terminal workflow record is durable.
- Go and the experimental Rust crate are mandatory repository/CI gates. Rust
  remains non-first-class at the product API level.
- ConnectRPC workflow-trigger wrappers now live in explicit Go/Python boundary
  adapters; core workflow replay no longer imports ConnectRPC. Prefect and
  Temporal Python wrappers likewise accept one typed options object per
  boundary instead of boundary-specific keywords or free-form decorator
  keyword arguments.
- Python now requires 3.14, Node-based development uses the Node 24 LTS line,
  Go uses the newest Flox-catalog 1.26 patch available on every supported
  platform, and the experimental Rust crate uses edition 2024 on Rust 1.97.
- Direct Go, Python, Rust, TypeScript, Buf, and container dependencies were
  promoted to their current stable ceilings. Invariant Protocol is pinned to
  the immutable v0.6.1 commit; CI actions and Python/uv container bases are
  digest/commit pinned.
- Point-store RPCs now require their embedded protobuf key/record messages;
  timer queries require `now`, and retention sweeps require a positive
  `max_age`. Invalid requests fail before storage is touched.

### Fixed

- Python timer-ledger scans now fail loudly after non-destructively quarantining
  a corrupt discovery entry, and canonical timer repair/delete failures reach
  the scheduler instead of being logged as successful empty ticks.
- Cancellation after a successful activity-claim create but before activity
  body entry now releases that unambiguous claim; post-entry cancellation still
  retains the claim until operator recovery when no durable outcome exists.
- Activity claim acquisition now refreshes both activity and retry-timer state
  authoritatively before execution, closing a cache/claim race that could run
  an attempt before its prepared durable backoff elapsed.
- Replay rejects malformed `RETRYING`, terminal-failure, and durable-sleep
  records instead of executing through inconsistent state. Go and Python now
  persist the same retry-timer identity on short and durable backoffs.
- Timer transitions now publish one deterministic due-ledger object containing
  the full prepared `TimerRecord` before the canonical point. Reads overlay an
  interrupted write exactly; scanners repair missing, stale, or corrupt points
  and wait for a later exact scan before dispatch; deletes use durable canceled
  tombstones.
- Clean CI installs now explicitly allow the root package's SHA-pinned Git
  dependency, build it over HTTPS with `npm ci`, and deny unneeded transitive
  install scripts.
- Durable retry resume no longer compounds an earlier vendor `Retry-After`
  into later exponential intervals, and maximum-interval caps are preserved
  across process boundaries.
- Timer-ledger discovery validates payload ownership instead of deriving
  identity from object paths. Corrupt/misplaced entries are copied to a
  deterministic quarantine path while source entries remain intact; stale
  entries are filtered without racing concurrent timer writers.
- OpenDAL and Connect-backed point reads now reject protobufs whose record
  schema or embedded key does not match the requested object location. Run
  prefetch/list paths enforce the same boundary, and latest-run pointers are
  returned only while their referenced workflow still exists and matches.
  Transient pointer-metadata lag between authoritative and derived writes is
  treated as not-found rather than corrupt data.
- The optional Python SQLite timer index now falls back to the authoritative
  bucket ledger after write/query failures and self-repairs missing rows, so
  an index outage cannot make a durable timer permanently invisible.
- SQLite index locks, transactions, and close operations now run off the async
  event loop; a blocked database operation no longer stalls unrelated async
  workflow work.
- ConnectRPC 0.11 now uses async-only stubs generated with its explicit
  Google-protobuf compatibility codecs. Remote workflow/query calls and direct
  generated clients no longer fall through to the new `protobuf-py` default.
- Query results now reread authoritative records, repair or prune stale index
  rows, and continue pagination until the requested page is full. Rebuilds
  reject misplaced records whose protobuf identity disagrees with the object
  path.
- The production ConnectStore examples fail closed without an auth token and
  explicit storage configuration, and no longer advertise an inert
  timer/cron loop as an operator.
- Production HTTP examples authenticate before consuming RPC bodies, bound
  encoded and decoded request sizes, reject implicit ephemeral storage, and
  document ingress requirements for slow uploads and compressed payloads. Go
  also sets finite header/read/write/idle timeouts.
- The Python production example now rejects in-memory storage unconditionally;
  its explicit unsafe acknowledgement applies only to the one-node filesystem
  development backend.

### Upgrade notes

- Quiesce active v0.4 runs before upgrading. A v0.4 `RETRYING` activity does
  not contain the persisted effective retry policy or caller-supplied retry
  timer identity now required to resume safely. Let it finish, or delete/reset
  its activity and paired retry-timer records before resetting the parent
  workflow record; completed activity checkpoints remain reusable.
- Regenerate clients from the updated v1 schema. Callers of `Sweep` and
  `DueTimers` must populate the newly required time/duration messages.
- The v0.4 time-partitioned due-ledger shape is not read by the new scanner.
  Before switching scanners, quiesce timer writers and re-save every live
  canonical `SCHEDULED` timer through the upgraded `PutTimer` / `put_timer`
  API (using application run inventory or a rebuilt optional query index).
  Verify the deterministic
  `temporaless/v2/{namespace}/_due/{workflow_id}/{run_id}/{timer_id}.binpb`
  objects exist, then remove the superseded time-partitioned v0.4 entries while
  writers/scanners remain quiesced and deploy the new scanner. Otherwise those
  legacy shapes are retained and quarantined as invalid on each scan. This
  preserves each original `fire_at`; do not recreate timers from duration at
  upgrade time.

## [0.4.0] — 2026-07-12

### Added

- **Storage-backed workflow single-flight** — a caller-provided
  `WorkflowOptions.claim_owner_id` now serializes live invocations of the same
  workflow run with an atomic `workflow:execution` claim. Terminal records
  still replay immediately, while overlapping live calls receive a typed busy
  error (`ALREADY_EXISTS` over ConnectRPC).
- **Activity execution claims** — missing and due-retry activities use
  deterministic `activity:{activity_id}` claims and release them only after a
  durable terminal or retry boundary. Ambiguous execution/storage outcomes
  retain the claim for verified operator recovery.
- **Claim-capability enforcement and bounded claim listing** — requested
  coordination now fails explicitly when the store lacks create-if-absent
  support. `RecordStoreService.ListClaims` and `ClaimRunStore` let `DeleteRun`
  and retention sweeps clean claims from local, remote, or separately
  configured claim backends.
- **`scheduler_runner.run` (Python)** — the optional *serverful* half of
  scheduling. The `cronscheduler.Scheduler` is serverless on its own (a
  stateless `tick(now)` driven by any external clock); this is a thin resident
  loop that ticks it on a fixed interval until a `stop` event is set, for
  callers who want one always-on process instead of an external scheduler. It
  adds no scheduling logic and imports nothing from the core engine
  (`workflow`/`storage`) — it only owns the clock and the loop. Single-process
  by design; multi-process still uses stateless `tick` + `last_fire_from_runs`.
  A failing tick is logged, not fatal. *(Go parity is a follow-up.)*

### Changed

- `concurrency_key` now requires the caller-owned `claim_owner_id`; the
  framework no longer invents claim owner identities.
- `DeleteRun` and indexed retention sweeps prevalidate complete run snapshots,
  delete run-scoped claims before records, and reject claim-capable backends
  that cannot enumerate one run. These cleanup operations explicitly require
  external quiescence and are not execution fences or transactions.
- Backfill classifies claim/concurrency contention as pending work rather than
  a workflow failure.

### Fixed

- Cron ticks advance each fire only after successful dispatch, so a failed
  dispatch remains due and concurrent ticks cannot skip or double-commit it.
- Activity retry claims no longer consume a due retry timer before claim
  arbitration, and durable retries can resume under a different caller-owned
  claim identity.

## [0.3.0] — 2026-07-03

The framework remains **pre-1.0**. This release makes the storage boundary
match the product identity: core = point operations on your bucket; search =
optional derived index.

### Added

- **v2 flat storage keys** for Python core records:
  `temporaless/v2/{namespace}/{workflow_id}/{run_id}/workflow.binpb`,
  `activity/{activity_id}.binpb`, `timer/{timer_id}.binpb`,
  `event/{event_id}.binpb`, and `claim/{claim_id}.binpb`.
- **Latest-run pointer records** written by the bucket store on
  `IN_PROGRESS`, `COMPLETED`, and `FAILED` workflow puts. Cron seeding via
  `last_fire_from_runs` now does one pointer GET per schedule instead of a
  cross-run bucket walk. The pointer update is best-effort read-compare-write:
  when both run IDs parse as schedule fire times, parsed fire time is the
  monotonic guard; otherwise record timestamp is used. Racing writers can
  momentarily lose a pointer update, but never corrupt the authoritative
  workflow record. The built-in compact date parser accepts bare `%Y%m%d`
  dates only when the run ID is exactly eight digits; shorter numeric IDs fall
  back to record-time comparison.
- **Due-timer ledger** under the bucket. Pending timers write compact ledger
  entries sorted by `fire_at`; firing/cancel/deletion removes them. Durable
  timer scanning no longer walks all workflow records. Ledger entries are
  written before timer records so a crash leaves a self-pruning orphan instead
  of an unfindable pending timer. Corrupt ledger entries are moved to
  `_due_invalid/` instead of being retried forever.
- **`RecordQueryService` protobuf service** for optional cross-run search:
  `ListWorkflows`, query-style `ListActivities`, `Sweep`, and indexed
  `DueTimers`.
- **`adapters/py/indexstore`**: write-through SQLite query index for Python.
  It stores keys, statuses, and timestamps only; protobuf payloads remain in
  the bucket. `rebuild()` repopulates the index from a v2 bucket using staging
  tables and an atomic merge; rows written through the same index while the
  walk is running survive the merge, corrupt bucket records are skipped and
  counted, and records that disappear between LIST and GET are skipped
  silently.
- **`temporaless-migrate-v1-to-v2`** CLI. Reads a v1 hive tree, writes v2
  records, emits a JSONL audit log, supports `--all-runs` and
  `--newest-per-workflow`, and can populate the SQLite index.
- **Storage benchmarks** comparing latest-pointer seeding and index-backed
  listing against legacy full-bucket walks, plus run-scoped prefetch.

### Changed (breaking)

- **Python `Store` protocol shrank.** Core stores no longer expose cross-run
  `list_workflows` or `sweep`. Use `QueryStore` / `RecordQueryService` for
  listing, inspector views, and indexed retention.
- **`RecordStoreService` is point-operation only.** `ListWorkflows` and
  `Sweep` moved to `RecordQueryService`; `GetLatestWorkflowRun`, `DeleteRun`,
  and core `DueTimers` were added.
- **Storage paths are incompatible with v1.** There is no runtime legacy mode
  and no automatic fallback. Run `temporaless-migrate-v1-to-v2` once for
  existing buckets.
- **ID validation now permits `=`.** Slashes remain rejected because object
  keys are path-like. The old `=` restriction existed only for v1 path
  parsing. Namespace and workflow_id values beginning with `_` are now reserved
  for Temporaless system prefixes such as `_latest` and `_due`.
- **`last_fire_from_runs` changed semantics.** v1 derived scheduler memory by
  walking every run for a workflow and taking the max parsed run_id. v2 reads
  the latest-run pointer and relies on the pointer's parsed-fire-time
  monotonicity rule. If the pointer is missing or unparseable, a provided query
  index is used as fallback and paged until a parseable run is found within the
  bounded fallback window.
- **`DeleteRun` caveat.** Deleting the run that owns a latest-run pointer
  deletes that pointer; the bucket store does not scan for the previous run.
  Keep schedule runs until lifecycle expiry or seed from a query index/offline
  scan after destructive deletes when that memory matters.
- **Inspector and janitor require a query store for cross-run work.** Bucket
  only deployments should use bucket lifecycle rules for retention and
  offline scans for ad hoc inspection.
- **Docs and APIs now treat SQL as optional index infrastructure.** Core
  Python packages import no SQL modules; SQLite lives only in
  `temporaless-indexstore`.

### Migration

1. Run `temporaless-migrate-v1-to-v2 --source-fs-root OLD --dest-fs-root NEW
   --audit-log migration.jsonl --all-runs` to preserve replay history.
2. Use `--newest-per-workflow` only when you are seeding schedules and do not
   need old replay history. It compares parsed run_id fire times for common
   ISO-like formats by default; pass `--run-id-format` for deployment-specific
   formats.
3. Add `--index-sqlite index.sqlite` if you want the query index populated
   during migration; otherwise call `IndexedStore.rebuild()` later.
4. Records whose legacy IDs are invalid under v2 validation are skipped with an
   audit-log reason; they do not abort the migration.
5. Corrupt v1 protobuf blobs are skipped with an audit-log reason; they do not
   abort the migration.
6. Update code that called `store.list_workflows(...)` or `store.sweep(...)`
   to depend on a `QueryStore`.

### Parity Notes

- Go and Rust storage parity is a follow-up. Shared protobufs were regenerated,
  but the Python core and Python index adapter are the implementation target
  for this release.
- `adapters/go/connectstore` and `examples/go/production-server` do not compile
  against the regenerated stubs in this release. They are excluded from the
  default `scripts/check` gate; set `TEMPORALESS_CHECK_GO_RUST=1` to run the
  explicitly failing parity gate while the follow-up is in progress.
- The query index adapter is SQLite-only. Postgres-via-DSN is future work.

### Known Follow-ups

- `delete_run` removes files but can leave empty directories on filesystem
  backends.
- Index write-through is best-effort after the bucket write. If SQLite upsert
  or delete fails, rows can diverge until `rebuild()` or query-time pruning
  repairs them.

## [0.2.0] — 2026-05-24

The framework remains **pre-1.0**. This release bakes a per-submission
task tracker into `dispatch` so consumers stop having to roll their own.
Go-only for now; **Python and Rust parity is a
follow-up release**.

### Added

- **`Dispatcher.Status(taskID)` (Go)**. Returns a `*TaskInfo` describing
  the current lifecycle state of one `DoAsync` submission: PENDING →
  RUNNING → DONE (with handler response wrapped in `google.protobuf.Any`)
  or FAILED (with error message). Unknown / TTL-evicted ids return
  `(nil, false)` so callers can distinguish "no such task" from a
  terminal state.
- **`TaskStatus` enum + `TaskInfo` message** in `temporaless.v1` proto.
  Cross-language wire shape; Python and Rust SDKs will mirror in the
  next release.
- **`DispatchOptions.task_ttl`** (`google.protobuf.Duration`). How long
  completed task records stay queryable before the GC sweep evicts
  them. Default 1 hour. In-flight (PENDING/RUNNING) records never
  evict — only terminal ones age out. Tracking itself is always on:
  the framework is opinionated about this, the cost is one map entry
  per submission.

### Changed (breaking)

- **`Dispatcher.DoAsync` signature (Go)**. Returns `(taskID string, err
  error)` instead of `error`. Callers that don't want the id just
  underscore it: `_, err := disp.DoAsync(...)`. The task_id is the
  primary key for `Status()` polling.
- **`Options.OnError` signature (Go)**. Now `func(method, taskID
  string, err error)`. The default slog handler logs the task_id
  alongside the method so failed handlers are grep-able by id.
- **`Queue.Submit` signature (Go)**. Now `Submit(ctx, method, taskID,
  payload []byte) error`. External queue adapters should propagate
  the task_id alongside the payload (message header / attribute) so
  consumers can correlate.

### Internal

- Tracker is a `sync.RWMutex`-guarded map with a GC goroutine sweeping
  at `taskTTL / 2`. Shutdown stops the GC last (after handler drain)
  so terminal-state writes during drain land in the map before it
  closes.
- New tests: `TestStatusTracksLifecycle`, `TestStatusFailedSurfacesError`,
  `TestStatusUnknownIDReturnsFalse`. All under `-race`.

## [0.1.0] — 2026-05-24

First tagged release. The framework is **pre-1.0** — wire-format changes
will continue to be called out clearly when they happen, and there's no
backwards-compatibility commitment until v1.0.0.

### Added

- **`dispatch` bounded concurrency (`MaxInflight`) + pluggable `Queue`**.
  Two related additions to the pool that landed in the previous entry:
  - **Bounded concurrency**: new `max_inflight` knob on the proto
    `DispatchOptions`. When > 0, `DoAsync` blocks until a slot frees up
    — natural producer-side backpressure for bursty callers, respecting
    caller ctx / asyncio cancel / tokio shutdown notification. Zero
    (default) is unbounded — current behavior preserved.
  - **Proto-driven options**: `DrainTimeout` and `MaxInflight` moved into
    `temporaless.v1.DispatchOptions` so a single config file / env / CLI
    flag drives them identically across Go, Python, and Rust. Runtime
    hooks (`OnError`, `Queue`) stay language-local on the constructor.
    Small breaking change to the brand-new dispatcher Options struct in
    all three SDKs — no external users to migrate yet.
  - **`Queue` interface**: new producer-only abstraction `Submit(method,
    payload []byte)` + `Close()`. Default is in-process (current
    goroutine-pool behavior). External users implement `Queue` against
    Kafka / RabbitMQ / NATS / SQS / Redis Streams / etc.; the dispatcher
    proto-marshals the request deterministically and hands `(method,
    payload)` to the queue. Consumer-side helper `Dispatcher.Invoke(ctx,
    method, payload)` looks up the registered handler, decodes the
    bytes, and runs it — so the user's worker loop is just "pull from
    queue, call Invoke, ack on Ok / nack on Err". Producer-side type
    check catches mismatched request types BEFORE the bytes hit the
    queue, so a typo doesn't get durably enqueued and then dead-lettered
    later.
  - In Python and Rust, `do_async` is now `async` (it was sync) because
    the semaphore wait needs `await`. Go's signature is unchanged.

- **`dispatch` adapter — fire-and-forget pool for gRPC-shaped handlers**,
  in all three SDKs (`adapters/go/dispatch/`,
  `core/py/src/temporaless/dispatch.py`,
  `core/rs/temporaless/src/dispatch.rs`). Identical shape: `register(method,
  handler)` wires a typed handler under its gRPC fully-qualified method
  name, `do_async(method, req)` spawns it as a goroutine / asyncio task /
  tokio task and returns immediately, `shutdown()` stops accepting new
  submissions and drains in-flight work for up to `drain_timeout`
  (default 15s — matches common SIGTERM grace windows) before cancelling.
  Always waits for every spawned task to actually return; orphaning a
  handler mid-vendor-call is the failure mode we're avoiding.
  - In-process only; not durable across crashes. Use `workflow.run` when
    you need at-least-once delivery — `dispatch` is at-most-once +
    best-effort for side effects whose result the caller doesn't need to
    wait on (webhook notifications, telemetry pushes, fan-out where the
    caller wants its own request to return quickly).
  - Handler errors flow through `OnError` (default: WARN log). Panicking
    handlers are recovered in Go (`recover()`) and surfaced via the same
    path so a single bad call can't take the process down.

### Changed (breaking)

- **Rust `workflow_type` / `activity_type` now use the proto descriptor
  full name.** Replaces `std::any::type_name::<T>()` (which produced
  Rust-shaped strings like `prost_types::wrappers::StringValue`) with
  `prost::Name::full_name()` (the canonical proto name
  `google.protobuf.StringValue`, matching Go's
  `proto.Message.ProtoReflect().Descriptor().FullName()` and Python's
  `message.DESCRIPTOR.full_name`). With the digest gone, `workflow_type`
  is now the cross-language shape gate — so Rust must agree with the other
  SDKs on what that string looks like, otherwise a Python-authored record
  cannot be replayed from Rust.
  - Generic bounds widened: `workflow::run`, `execute_activity`, and the
    `activity()` helper now require `Req: Message + Name` and
    `Resp: Message + Name`. Generated types from `prost-build` with
    `enable_type_names()` (which the framework's `build.rs` now sets)
    satisfy this automatically. Hand-rolled prost messages in tests /
    examples need a one-line `impl Name`.
  - New test: `tests/interop.rs::rust_replays_python_authored_workflow_record`
    pre-seeds a `WorkflowRecord` with `workflow_type =
    "workflow:google.protobuf.StringValue->..."` (the canonical
    Python/Go form) and asserts the Rust runtime replays it without
    `WorkflowConflict`.
- **`input_digest` removed.** The SHA-256 fingerprint over deterministic
  input bytes is gone from every record kind (`WorkflowRecord`,
  `ActivityRecord`, `TimerRecord`, `ClaimRecord`) and from every SDK.
  Field numbers 5 (workflow/activity/timer) and 7 (claim) are now
  `reserved`. The de-duplication contract is the caller-supplied id:
  same `workflow_id+run_id` (workflow) or `activity_id` under the run
  (activity) replays the stored result regardless of new input bytes.
  Replay still rejects shape changes (request/response type changed →
  stored `workflow_type`/`activity_type` mismatches) and `code_version`
  changes — those are the explicit invalidation levers.
  - Motivation: the digest punished correct usage. With user-supplied
    ids, `workflow.run("prices:aapl", "2026-05-04T09:30:00Z", req)` was
    already the dedup key; the digest just added cross-language fragility
    (Rust's `std::any::type_name` vs Go/Python's proto descriptor name
    produced different bytes for the same wire input) and locked
    integrators into recomputing the hash to author records out-of-band.
  - Migration: nothing required for new records. Existing records keep
    their stored bytes — the field is unknown on decode and silently
    dropped. Code that previously relied on `ErrActivityConflict` /
    `ActivityConflictError` to detect "same id, different input" now
    sees the stored result returned; pick a distinct id if you want
    distinct executions.
  - Old `activity_digest` / `timer_digest` / `execution_digest` helpers
    and `_assert_*_fingerprint` functions are removed from the public
    Python surface. Tests and tooling that imported them need to drop
    the import; the new identity guards are internal.

### Added

- **Rust workflow runtime** — `workflow::run()`, `workflow::execute_activity()`,
  ergonomic `workflow::activity()` helper, `current()` accessor (via
  `tokio::task_local!`), `annotate()` durable metadata. Implements the
  same three replay branches Go/Python do (COMPLETED short-circuit, FAILED
  replay, IN_PROGRESS resume, fresh execution). In-process retries with
  exponential backoff + `ActivityError::with_retry_after(...)` honoring
  vendor pacing. Workflows authored in any SDK produce identical record
  bytes (same protobuf wire format, same Hive paths).
  - Not yet in Rust: claims, concurrency keys, durable timer backoffs,
    `Sleep`/`WaitEvent`, ConnectRPC handler integration. Track per-feature
    parity in `docs/sdks.md`.
- **`docs/sdks.md`** — single-page cross-SDK compatibility audit.
  Surface-by-surface comparison (construct store, workflow body, activity
  dispatch) showing identical-where-possible / idiomatic-where-needed.
  Capability matrix: what each SDK ships today vs the runway.
- **Cross-language interop tests** (`core/rs/temporaless/tests/interop.rs`)
  proving wire-format identity: hand-construct records the way Python's
  runtime would, write via the Rust `OpenDALStore`, read back, assert
  every field round-trips including nested `Any` payloads, retry history,
  and annotations. Also verifies Rust writes to the canonical Hive path.
- **Rust SDK (storage layer)** at `core/rs/temporaless/`. Native `opendal`
  crate, prost-generated proto types, full read/write of every record kind
  (workflow, activity, timer, event, claim) at the same Hive-partitioned
  paths and protobuf wire format the Go/Python SDKs use. Workflows
  authored in Python or Go are fully readable from Rust and vice versa.
  - **Scope is storage-only for now.** No workflow.Run, no claims runtime,
    no cron/timer/janitor adapters, no ConnectStore client. Those layers
    will come as the Rust SDK matures; the storage layer is the
    prerequisite that lets Rust-native tooling (analytics, MCP servers,
    future runtime) interoperate.
  - **Cross-language storage benchmark.** `scripts/bench-rs` mirrors the
    Go/Python benchmark output format (`BenchmarkName N ns/op`). On the
    `fs` backend, Rust runs `PutGetWorkflow` and `PutGetActivity` at
    ~270k ns/op — roughly **1.9× faster than Go** (~510k ns/op) and **59×
    faster than Python** (~16M ns/op). The Rust SDK uses the native
    `opendal` crate directly; Go/Python go through FFI bindings, which
    explains the gap. See `docs/benchmarks.md` for the full table.
  - **Edition 2023 downgrade in build.rs.** `prost-build` + `protox` don't
    yet parse edition 2023 (as of mid-2026), so the Rust build script
    preprocesses the canonical proto into a proto3-equivalent for Rust
    codegen only — same wire bytes, same field numbers, same RPCs. The
    `ReservedNames` defaults are emitted as Rust constants in
    `$OUT_DIR/reserved_names.rs`, so the canonical proto remains the
    single source of truth.
- **Rust toolchain in Flox manifest.** `rustc`, `cargo`, `rustfmt`,
  `clippy` added alongside the existing Go / Python / `uv` / `buf`
  packages — same thin-manifest rationale.
- **`scripts/check` runs Rust tests + `cargo fmt --check` + `cargo
  clippy -D warnings`** alongside the existing Go/Python checks. All
  three SDKs land in one gate.

### Changed

- **Proto migrated from `syntax = "proto3"` to `edition = "2023"`.**
  Enables string-typed field defaults via `[default = "..."]`. The file-level
  `features.field_presence = IMPLICIT` keeps proto3-style scalar codegen
  (value types, not pointers) so existing struct literals and `GetX()` calls
  are unchanged. The new `ReservedNames` message uses explicit-presence
  fields so the defaults actually fire.
- **Framework-reserved string literals now live in proto.** The synthetic
  `__concurrency__` workflow_id, the `activity-retry:` timer-id prefix, and
  the `slot:` concurrency-slot claim_id prefix are declared as default
  values on `temporaless.v1.ReservedNames`. Both SDKs read them from the
  generated code at module load:
  - Go: `temporalessv1.Default_ReservedNames_ConcurrencyWorkflowId` (and the
    matching `_ActivityRetryTimerIdPrefix`, `_ConcurrencySlotIdPrefix`
    package-level constants).
  - Python: `temporaless_pb2.ReservedNames().concurrency_workflow_id`
    (etc.) via a module-level `_RESERVED_NAMES` singleton.
  Renaming any reserved string is now a one-line proto change plus
  regenerate; no SDK constants can drift. When invariantprotocol generates
  the CLI / MCP / HTTP wrappers, the reserved strings are visible to those
  too — fully protobuf-driven.

### Fixed

- TOCTOU race in `OpenDALStore.get_claim` (Python): the exists-then-read
  pattern occasionally raised `NotFound` when a concurrent
  acquire/release deleted the claim mid-call. Replaced with a single
  `read` that treats `NotFound` as "absent" — also one fewer round-trip.

### Added

- **Concurrency keys** (`WorkflowOptions.concurrency_key` + `concurrency_limit`).
  Pre-emptive cluster-wide cap on in-flight `workflow.Run` invocations
  sharing a key. The runtime acquires one of N slot claims before executing
  the workflow body; all slots full → `ConcurrencyBusyError` (mapped to
  RESOURCE_EXHAUSTED) and no IN_PROGRESS record is written. Slots are
  released on terminal status, failure, and pending. Built for vendor
  rate-limit pre-emption: every workflow sharing
  `concurrency_key="vendor:openai"` with `concurrency_limit=5` has at most
  5 active invocations cluster-wide, regardless of how many workers
  dispatch. Pairs naturally with the existing `Retry-After` and
  `durable_backoff_threshold` for the full vendor-friendly story.
  - Proto: `WorkflowOptions.concurrency_key/concurrency_limit` with a
    paired-CEL validation, `ClaimResourceType.CLAIM_RESOURCE_TYPE_CONCURRENCY_KEY`
    enum value, new `DeleteClaim` RPC on `RecordStoreService`.
  - All shared types/options/enums live in proto — when invariantprotocol
    generates the CLI / MCP / HTTP wrappers, the concurrency config rides
    along automatically.
  - Distributed-safe by design: acquire arbitrates via `TryCreateClaim`
    (the storage backend's native atomic precondition — S3 `If-None-Match`,
    GCS `ifGenerationMatch=0`, OpenDAL `if_not_exists`); no app-level locks.
    Crash recovery via owner-id check: a re-invocation re-acquires its own
    stale slot rather than consuming a second one.
- **`background` workers helper** (`adapters/go/background` /
  `temporaless.background`): opt-in toggles for in-process cron / timer
  scanner / janitor loops. Solves "every replica polling the bucket is
  wasteful" — deployers configure background loops on one "operator"
  replica; the rest are handler-only and skip the helper. Each loop is
  independently toggleable; absence in `Config` means disabled.
  Deliberately not leader-elected: the framework's replay-via-storage
  catches duplicate dispatches as a no-op, so opt-in is purely efficiency.
  Skip the helper entirely when the platform provides scheduled
  invocations (EventBridge, Cloud Scheduler, Kubernetes CronJob, …).
  `docs/deployment.md` gains a section walking through the pattern.
- **Ergonomic activity helper**: `Workflow.activity()` (Python) and
  `workflow.Activity[Req, Resp](...)` (Go) collapse the most common
  callsite to roughly what a plain function call already requires —
  pass the function and its argument. Defaults applied unless overridden:
  - `activity_id` ← inferred from the function's qualified name
    (`func.__qualname__` in Python, `runtime.FuncForPC` in Go). Use
    `WithActivityID(...)` / `activity_id=` to override when two callsites
    share a function but should produce distinct records.
  - `retry_policy` ← `DefaultRetryPolicy()` / `default_retry_policy()`
    (3 attempts, 1s initial, 2× backoff, 30s max, 30s durable threshold) —
    tuned for the framework's stated LLM / vendor / quant workloads.
    Override via `WithRetryPolicy(...)` / `retry_policy=`.
  - `result_type` (Python) inferred from the function's return annotation;
    Go infers from the `Resp` generic parameter directly.
  The existing `execute_activity` / `ExecuteActivity` APIs are unchanged
  — the helper is opt-in. Cuts per-activity boilerplate roughly in half
  in the examples.
- **`docs/analytics.md`** — DuckDB / Trino / BigQuery queries against the
  Hive-partitioned bucket. Shows how to read records directly without our
  service (Option 1) or via the `export` CLI (Option 2). Lean-in on the
  storage-first audit differentiator: every other workflow framework
  requires you to query *their* database / API to learn what happened;
  with Temporaless your data warehouse owns the audit trail.
- **CLI `export --kind {workflow,activity,timer,event}`** — bulk-decode
  records to JSON Lines for ingestion into warehouses that don't speak
  protobuf natively (BigQuery, Snowflake, Redshift). Transitional surface:
  once `invariantprotocol` generates the CLI from the proto, this command
  comes for free and the bundled binary retires.
- **Vendor-aware retries via `ActivityError.retry_after` /
  `ActivityFailure.retry_after`.** Activity bodies can surface a vendor-supplied
  minimum wait (HTTP `Retry-After`, OpenAI `x-ratelimit-reset`, etc.); the
  retry planner uses `max(computed_interval, retry_after)` so vendor pacing
  wins over the configured exponential schedule. Combined with the durable
  backoff threshold, a long `Retry-After` value automatically becomes a
  durable timer instead of an in-process sleep.
- **CLI: `stale-workflows --older-than DURATION`** — list IN_PROGRESS
  workflows whose `created_at` is older than the threshold. Wire into
  alerting to catch stuck timer-scanners, missing event deliveries, or
  claim leaks.
- **CLI: `tail`** — stream new workflow records as they are written (poll
  loop; `--poll-interval` configurable, default 2s). Operator surface for
  babysitting a backfill or freshly-deployed pipeline. Honors `--json`,
  `--status`, `--namespace`, `--workflow-id` filters.
- **Durable retry backoffs** (`RetryPolicy.durable_backoff_threshold`).
  When the next retry interval crosses the configured threshold, the runtime
  persists the wait as a `TIMER_KIND_ACTIVITY_RETRY` timer + writes the
  `ActivityRecord` with `next_attempt_at`, then surfaces `TimerPendingError`
  so the workflow stays IN_PROGRESS. The bundled timer scanner re-invokes
  the workflow after `fire_at` and the retry loop resumes from the next
  attempt. Designed for LLM workflows whose rate-limit windows (30s–10min)
  exceed serverless request timeouts. Zero (default) preserves the existing
  in-process retry behavior. Resolves PRD D2.
- **Outbox idempotency-key helper** (`adapters/go/outbox` /
  `core/py/src/temporaless/outbox.py`). Derives a stable
  `temporaless-{32-hex}` key from `(namespace, workflow_id, run_id, activity_id)`
  that activity bodies pass to vendor APIs (HTTP `Idempotency-Key`, DB upsert
  keys, S3 object names) so retries after a mid-flight failure dedupe
  vendor-side instead of double-charging. Closes the side-effect-safety gap
  documented in `docs/hard-cases.md`.
- **Run-scoped replay cache** in both Go and Python. On replay, the runtime
  prefetches all activity, timer, and event records under the run in parallel
  (3 `List` calls) and serves subsequent get-by-key reads from memory. A
  workflow with N fan-out activities that previously issued N individual
  `GetActivity` round-trips per replay now issues 0 — a strict win on
  ConnectStore / S3 / GCS backends and a no-op on fresh runs (no prefetch
  triggered). Negative-cache entries short-circuit get-by-key for records
  that didn't exist at prefetch time. Out-of-scope reads (cross-pipeline
  dependencies, inspector adapters) pass straight through.
- **`temporaless` operator CLI** (`cmd/temporaless`) — thin wrapper over the
  inspector / janitor adapters. Subcommands: `list-workflows`,
  `list-activities`, `get-workflow`, `reset-workflow`, `reset-activity`,
  `reset-event`, `sweep`. Supports text and `--json` (protojson) output.
  Storage backend is selected via `--store-scheme` (`fs` by default; extend
  by importing additional `opendal-go-services/*` schemes). This is a
  transitional surface — once the protobuf service is migrated to
  `invariantprotocol`, the CLI (and MCP) will be generated automatically and
  this binary retires.
- Cross-language parity for backfill + cross-pipeline dependencies:
  - Go: `adapters/go/backfill` (`Backfill[Resp](ctx, runIDs, Options, invoke)`) and `adapters/go/dependencies` (`WaitForWorkflow[Resp](ctx, store, key, newResult)`).
  - Typed errors `WorkflowDependencyPendingError` / `WorkflowDependencyFailedError` in core, mapped through `connectworkflow.ErrorToCode` to `Unavailable` / `Internal`.
  - `(*Workflow).Store()` accessor so adapter helpers can read records without reaching into private state.
- Stress tests covering 100 concurrent workflows, 100-workflow replay, 50 parallel activities in one workflow, and high-concurrency backfill with poison-pill isolation.
- `examples/{go,py}/production-server` — tested production wiring (bearer-token auth, `/healthz` + `/readyz`, structured JSON logs, graceful shutdown).
- `Dockerfile` — multi-stage Python 3.13-slim image, ~187MB, non-root user, health check wired.
- `.github/workflows/ci.yml` — runs the full gate on push/PR.
- `docs/runbook.md` — operator runbook for common production incidents.
- `docs/production-checklist.md` — pre-launch checklist.
- Prefect 3 compatibility adapter (`adapters/py/prefectcompat`).
- Auto error-mapping in `connectworkflow.Handle` (Go) / `wrap_workflow_method` (Python) — framework typed errors now translate to `*connect.Error` / `ConnectError` automatically with the original error preserved via wrapping. The Go trigger adapter lives outside the transport-agnostic core.
- Production-server smoke tests in both languages that spawn the binary as a subprocess and verify auth + health + RPC behavior.

### Changed

- **Storage paths use strict Hive partitioning.** Every directory level is `key=value`. Spark / Trino / DuckDB / Athena pointed at `temporaless/v1/` auto-discovers `namespace`, `workflow_id`, `run_id`, `kind`, and the per-kind id as partition columns.
  - Old: `temporaless/v1/namespaces/{ns}/workflows/{wf}/runs/{rid}/workflow.binpb`
  - New: `temporaless/v1/namespace={ns}/workflow_id={wf}/run_id={rid}/kind=workflow/record.binpb`
- Error messages clarified for `wrap options are ambiguous` and `input digest changed` — both now state the fix, not just the failure.
- Type-checker switched from `pyright` to `ty` (Astral). `pyright` and `pyrefly` retired.

### Removed

- `deploy/k8s/` — the framework is platform-agnostic (Lambda / Cloud Run / Modal / Fly Machines / VMs+cron / K8s); shipping K8s manifests advertised the wrong default. Deployment guidance in `docs/deployment.md` and `docs/production-checklist.md` lists all options as equal.

### Known limitations

- Dagster compat adapter blocked upstream — Dagster pins `protobuf<7`, this project uses `>=7.34.1`. Tracked in `PRD.md` D11. Will revisit when Dagster unpins.
- Long retry backoffs (>30s) currently sleep in-process. Durable retry timers are designed but gated; see `PRD.md` D2.
- Temporal SDK test fixtures download an embedded test-server binary on first run. The temporalcompat tests skip cleanly with a clear message when Temporal's CDN is unreachable.
