# Read-only console

The optional `temporaless-console` serves a read-only executions view from
workflow records in object storage. The stateless service can scale to zero.

## What it shows

| View | Contents |
| --- | --- |
| Workflows | Latest run of each workflow ID in the selected namespace. Filter by status. |
| Runs | Runs of the selected workflow ID, newest first. |
| Run | Summary, pending state, derived history, activity and timer records, inputs, results, and the full `DescribeRun` document. |
| Scheduled wakes | Due and overdue entries. Disagreements with canonical timers are flagged. |

Use **History by boundary** to filter by activity ID, status, or failure.
A retrying row shows its attempt count, last failure, and next retry when
recorded. Its duration runs from the first recorded attempt to the time of
the read. See [run inspection](inspection.md) for derived states and record
history.

The **UTC / Local** switch changes the display time zone for that browser.
The page URL preserves the selected store, workflow, and run. Use the last
refresh time to assess freshness. Error details include the server reason,
code, and request ID. A panel call times out after 30 seconds.

Use the [runbook](runbook.md) and [operator CLI](operator-cli.md) for events,
retries, and reset procedures.

## How it is built

```text
browser ──► temporaless-console (Go, stateless)
            ├─ GET  /, /assets/*      embedded UI (Vite host, built with Node at build time)
            ├─ GET  /ui/config        title, auth mode, and the executions template; no secrets
            ├─ POST /<service>/<method>  Connect/HTTP  ┐ bearer authentication
            ├─ POST /mcp                 MCP          ┘ on every call
            ├─ gRPC (optional listener)
            └─ GET  /healthz, /readyz
                     │
                     ▼  Invariant Protocol server, request validation
            temporaless.v1.RunInspectionService   (adapters/go/inspection)
            TerminalService (adapters/go/console)
                     │
                     ▼  bounded listings and point reads, read-only credentials
            OpenDAL fs or s3 record store
```

- [`adapters/go/inspection`](../adapters/go/inspection) implements
  `RunInspectionService` over the bucket.
- [`adapters/go/console`](../adapters/go/console) projects it onto the public
  terminal-core dashboard contract (vendored under `third_party/`), bundles
  the `executions.json` template, and holds the authentication, scoping, and
  page-token code.
- `cmd/temporaless-console` reads the configuration, opens the stores, and
  serves. Its UI host (`cmd/temporaless-console/ui`) only renders the
  template; every source and payload is decided server-side.

Any host that speaks the dashboard contract can render the same template
against `TerminalService` instead of the embedded UI.

## Observe a run

`TerminalService.Stream` accepts the `temporaless.run.summary` source and the
`store`, `namespace`, `workflow_id`, and `run_id` parameters. It uses the same
read-only tenant checks as `Get`. Use native Connect framing on the
descriptor's `/{package.Service}/Stream` route or call the optional gRPC
listener.

The server reads a summary immediately, then checks the record store every
three seconds while the run is in progress. An observation ends once it
sees a terminal state or reaches its 15-second observation window. A storage
call in progress may finish later. The console discards results after the
window closes. Start another observation to follow the same run. The console
accepts up to eight concurrent
observations per instance.

When the Invariant Protocol dependency supports MCP Streamable HTTP, the
same tool at `POST /mcp` can return request-scoped SSE progress and a final
bounded result. Follow the Invariant Protocol MCP profile your build pins.

## Run it locally

```sh
flox activate -- make build-console   # UI + binary at build/temporaless-console
cat > console.yaml <<'EOF'
listen: 127.0.0.1:8080
authentication: {loopback: {}}
stores:
  - id: local
    displayName: Local records
    namespaces: [default]
    filesystem: {root: /path/to/records}
EOF
build/temporaless-console -config console.yaml
```

Open <http://127.0.0.1:8080>. Pass `-check` to validate configuration and open
the stores before exiting. For UI development, run `npm run dev` in
`cmd/temporaless-console/ui`. It proxies the API to `CONSOLE_URL`, which
defaults to `http://127.0.0.1:8080`. Run `npm test` in the same directory
to test the UI host.

## Configuration

The schema is
[`adapters/go/console/proto/temporaless/console/v1/config.proto`](../adapters/go/console/proto/temporaless/console/v1/config.proto);
the file is YAML or JSON with ProtoJSON field names. Unknown fields are
rejected, so a typo cannot drop a security setting. Credentials are never
inline: every secret is the path of a mounted file.

```yaml
listen: 0.0.0.0:8080
title: Executions
pageTokenKeyFile: /etc/temporaless-console/page-token-key   # at least 32 bytes
authentication:
  jwt:
    issuer: https://issuer.example.com
    audience: temporaless-console
    jwksUrl: https://issuer.example.com/.well-known/jwks.json
    workspaceClaim: workspace_id        # the tenant claim; default workspace_id
  openfga:
    apiUrl: https://openfga.example.com
    storeId: 01HXXXXXXXXXXXXXXXXXXXXXXX
stores:
  - id: engine
    displayName: Data engine
    namespaces: [default]
    workspace: ws_example               # the tenant that owns this store root
    payloadRelation: can_read           # can_write limits payload values to editors
    overdueGrace: 120s
    payloadDescriptorsFile: /etc/temporaless-console/engine.binpb   # optional
    s3:
      bucket: state
      root: workflows/
      endpoint: https://s3.example.com
      region: auto
      accessKeyIdFile: /etc/temporaless-console/s3-access-key-id
      secretAccessKeyFile: /etc/temporaless-console/s3-secret-access-key
limits: {defaultPageSize: 50, maxPageSize: 100}
```

| Setting | Meaning |
|---|---|
| `stores[].namespaces` | The only namespaces a caller may read. An empty namespace is always rejected. |
| `stores[].filesystem` / `stores[].s3` | Where the `temporaless/v2` tree lives. Give the console read-only credentials. |
| `stores[].listClaims` | Read run-scoped claims from the bucket (only when claims live there). Without it a run reports that claims were not inspected. |
| `stores[].payloadDescriptorsFile` | A `FileDescriptorSet` (for example `buf build -o engine.binpb`) for rendering application payloads as JSON. The console registers its types process-wide, so `DescribeRun` over Connect/HTTP JSON and MCP shows them as typed ProtoJSON too; stores that define the same file or type differently are refused at start. Well-known types always render; any other payload is carried as an opaque `temporaless.v1.OpaquePayload` (type URL and bytes). See [run inspection](inspection.md#payloads). |
| `limits` | Page size (default 50, max 100), objects a filtered page reads (500), run directories listed per workflow (20,000; beyond that the call refuses and asks for an index), and records read per kind per run (2,000; beyond that the run is marked truncated). Each request also keeps at most 8 store reads in flight, one budget shared by nested reads. |
| `grpcListen` | Optional native gRPC listener. Not allowed in loopback mode. |

## Authentication and tenancy

| Mode | For | Behaviour |
|---|---|---|
| `loopback` | Development | The listener must bind to loopback. The API requires `localhost` or a loopback IP in `Host` and accepts browser requests from the same origin. This mode uses no bearer token. |
| `staticToken` | A private network | One bearer token from a mounted file (at least 16 bytes); sees every store. |
| `jwt` + `openfga` | Hosted, multi-tenant | ES256/RS256 JWTs verified against a JWKS URL or file (issuer, audience, expiry, 30 s leeway; subject and tenant claims configurable). A store is visible only when its `workspace` equals the token's tenant and OpenFGA allows `user:<sub> <readRelation> workspace:<workspace>`; payload values also need `payloadRelation`. Decisions are cached for 30 s, and an OpenFGA outage fails closed. |

In either bearer mode the UI asks for a token, keeps it in the tab's memory
only, and checks it with one `GetInspectionCapabilities` call (which reads
no records) before it opens the dashboard, so a mistyped or expired token is refused once
at the sign-in form rather than by every panel. When the console refuses the
token later (an expired JWT, a rotated static token), the page asks for a new
one and reopens the same store, workflow, and run, which the page URL keeps.

Tenancy is one store per tenant root: point each tenant's store at its own
bucket prefix and name the tenant in `workspace`. Scope is always taken from
the verified token, never from the request. The relation and object type names
are configurable (`authentication.userType`, `authentication.workspaceType`,
`stores[].readRelation`).

Listing continuation tokens are sealed with HMAC-SHA256 over the method,
store, namespace, filters, the caller's tenant, and an expiry, so a token
cannot be replayed under another scope.

## Deploy it

- Build with `docker build --target console .`. The image runs as UID 65532
  and reads `/etc/temporaless-console/console.yaml`. Mount credential files
  read-only and grant the console only list and read access to the stores.
- Mount a writable, executable `/tmp` or `TMPDIR`. OpenDAL unpacks its
  embedded native library there and removes it after the stores open.
  Configure `exec` on Docker tmpfs mounts.
- Use `GET /healthz` and `GET /readyz`. Both avoid bucket reads. A scaler
  can start the service on demand.
- Run `flox activate -- make image-check` to verify the container with
  read-only mounts, dropped capabilities, and the configured tmpfs. The
  target checks startup, authenticated and rejected calls, graceful
  termination, and fixed high and critical vulnerabilities. It requires Docker.

### S3 support

The OpenDAL filesystem and S3 packages embed native libraries for Linux
amd64 and arm64. The binary loads them through glibc and libffi even with
`CGO_ENABLED=0`. Use the provided image or include glibc, libffi, and
libgcc in the runtime.

## Dashboard framework versions

Keep the vendored `third_party/medallion-terminal-core` protos and the UI
package pinned to the same terminal-core commit. To upgrade, replace the
vendored protos, update the UI Git pin, run `make generate`, and refresh
the UI lock with `npm install`. The version check enforces the shared pin.

## Inspection limits

Bucket-native inspection requires a store, namespace, and workflow scope.
Global status or time search requires the optional query index. Run history
comes from retained point records. The console shows the available records
and payloads without requiring a scheduler or a separate history service.
