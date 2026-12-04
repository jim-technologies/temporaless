# Read-only console

The optional `temporaless-console` serves a read-only executions view from
workflow records in object storage. The stateless service can scale to zero.

## What it shows

| View | Contents |
| --- | --- |
| Workflows | Latest run per workflow ID in the selected namespace. Filter by status. |
| Runs | Runs of the selected workflow ID, newest first. |
| Run | Summary, derived history, activities, timers, inputs, results, and the full `DescribeRun` document. |
| Scheduled wakes | Due and overdue entries, with disagreements against canonical timers flagged. |

Use **History by boundary** to filter by activity ID, status, or failure.
Retrying rows show recorded attempts, the last failure, and the next retry.
The URL preserves the selected store, workflow, and run. The console polls
for updates and shows the last refresh time.

The Go binary serves its embedded UI, Connect and MCP, and optional native
gRPC. [Inspection](../adapters/go/inspection) reads the records.
[Console](../adapters/go/console) supplies authorization, paging, and the
dashboard template. Read the [runbook](runbook.md) or use the
[operator CLI](operator-cli.md) for resets and repairs.

## Observe a run

`TerminalService.Stream` accepts source `temporaless.run.summary` with the
`store`, `namespace`, `workflow_id`, and `run_id` parameters. It applies the
same read-only tenant checks as `Get`.

- **Connect or native gRPC:** receives each summary as a streamed message.
  Use the procedure path from the generated service descriptor.
- **MCP:** discover the Stream tool and call it at `POST /mcp`. The current
  dependency supports the `2026-07-28` and `2025-11-25` profiles. For SSE,
  accept both JSON and SSE and send `params._meta.progressToken`. The stream
  reports progress counts and ends with one bounded JSON-RPC result.
  [MCP Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)

An observation sends an initial summary as soon as the read completes and
checks the store every three seconds while the run is active. It stops at a
terminal state or after a 15-second observation window. Results from late
storage reads are discarded. Start a new observation to keep following the
run. Each instance accepts eight concurrent observations.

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

Open <http://127.0.0.1:8080>. Set `filesystem.root` to the directory
containing the `temporaless/v2` tree. Pass `-check` to validate the
configuration and open the stores before exiting.

For UI development, run `npm ci` and `npm run dev` in
`cmd/temporaless-console/ui` inside the Flox environment. Vite proxies the UI
configuration and RPC requests to `CONSOLE_URL`, which defaults to
`http://127.0.0.1:8080`. Run `npm test` there to test the UI host.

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
| `jwt` + `openfga` | Hosted, multi-tenant | ES256/RS256 JWTs verified against a JWKS URL or file (issuer, audience, and expiry with 30 s leeway). Subject and tenant claims are configurable. Store access requires the token tenant to match its `workspace` and OpenFGA to allow `user:<sub> <readRelation> workspace:<workspace>`. Payload access also requires `payloadRelation`. Decisions are cached for 30 s. Failed relationship checks deny access. |

The browser keeps the bearer token in tab memory and checks it with
`GetInspectionCapabilities` before opening the dashboard. After an
authentication failure, sign in again to resume the same view. Restart the
console to load a changed static token file.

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
- Use `GET /healthz` and `GET /readyz` for process probes. Both avoid bucket
  reads. Use an authenticated inspection request to verify store access.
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

Bucket inspection is bounded to the selected store and namespace. Drill
down by workflow and run. The history view derives from retained point
records. For global status or time search, query a separate index.
