# Temporaless for TypeScript

Browser and Node clients for the Temporaless protobuf API. The root package
exports generated types, Connect store and query clients, and visual-plan
helpers. The `/invariant` subpath adds Node projections for the storage and
query services. Go and Python execute workflows.

## Install from Git

```sh
npm install --allow-git=all "github:jim-technologies/temporaless#COMMIT_SHA" @connectrpc/connect-web
```

Replace `COMMIT_SHA` with a release tag or full commit. Use Node.js 24.18 or
later for installation and Node clients. The npm Git setting
also allows the pinned Invariant Protocol dependency. Use
`@connectrpc/connect-node` as the transport for a Node application.

```ts
import { createConnectTransport } from "@connectrpc/connect-web";
import { ConnectStore } from "@jim-technologies/temporaless";

const store = ConnectStore.fromTransport(createConnectTransport({
  baseUrl: "https://records.example.com",
}));
const capability = await store.eventDeliveryCapability();
```

Use the returned capability before depending on atomic event creation.
Applications with approval flows should verify the exact plan and its
approved digest again at the trusted Go or Python execution boundary.

## Node projections

Import `createTemporalessInvariantHttpProxy` from
`@jim-technologies/temporaless/invariant` to project a remote store through
Invariant Protocol. Use `createTemporalessInvariantServer` and
`registerTemporalessInvariantServices` for local generated handlers.

The default MCP, CLI, and Connect catalog includes reads. Protect the
inbound endpoint with application authorization. The proxy's `auth` option
authenticates outbound ConnectRPC calls. For operator methods, authorize
the caller per RPC before setting `includeOperatorMethods`. Apply separate
per-RPC authorization when serving native gRPC, which exposes the registered
service surface.

```sh
flox activate -- make test-ts
```

[SDK reference](https://github.com/jim-technologies/temporaless/blob/main/docs/sdks.md) ·
[Visual plans and approval](https://github.com/jim-technologies/temporaless/blob/main/docs/visual-workflows.md)
