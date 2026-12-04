# Go console adapter

Expose read-only run inspection through Invariant Protocol. The assembled
console serves a browser UI, Connect, and MCP. Optional native gRPC can serve
the same inspection methods.

| Entry point | Use |
| --- | --- |
| `NewTerminalService` | Translate run inspection into dashboard sources. |
| `NewInvariantServer` | Register both services with request validation and the read-only projection allowlist. |
| `RegisterPayloadTypes` | Register application descriptors for typed ProtoJSON rendering of `Any` payloads. Conflicting definitions fail registration. |
| `Handler` | Mount the API, UI, public UI configuration, and health checks. |

`TerminalService.Stream` has a 15-second observation window. It sends the
current summary first, then checks for updates every three seconds. Late
storage results are discarded. Connect and native gRPC expose the stream. MCP clients
can opt into SSE progress through Streamable HTTP. The embedded UI polls.

Bind loopback mode to a loopback address. Use a mounted static token for a
single-trust-zone operator or JWT with scoped authorization for hosted use.
Hosted mode binds page tokens to the request and caller, and checks read and
payload access separately. Use read-only bucket credentials.

[Run and configure the console](../../../docs/console.md) ·
[Inspection RPC](../../../docs/inspection.md)
