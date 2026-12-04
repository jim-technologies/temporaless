# ConnectRPC record store

Expose the protobuf `RecordStoreService` over ConnectRPC. Its generated clients
and in-process implementation share the same record and capability contracts.

| Use case | Entry point |
| --- | --- |
| Mount point operations | `NewHTTPHandler` |
| Add a local query adapter | `NewHTTPHandlerWithLocalQuery` |
| Add a generated query service | `NewHTTPHandlerWithQuery` |
| Call a remote record store | `NewHTTPClientStore` |
| Call the same handlers in-process | `NewLocalClientStore` |
| Provide a separate claim store | `NewHTTPHandlerWithClaims` or its query variants |

Wire authorization at the RPC boundary. Use a rebuildable index for production
cross-run queries and retention. The client preserves native claim and
event-delivery capabilities, including structured failures. `DeliverEvent`
requires conditional creation from its backend. Use `PutEvent` only for
explicit record replacement.

[Storage RPC contract](../../../docs/storage-rpc.md) ·
[Deployment](../../../docs/deployment.md)
