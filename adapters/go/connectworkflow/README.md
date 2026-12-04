# ConnectRPC workflow handler

Inside a generated ConnectRPC unary method, return
`connectworkflow.Handle(ctx, request, options)`. The adapter calls
`workflow.WrapWorkflow` with the application's protobuf types and caller-supplied
IDs. The application configures storage, routing, and authorization.

`Handle` maps typed framework errors to ConnectRPC codes and preserves
unrecognized errors. Use `ErrorToCode` when calling the core wrapper
directly at a custom ConnectRPC boundary.

[Runnable Go service](../../../examples/go/quant-service/) ·
[Triggering workflows](../../../docs/getting-started.md#add-a-boundary)
