# CloudEvents record observations

Mount a ConnectRPC server interceptor on `RecordStoreService` to emit a
CloudEvent after each successful mutating RPC. The event carries a protobuf
record key. Consumers re-read storage for current state.

```go
observer, err := cloudevents.NewInterceptor(cloudevents.Options{
    Source:  "urn:example:workflow-records",
    NewID:   nextObservationID,
    Publish: publish,
})
if err != nil {
    return err
}
path, handler := connectstore.NewHTTPHandler(store, connect.WithInterceptors(observer))
mux.Handle(path, handler)
```

Provide concurrency-safe ID and publish callbacks. Use unique IDs within the
source and preserve each ID on publication retries. Bound publisher I/O.
Publication is best-effort after storage commits. Reconcile consumers
periodically, including when deletes or idempotent calls trigger observations.

[Event fields, coverage, and recovery](../../../docs/cloudevents.md)
