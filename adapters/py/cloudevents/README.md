# Python CloudEvents adapter

`temporaless-cloudevents` emits a CloudEvent after each successful mutating
`RecordStoreService` request. Install the adapter and core from the same Git
revision. [Git install instructions](../../../docs/sdks.md#install-python-adapters-from-git)

```python
from temporaless.connectstore import asgi_application
from temporaless_cloudevents import Options, RecordStoreInterceptor

app = asgi_application(
    store,
    interceptors=[RecordStoreInterceptor(Options(
        source="urn:example:workflow-records",
        new_id=next_observation_id,
        publish=publish_event,
    ))],
)
```

Use concurrency-safe ID and async publish callbacks. Preserve the source and
ID when retrying publication. The event carries a canonical protobuf key and
signals consumers to re-read the authoritative record, including after a
delete or idempotent response. Delivery is best-effort and occurs after the
store commit. Periodically reconcile downstream indexes against storage.

[Event fields, coverage, and recovery](../../../docs/cloudevents.md)
