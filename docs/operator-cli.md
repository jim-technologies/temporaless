# Operator CLI

`cmd/temporaless` opens a local OpenDAL filesystem root and reads the
protobuf records used by replay. For remote storage, use the
[authenticated storage APIs](storage-rpc.md) or the
[read-only console](console.md).

## Describe one run

Run this command from the repository root.

```sh
flox activate -- go run ./cmd/temporaless \
  --store-root /var/lib/temporaless \
  describe-run \
  --namespace default \
  --workflow-id prices:aapl \
  --run-id 2026-08-12
```

Place `--json` before `describe-run` for structured output. Set
`--store-root` to the directory that contains `temporaless/v2`.

The CLI reads the workflow and lists its activities, timers, events, and
available claims. Records are sorted by protobuf key within each kind.
Reads happen separately, so concurrent writes can change the view during
inspection. The bundled filesystem adapter reports `claimsInspected: false`.
Treat its empty claims array as unavailable evidence.

## JSON output

Check `formatVersion: 1` before reading the envelope. The envelope contains
`key`, `workflow`, `activities`, `timers`, `events`, `claims`,
`claimsInspected`, and `snapshotConsistency`.

The CLI uses an opaque envelope for application `google.protobuf.Any`
values. Decode the base64 bytes with the exact application descriptor.
This encoding is shared by the CLI's JSON and JSON Lines output.

```json
{"typeUrl":"type.googleapis.com/acme.v1.Request","valueBase64":"CAE="}
```

To display the intended flow beside the durable evidence, supply a
[workflow plan](visual-workflows.md).
