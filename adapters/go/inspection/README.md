# Go run inspection

Serve the read-only `RunInspectionService` over authoritative protobuf records.
The service uses latest-run pointers, bounded directory listings, point
reads, and the due ledger.

Build a store with `storage.NewOpenDALStore(operator)` and
`inspection.NewOpenDALBucket(operator)`, then pass it to
`inspection.NewService`. Construct the operator with the
[Temporaless OpenDAL binding](../../../third_party/opendal-go/README.md).
Configure `Options.Access`, `Options.PageTokens`, and `Limits` for a hosted
service. Use `AllowAll` and `PlainPageTokens` only for controlled local use.

- Payload identity comes from decoded records whose keys match storage paths.
- Inspection reports torn due entries without repairing the ledger.
- `NewPayloadRenderer` supports registered descriptors. Opaque or oversized
  payloads retain type and size information subject to the caller's access.
- Set `Store.ListClaims` to include claim observations. Otherwise the
  response reports `claims_inspected=false`.

`DeriveHistory` and `DerivePending` also work on records the caller has already
loaded.

[Methods, budgets, and payloads](../../../docs/inspection.md)
