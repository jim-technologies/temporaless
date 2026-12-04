# Go workflow plans

Use `WorkflowPlan` for intended structure and `Project` for the overlay of
durable run evidence. Application code executes workflows. Use stable plan
node IDs as activity, timer, and event IDs to link the two.

1. For plans that can execute, call `ValidatePlanWithDescriptors` with exact
   RPC descriptors and an explicit operation allowlist. Store the approved
   `Digest` under an application-owned approval ID.
2. Load approval at the trusted execution boundary and call
   `VerifyApprovedPlan` on the exact snapshot the application will execute.
3. Load evidence with `InspectRun` and pass it to `Project`. Unmatched
   records stay visible as unplanned evidence.

Use `ValidatePlan` for structure-only checks. For descriptor checks, import the
generated application protobuf package before using
`protoregistry.GlobalFiles` or supply a resolver for the application descriptor
set.

[Plan contract and approval](../../../docs/visual-workflows.md)
