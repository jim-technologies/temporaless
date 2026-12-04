# Temporaless documentation

| Task | Start here |
| --- | --- |
| Write a workflow | [Getting started](getting-started.md), [protobuf workflow handlers](canonical-workflows.md) |
| Choose an SDK | [SDKs and Git adapter installs](sdks.md) |
| Understand replay and storage | [Architecture](architecture.md), [readiness](readiness.md), [design choices](philosophy.md), [comparisons](comparisons.md) |
| Deploy triggers and stores | [Deployment](deployment.md), [scheduling](scheduling.md), [production checklist](production-checklist.md) |
| Inspect or recover a run | [Console](console.md), [operator CLI](operator-cli.md), [runbook](runbook.md), [hard cases](hard-cases.md) |
| Implement a storage or claim adapter | [Storage RPC](storage-rpc.md), [adapter contract](adapter-contract.md), [claims](claims.md), [fencing contract](fenced-execution.md) |
| Integrate an orchestrator | [Adapter portability](adapter-portability.md), [Temporal](temporal-adapter.md), [Dagster and Prefect](orchestrator-adapters.md) |
| Project records into a visual or analytical view | [Run inspection](inspection.md), [visual workflows](visual-workflows.md), [CloudEvents](cloudevents.md), [analytics](analytics.md), [ClickHouse and Iceberg](clickhouse-iceberg.md) |
| Contribute or measure performance | [Agent instructions](../AGENTS.md), [conventions](../CONVENTIONS.md), [dependencies](dependencies.md), [benchmarks](benchmarks.md) |

[Readiness](readiness.md) distinguishes bundled behavior from capabilities
that an application or backend must provide.
