# Choosing a workflow model

Temporaless fits applications that already own triggers and object storage
and want replay around typed handlers. Go and async Python execute workflows.
Its core model is stable record keys, typed results, and explicit resumption.
[Architecture](architecture.md) · [Readiness](readiness.md)

| When your design centers on | Starting point |
| --- | --- |
| An application RPC with durable records and caller-owned triggers | [Temporaless workflows](canonical-workflows.md) |
| Workflow messaging, child workflows, and event-history replay | [Temporal workflows](https://docs.temporal.io/workflows) |
| Decorated Python flows and flow-run state | [Prefect flows](https://www.prefect.io/docs/v3/concepts/flows) |
| Assets, materialization dependencies, and lineage | [Dagster assets](https://dagster.io/docs/guides/build/assets) |
| Scheduled graphs of tasks and dependencies | [Airflow Dags](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html) |
| Visual node-based automation | [n8n workflows](https://docs.n8n.io/build/understand-workflows.md) |

## Reuse typed handlers

- **Temporal and Prefect:** Keep unary protobuf business handlers. Use the
  adapter for execution under the selected orchestrator. Review that
  adapter's supported retry and scheduling policies.
  [Temporal adapter](temporal-adapter.md) · [Prefect adapter](orchestrator-adapters.md)
- **Dagster:** Keep asset and job orchestration in Dagster and call the
  generated application RPC when a step needs Temporaless. The repository
  exercises that process boundary with a real Dagster job.
  [Dagster fixture](../adapters/py/dagstercompat/README.md)
- **Task graphs and visual tools:** Map durable steps to activities, choose
  stable IDs, and write the handlers that perform the work. A
  [workflow plan](visual-workflows.md) can preserve node IDs for review and
  projection. The application owns plan compilation and approval.

Validate retry, event, and side-effect behavior at each migrated boundary.
Persisted histories follow the conventions of the system that wrote them.
[Adapter portability](adapter-portability.md) · [Recovery cases](hard-cases.md)
