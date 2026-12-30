from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import opendal
import pytest
import uvicorn
from connectrpc.code import Code
from connectrpc.errors import ConnectError
from google.protobuf import json_format
from google.protobuf.any_pb2 import Any as ProtoAny
from google.protobuf.duration_pb2 import Duration
from google.protobuf.timestamp_pb2 import Timestamp
from google.protobuf.wrappers_pb2 import StringValue
from protovalidate import ValidationError, validate

from temporaless.connectstore import (
    ConnectQueryStore,
    ConnectStore,
    RecordStoreService,
    asgi_application,
)
from temporaless.execution import (
    MAX_EXECUTION_GENERATION,
    ExecutionBusyError,
    ExecutionFenceError,
    FencedExecutionUnsupportedError,
    FencedRunProtectedError,
    GenerationExhaustedError,
    OperationConflictError,
    RunRetiredError,
    StoreIncarnationMismatchError,
    TerminalImmutableError,
)
from temporaless.fenced_store import SQLiteStore, TransactionalStore
from temporaless.storage import (
    ACTIVITY_RECORD_SCHEMA_VERSION,
    EVENT_RECORD_SCHEMA_VERSION,
    SLEEP_TIMER_KIND,
    TIMER_RECORD_SCHEMA_VERSION,
    WORKFLOW_RECORD_SCHEMA_VERSION,
    ActivityKey,
    EventDeliveryConflictError,
    EventKey,
    OpenDALStore,
    TimerKey,
    WorkflowKey,
    deliver_event,
)
from temporaless.v1 import temporaless_pb2 as pb
from temporaless.workflow import (
    ActivityError,
    ActivityOptions,
    EventPendingError,
    Options,
    RetryPolicy,
    TimerPendingError,
    run,
)

CASES = json.loads(
    (Path(__file__).resolve().parents[3] / "testdata/fenced-execution-contract.json").read_text()
)


class _ControlledClock:
    def __init__(self, start: datetime | None = None) -> None:
        self.now = start or datetime(2026, 10, 1, 12, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def _pack_string(value: str) -> ProtoAny:
    packed = ProtoAny()
    packed.Pack(StringValue(value=value), deterministic=True)
    return packed


def _ts(dt: datetime) -> Timestamp:
    ts = Timestamp()
    ts.FromDatetime(dt)
    return ts


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_shared_fenced_contract(case):
    message = json_format.ParseDict(case["message"], getattr(pb, case["type"])())
    if case["valid"]:
        validate(message)
    else:
        with pytest.raises(ValidationError):
            validate(message)


@pytest.mark.parametrize("claims", [False, True])
@pytest.mark.parametrize("empty", [False, True])
async def test_runtime_refuses_fencing_without_entering_store_or_body(tmp_path, claims, empty):
    class UnreadableStore(OpenDALStore):
        async def get_workflow(self, key):
            raise AssertionError("unsupported fencing entered the store")

    store = UnreadableStore(opendal.AsyncOperator("fs", root=str(tmp_path)))
    options = Options(
        workflow_id="workflow", run_id="run", fenced_execution=pb.FencedExecutionOptions()
    )
    if not empty:
        options.fenced_execution.CopyFrom(
            pb.FencedExecutionOptions(
                owner_id="worker", acquisition_id="invocation", lease_duration=Duration(seconds=30)
            )
        )
    if claims:
        options.claim_owner_id = "worker"

    async def body(_workflow, _request):
        raise AssertionError("unsupported fencing entered the body")

    with pytest.raises(FencedExecutionUnsupportedError):
        await run(store, options, StringValue(), StringValue, body)
    assert list(tmp_path.rglob("*.binpb")) == []


@pytest.mark.parametrize(
    "method,request_type",
    [
        ("acquire_execution", pb.AcquireExecutionRequest),
        ("renew_execution", pb.RenewExecutionRequest),
        ("release_execution", pb.ReleaseExecutionRequest),
        ("apply_execution_mutations", pb.ApplyExecutionMutationsRequest),
        ("get_execution_operation", pb.GetExecutionOperationRequest),
    ],
)
async def test_reserved_rpc_never_falls_through_to_legacy_store(tmp_path, method, request_type):
    store = OpenDALStore(opendal.AsyncOperator("fs", root=str(tmp_path)))
    service = RecordStoreService(store)
    response = await service.get_store_capabilities(pb.GetStoreCapabilitiesRequest(), None)
    assert response.fenced_execution_capability == pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED
    assert response.fenced_execution_store_incarnation == ""
    with pytest.raises(ConnectError) as captured:
        await getattr(service, method)(request_type(), None)
    assert captured.value.code == Code.UNIMPLEMENTED
    assert list(tmp_path.rglob("*.binpb")) == []


@pytest.mark.parametrize(
    "capability,incarnation,expected,rejected",
    [
        (0, "", pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED, False),
        (1, "", pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED, False),
        (2, "", None, True),
        (2, "inc-1", pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS, False),
        (99, "inc-1", None, True),
    ],
)
async def test_remote_capability_validation(capability, incarnation, expected, rejected):
    class Client:
        async def get_store_capabilities(self, _request):
            return pb.GetStoreCapabilitiesResponse(
                fenced_execution_capability=capability,
                fenced_execution_store_incarnation=incarnation,
            )

    store = ConnectStore(Client())  # type: ignore[arg-type]
    if rejected:
        with pytest.raises(FencedExecutionUnsupportedError):
            await store.fenced_execution_capability()
    else:
        assert await store.fenced_execution_capability() == expected


@pytest.fixture(params=["memory", "sqlite-memory", "sqlite-file"])
async def qualified_store(request, tmp_path):
    clock = _ControlledClock()
    kind = request.param
    store: TransactionalStore | SQLiteStore
    if kind == "memory":
        store = TransactionalStore(store_incarnation="inc-qual", clock=clock)
    elif kind == "sqlite-memory":
        store = SQLiteStore(":memory:", store_incarnation="inc-qual", clock=clock)
    else:
        store = SQLiteStore(tmp_path / "fenced.sqlite", store_incarnation="inc-qual", clock=clock)
    try:
        yield store, clock
    finally:
        if isinstance(store, SQLiteStore):
            await store.close()


async def test_qualified_store_acquire_takeover_and_split_brain(qualified_store):
    store, clock = qualified_store
    caps = await store.get_store_capabilities(pb.GetStoreCapabilitiesRequest())
    assert caps.fenced_execution_capability == pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS
    assert caps.fenced_execution_store_incarnation == "inc-qual"

    run_key = WorkflowKey(workflow_id="orders", run_id="run-1")

    # Store incarnation mismatch fails closed.
    with pytest.raises(StoreIncarnationMismatchError):
        await store.acquire_execution(
            pb.AcquireExecutionRequest(
                key=run_key.to_proto(),
                options=pb.FencedExecutionOptions(
                    owner_id="worker-a",
                    acquisition_id="acq-bad-inc",
                    lease_duration=Duration(seconds=30),
                ),
                operation_id="op-bad-inc",
                store_incarnation="inc-wrong",
            )
        )

    # First holder A acquires gen 1.
    acq_a = await store.acquire_execution(
        pb.AcquireExecutionRequest(
            key=run_key.to_proto(),
            options=pb.FencedExecutionOptions(
                owner_id="worker-a",
                acquisition_id="acq-a",
                lease_duration=Duration(seconds=30),
            ),
            operation_id="op-acq-a",
            store_incarnation="inc-qual",
        )
    )
    token_a = acq_a.receipt.acquired.token
    assert token_a.generation == 1

    # Live holder blocks challengers, even with the same owner_id.
    for owner in ("worker-b", "worker-a"):
        with pytest.raises(ExecutionBusyError):
            await store.acquire_execution(
                pb.AcquireExecutionRequest(
                    key=run_key.to_proto(),
                    options=pb.FencedExecutionOptions(
                        owner_id=owner,
                        acquisition_id=f"acq-challenger-{owner}",
                        lease_duration=Duration(seconds=30),
                    ),
                    operation_id=f"op-challenger-{owner}",
                    store_incarnation="inc-qual",
                )
            )

    # Expire A's lease -> automatic fenced takeover by B at gen 2.
    clock.advance(timedelta(seconds=30))
    acq_b = await store.acquire_execution(
        pb.AcquireExecutionRequest(
            key=run_key.to_proto(),
            options=pb.FencedExecutionOptions(
                owner_id="worker-b",
                acquisition_id="acq-b",
                lease_duration=Duration(seconds=30),
            ),
            operation_id="op-acq-b",
            store_incarnation="inc-qual",
        )
    )
    token_b = acq_b.receipt.acquired.token
    assert token_b.generation == 2

    # Stale holder A is rejected on Renew, Release, and ApplyExecutionMutations.
    with pytest.raises(ExecutionFenceError):
        await store.renew_execution(
            pb.RenewExecutionRequest(
                token=token_a,
                lease_duration=Duration(seconds=30),
                operation_id="op-stale-renew",
            )
        )
    with pytest.raises(ExecutionFenceError):
        await store.release_execution(
            pb.ReleaseExecutionRequest(token=token_a, operation_id="op-stale-release")
        )
    with pytest.raises(ExecutionFenceError):
        await store.apply_execution_mutations(
            pb.ApplyExecutionMutationsRequest(
                token=token_a,
                operation_id="op-stale-mut",
                mutations=[
                    pb.ExecutionMutation(
                        put_workflow=pb.WorkflowRecord(
                            schema_version=WORKFLOW_RECORD_SCHEMA_VERSION,
                            key=run_key.to_proto(),
                            workflow_type="workflow:test",
                            status=pb.WORKFLOW_STATUS_FAILED,
                            created_at=_ts(clock.now),
                            completed_at=_ts(clock.now),
                        )
                    )
                ],
            )
        )

    # Successor B commits, renews, releases; generation tombstone never resets.
    await store.apply_execution_mutations(
        pb.ApplyExecutionMutationsRequest(
            token=token_b,
            operation_id="op-b-complete",
            mutations=[
                pb.ExecutionMutation(
                    put_workflow=pb.WorkflowRecord(
                        schema_version=WORKFLOW_RECORD_SCHEMA_VERSION,
                        key=run_key.to_proto(),
                        workflow_type="workflow:test",
                        status=pb.WORKFLOW_STATUS_COMPLETED,
                        result=_pack_string("winner-b"),
                        created_at=_ts(clock.now),
                        completed_at=_ts(clock.now),
                    )
                )
            ],
        )
    )
    await store.renew_execution(
        pb.RenewExecutionRequest(
            token=token_b, lease_duration=Duration(seconds=45), operation_id="op-b-renew"
        )
    )
    await store.release_execution(
        pb.ReleaseExecutionRequest(token=token_b, operation_id="op-b-release")
    )

    acq_c = await store.acquire_execution(
        pb.AcquireExecutionRequest(
            key=run_key.to_proto(),
            options=pb.FencedExecutionOptions(
                owner_id="worker-c",
                acquisition_id="acq-c",
                lease_duration=Duration(seconds=30),
            ),
            operation_id="op-acq-c",
            store_incarnation="inc-qual",
        )
    )
    assert acq_c.receipt.acquired.token.generation == 3


async def test_qualified_store_receipts_legacy_exclusion_immutability_and_events(qualified_store):
    store, clock = qualified_store
    run_key = WorkflowKey(workflow_id="orders", run_id="run-prot")

    # Read-only missing lookup grants no authority.
    missing = await store.get_execution_operation(
        pb.GetExecutionOperationRequest(
            key=run_key.to_proto(),
            store_incarnation="inc-qual",
            operation_id="op-acq",
        )
    )
    assert not missing.found

    acq_req = pb.AcquireExecutionRequest(
        key=run_key.to_proto(),
        options=pb.FencedExecutionOptions(
            owner_id="worker-a",
            acquisition_id="acq-1",
            lease_duration=Duration(seconds=30),
        ),
        operation_id="op-acq",
        store_incarnation="inc-qual",
    )
    first = await store.acquire_execution(acq_req)
    clock.advance(timedelta(seconds=5))
    replay = await store.acquire_execution(acq_req)
    assert first.receipt == replay.receipt

    # Conflicting request with same operation_id fails with OperationConflictError.
    with pytest.raises(OperationConflictError):
        await store.acquire_execution(
            pb.AcquireExecutionRequest(
                key=run_key.to_proto(),
                options=pb.FencedExecutionOptions(
                    owner_id="worker-a",
                    acquisition_id="acq-different",
                    lease_duration=Duration(seconds=30),
                ),
                operation_id="op-acq",
                store_incarnation="inc-qual",
            )
        )

    token = first.receipt.acquired.token
    # Cross-RPC conflict on same operation_id.
    with pytest.raises(OperationConflictError):
        await store.release_execution(
            pb.ReleaseExecutionRequest(token=token, operation_id="op-acq")
        )

    # Seed IN_PROGRESS workflow and COMPLETED activity.
    act_key = ActivityKey(workflow_id="orders", run_id="run-prot", activity_id="charge")
    wf_rec = pb.WorkflowRecord(
        schema_version=WORKFLOW_RECORD_SCHEMA_VERSION,
        key=run_key.to_proto(),
        workflow_type="workflow:test",
        status=pb.WORKFLOW_STATUS_IN_PROGRESS,
        created_at=_ts(clock.now),
    )
    act_done = pb.ActivityRecord(
        schema_version=ACTIVITY_RECORD_SCHEMA_VERSION,
        key=act_key.to_proto(),
        activity_type="activity:test",
        status=pb.ACTIVITY_STATUS_COMPLETED,
        result=_pack_string("ok"),
        created_at=_ts(clock.now),
        completed_at=_ts(clock.now),
    )
    await store.apply_execution_mutations(
        pb.ApplyExecutionMutationsRequest(
            token=token,
            operation_id="op-seed",
            mutations=[
                pb.ExecutionMutation(put_workflow=wf_rec),
                pb.ExecutionMutation(put_activity=act_done),
            ],
        )
    )

    # Tokenless legacy mutations are refused on fenced-protected runs.
    with pytest.raises(FencedRunProtectedError):
        await store.put_workflow(wf_rec)
    with pytest.raises(FencedRunProtectedError):
        await store.delete_workflow(run_key)
    with pytest.raises(FencedRunProtectedError):
        await store.put_activity(act_done)
    with pytest.raises(FencedRunProtectedError):
        await store.delete_activity(act_key)
    timer_key = TimerKey(workflow_id="orders", run_id="run-prot", timer_id="t1")
    with pytest.raises(FencedRunProtectedError):
        await store.put_timer(
            pb.TimerRecord(
                schema_version=TIMER_RECORD_SCHEMA_VERSION,
                key=timer_key.to_proto(),
                timer_kind=SLEEP_TIMER_KIND,
                status=pb.TIMER_STATUS_SCHEDULED,
                fire_at=_ts(clock.now + timedelta(minutes=1)),
                created_at=_ts(clock.now),
            )
        )
    with pytest.raises(FencedRunProtectedError):
        await store.delete_timer(timer_key)
    ev_key = EventKey(workflow_id="orders", run_id="run-prot", event_id="approval")
    with pytest.raises(FencedRunProtectedError):
        await store.put_event(
            pb.EventRecord(
                schema_version=EVENT_RECORD_SCHEMA_VERSION,
                key=ev_key.to_proto(),
                payload=_pack_string("yes"),
                received_at=_ts(clock.now),
            )
        )
    with pytest.raises(FencedRunProtectedError):
        await store.delete_event(ev_key)
    with pytest.raises(FencedRunProtectedError):
        await store.delete_run(run_key)

    # External DeliverEvent succeeds cleanly (create -> idempotent -> conflict).
    assert (
        await deliver_event(store, ev_key, StringValue(value="approved"))
        == pb.EVENT_DELIVERY_DISPOSITION_CREATED
    )
    assert (
        await deliver_event(store, ev_key, StringValue(value="approved"))
        == pb.EVENT_DELIVERY_DISPOSITION_IDEMPOTENT
    )
    with pytest.raises(EventDeliveryConflictError):
        await deliver_event(store, ev_key, StringValue(value="rejected"))

    # Atomic rollback: mutation 0 puts a timer, mutation 1 overwrites terminal -> BOTH roll back!
    with pytest.raises(TerminalImmutableError):
        await store.apply_execution_mutations(
            pb.ApplyExecutionMutationsRequest(
                token=token,
                operation_id="op-rollback",
                mutations=[
                    pb.ExecutionMutation(
                        put_timer=pb.TimerRecord(
                            schema_version=TIMER_RECORD_SCHEMA_VERSION,
                            key=timer_key.to_proto(),
                            timer_kind=SLEEP_TIMER_KIND,
                            status=pb.TIMER_STATUS_SCHEDULED,
                            fire_at=_ts(clock.now + timedelta(minutes=1)),
                            created_at=_ts(clock.now),
                        )
                    ),
                    pb.ExecutionMutation(put_activity=act_done),
                ],
            )
        )
    assert await store.get_timer(timer_key) is None

    # Complete workflow, release, verify Sweep refuses fenced-protected run.
    await store.apply_execution_mutations(
        pb.ApplyExecutionMutationsRequest(
            token=token,
            operation_id="op-done",
            mutations=[
                pb.ExecutionMutation(
                    put_workflow=pb.WorkflowRecord(
                        schema_version=WORKFLOW_RECORD_SCHEMA_VERSION,
                        key=run_key.to_proto(),
                        workflow_type="workflow:test",
                        status=pb.WORKFLOW_STATUS_COMPLETED,
                        result=_pack_string("done"),
                        created_at=_ts(clock.now),
                        completed_at=_ts(clock.now),
                    )
                )
            ],
        )
    )
    await store.release_execution(pb.ReleaseExecutionRequest(token=token, operation_id="op-rel"))
    with pytest.raises(FencedRunProtectedError):
        await store.sweep("default", clock.now + timedelta(hours=2), timedelta(hours=1))

    # Read-only receipt lookup succeeds and wrong incarnation fails closed.
    got_op = await store.get_execution_operation(
        pb.GetExecutionOperationRequest(
            key=run_key.to_proto(), store_incarnation="inc-qual", operation_id="op-acq"
        )
    )
    assert got_op.found and got_op.receipt.acquired.token.generation == 1
    with pytest.raises(StoreIncarnationMismatchError):
        await store.get_execution_operation(
            pb.GetExecutionOperationRequest(
                key=run_key.to_proto(), store_incarnation="inc-other", operation_id="op-acq"
            )
        )

    # RetireRun blocks future AcquireExecution and DeliverEvent.
    await store.retire_run(run_key)
    with pytest.raises(RunRetiredError):
        await store.acquire_execution(
            pb.AcquireExecutionRequest(
                key=run_key.to_proto(),
                options=pb.FencedExecutionOptions(
                    owner_id="worker-x",
                    acquisition_id="acq-x",
                    lease_duration=Duration(seconds=30),
                ),
                operation_id="op-retired-acq",
                store_incarnation="inc-qual",
            )
        )
    with pytest.raises(RunRetiredError):
        await deliver_event(
            store,
            EventKey(workflow_id="orders", run_id="run-prot", event_id="late"),
            StringValue(value="late"),
        )

    # Generation exhaustion fails closed.
    exhaust_key = WorkflowKey(workflow_id="orders", run_id="run-exhaust")
    store.set_generation_for_testing(exhaust_key, MAX_EXECUTION_GENERATION)
    with pytest.raises(GenerationExhaustedError):
        await store.acquire_execution(
            pb.AcquireExecutionRequest(
                key=exhaust_key.to_proto(),
                options=pb.FencedExecutionOptions(
                    owner_id="worker-z",
                    acquisition_id="acq-z",
                    lease_duration=Duration(seconds=30),
                ),
                operation_id="op-exhaust",
                store_incarnation="inc-qual",
            )
        )


async def test_sqlite_store_persists_incarnation_and_fences_across_reopen(tmp_path):
    db_file = tmp_path / "durable.sqlite"
    clock = _ControlledClock()
    run_key = WorkflowKey(workflow_id="persist", run_id="r1")

    store1 = SQLiteStore(db_file, clock=clock)
    incarnation = store1.store_incarnation
    acq1 = await store1.acquire_execution(
        pb.AcquireExecutionRequest(
            key=run_key.to_proto(),
            options=pb.FencedExecutionOptions(
                owner_id="proc-1",
                acquisition_id="acq-1",
                lease_duration=Duration(seconds=30),
            ),
            operation_id="op-acq-1",
            store_incarnation=incarnation,
        )
    )
    assert acq1.receipt.acquired.token.generation == 1
    await store1.close()

    # Reopen preserves exact incarnation and refuses conflicting incarnation override.
    with pytest.raises(StoreIncarnationMismatchError):
        SQLiteStore(db_file, store_incarnation="inc-impostor", clock=clock)

    store2 = SQLiteStore(db_file, clock=clock)
    try:
        assert store2.store_incarnation == incarnation
        # Live lease survived reopen!
        with pytest.raises(ExecutionBusyError):
            await store2.acquire_execution(
                pb.AcquireExecutionRequest(
                    key=run_key.to_proto(),
                    options=pb.FencedExecutionOptions(
                        owner_id="proc-2",
                        acquisition_id="acq-2",
                        lease_duration=Duration(seconds=30),
                    ),
                    operation_id="op-acq-2-busy",
                    store_incarnation=incarnation,
                )
            )
        # Expire lease -> takeover increments generation to 2!
        clock.advance(timedelta(seconds=35))
        acq2 = await store2.acquire_execution(
            pb.AcquireExecutionRequest(
                key=run_key.to_proto(),
                options=pb.FencedExecutionOptions(
                    owner_id="proc-2",
                    acquisition_id="acq-2",
                    lease_duration=Duration(seconds=30),
                ),
                operation_id="op-acq-2",
                store_incarnation=incarnation,
            )
        )
        assert acq2.receipt.acquired.token.generation == 2
    finally:
        await store2.close()


async def test_runtime_fenced_takeover_and_split_brain_exclusion(qualified_store):
    base, clock = qualified_store
    unpause_a = asyncio.Event()

    class PauseRenewWrapper:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        async def get_store_capabilities(self, req):
            return await self._inner.get_store_capabilities(req)

        async def acquire_execution(self, req):
            return await self._inner.acquire_execution(req)

        async def renew_execution(self, req):
            if req.token.owner_id == "worker-a":
                await unpause_a.wait()
            return await self._inner.renew_execution(req)

        async def release_execution(self, req):
            return await self._inner.release_execution(req)

        async def apply_execution_mutations(self, req):
            return await self._inner.apply_execution_mutations(req)

        async def get_execution_operation(self, req):
            return await self._inner.get_execution_operation(req)

    store: Any = PauseRenewWrapper(base)
    run_key = WorkflowKey(workflow_id="rt-qual", run_id="run-1")
    a_started = asyncio.Event()
    a_resume = asyncio.Event()
    b_started = asyncio.Event()
    b_finish = asyncio.Event()
    step1_calls = 0

    async def body_a(wf, req: StringValue) -> StringValue:
        nonlocal step1_calls

        async def step1(x: StringValue) -> StringValue:
            nonlocal step1_calls
            step1_calls += 1
            return StringValue(value=f"step1:{x.value}")

        s1 = await wf.execute_activity(
            ActivityOptions(activity_id="step-1"), req, StringValue, step1
        )
        a_started.set()
        await a_resume.wait()

        async def stale_step2(_x: StringValue) -> StringValue:
            return StringValue(value="stale-a")

        await wf.execute_activity(
            ActivityOptions(activity_id="step-2"), s1, StringValue, stale_step2
        )
        return StringValue(value="stale-terminal-a")

    task_a = asyncio.create_task(
        run(
            store,
            Options(
                workflow_id=run_key.workflow_id,
                run_id=run_key.run_id,
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="worker-a",
                    acquisition_id="acq-a",
                    lease_duration=Duration(seconds=30),
                ),
            ),
            StringValue(value="payload"),
            StringValue,
            body_a,
        )
    )
    await asyncio.wait_for(a_started.wait(), 5)

    # 1. Live holder A blocks concurrent challenger.
    async def challenger_body(_wf, _req: StringValue) -> StringValue:
        raise AssertionError("challenger must not enter body while A is live")

    with pytest.raises(ExecutionBusyError):
        await run(
            store,
            Options(
                workflow_id=run_key.workflow_id,
                run_id=run_key.run_id,
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="worker-c",
                    acquisition_id="acq-c",
                    lease_duration=Duration(seconds=30),
                ),
            ),
            StringValue(value="payload"),
            StringValue,
            challenger_body,
        )

    # 2. Expire A's lease -> automatic fenced takeover by B!
    clock.advance(timedelta(seconds=35))

    async def body_b(wf, req: StringValue) -> StringValue:
        nonlocal step1_calls

        async def step1_should_replay(_x: StringValue) -> StringValue:
            nonlocal step1_calls
            step1_calls += 1
            return StringValue(value="unexpected-rerun")

        s1 = await wf.execute_activity(
            ActivityOptions(activity_id="step-1"), req, StringValue, step1_should_replay
        )
        b_started.set()
        await b_finish.wait()

        async def step2(x: StringValue) -> StringValue:
            return StringValue(value=f"winner-b:{x.value}")

        return await wf.execute_activity(
            ActivityOptions(activity_id="step-2"), s1, StringValue, step2
        )

    task_b = asyncio.create_task(
        run(
            store,
            Options(
                workflow_id=run_key.workflow_id,
                run_id=run_key.run_id,
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="worker-b",
                    acquisition_id="acq-b",
                    lease_duration=Duration(seconds=30),
                ),
            ),
            StringValue(value="payload"),
            StringValue,
            body_b,
        )
    )
    await asyncio.wait_for(b_started.wait(), 5)

    # 3. Resume paused stale holder A while B owns gen 2 -> A aborts with ExecutionFenceError!
    unpause_a.set()
    a_resume.set()
    with pytest.raises(ExecutionFenceError):
        await task_a

    # Workflow MUST remain IN_PROGRESS (NOT FAILED!) and B's lease MUST remain held!
    mid_wf = await base.get_workflow(run_key)
    assert mid_wf is not None and mid_wf.status == pb.WORKFLOW_STATUS_IN_PROGRESS
    with pytest.raises(ExecutionBusyError):
        await run(
            store,
            Options(
                workflow_id=run_key.workflow_id,
                run_id=run_key.run_id,
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="worker-d",
                    acquisition_id="acq-d",
                    lease_duration=Duration(seconds=30),
                ),
            ),
            StringValue(value="payload"),
            StringValue,
            challenger_body,
        )

    # 4. B finishes cleanly without re-executing step-1.
    b_finish.set()
    result_b = await task_b
    assert result_b.value == "winner-b:step1:payload"
    assert step1_calls == 1

    # 5. Terminal replay stays read-only.
    replayed = await run(
        store,
        Options(
            workflow_id=run_key.workflow_id,
            run_id=run_key.run_id,
            fenced_execution=pb.FencedExecutionOptions(
                owner_id="worker-replay",
                acquisition_id="acq-replay",
                lease_duration=Duration(seconds=30),
            ),
        ),
        StringValue(value="payload"),
        StringValue,
        challenger_body,
    )
    assert replayed.value == "winner-b:step1:payload"


async def test_runtime_fenced_heartbeat_renewal_and_primitives():
    # Real wall-clock heartbeat renewal keeps a 250ms workflow alive across a 90ms lease.
    store = TransactionalStore()
    started = asyncio.Event()

    async def long_body(_wf, req: StringValue) -> StringValue:
        started.set()
        await asyncio.sleep(0.25)
        return StringValue(value=f"alive:{req.value}")

    task = asyncio.create_task(
        run(
            store,
            Options(
                workflow_id="hb-wf",
                run_id="r1",
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="worker-hb",
                    acquisition_id="acq-hb",
                    lease_duration=Duration(nanos=90_000_000),
                ),
            ),
            StringValue(value="ok"),
            StringValue,
            long_body,
        )
    )
    await asyncio.wait_for(started.wait(), 2)
    await asyncio.sleep(0.14)

    async def fail_body(_wf, _req: StringValue) -> StringValue:
        raise AssertionError("challenger must remain blocked by heartbeat renewal")

    with pytest.raises(ExecutionBusyError):
        await run(
            store,
            Options(
                workflow_id="hb-wf",
                run_id="r1",
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="worker-other",
                    acquisition_id="acq-other",
                    lease_duration=Duration(nanos=90_000_000),
                ),
            ),
            StringValue(value="ok"),
            StringValue,
            fail_body,
        )
    res = await task
    assert res.value == "alive:ok"

    # Sleep + external DeliverEvent + durable activity retry under fenced execution.
    attempts = 0
    run_key = WorkflowKey(workflow_id="fenced-prims", run_id="r1")
    ev_key = EventKey(workflow_id="fenced-prims", run_id="r1", event_id="sig")

    async def prim_body(wf, _req: StringValue) -> StringValue:
        await wf.sleep("nap", timedelta(milliseconds=20))
        sig = await wf.wait_event("sig", StringValue)

        async def flaky(x: StringValue) -> StringValue:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ActivityError("transient", "retry me")
            return StringValue(value=f"done:{x.value}")

        return await wf.execute_activity(
            ActivityOptions(
                activity_id="flaky",
                retry_timer_id="retry-flaky",
                retry_policy=RetryPolicy(
                    maximum_attempts=2,
                    initial_interval=Duration(nanos=20_000_000),
                    backoff_coefficient=1.0,
                    durable_backoff_threshold=Duration(nanos=10_000_000),
                ),
            ),
            sig,
            StringValue,
            flaky,
        )

    def opts(acq: str) -> Options:
        return Options(
            workflow_id=run_key.workflow_id,
            run_id=run_key.run_id,
            fenced_execution=pb.FencedExecutionOptions(
                owner_id="worker-1",
                acquisition_id=acq,
                lease_duration=Duration(seconds=30),
            ),
        )

    with pytest.raises(TimerPendingError):
        await run(store, opts("acq-1"), StringValue(value="x"), StringValue, prim_body)
    await asyncio.sleep(0.03)

    with pytest.raises(EventPendingError):
        await run(store, opts("acq-2"), StringValue(value="x"), StringValue, prim_body)
    await deliver_event(store, ev_key, StringValue(value="go"))

    with pytest.raises(TimerPendingError):
        await run(store, opts("acq-3"), StringValue(value="x"), StringValue, prim_body)
    await asyncio.sleep(0.03)

    final = await run(store, opts("acq-4"), StringValue(value="x"), StringValue, prim_body)
    assert final.value == "done:go"


async def test_connect_http_fenced_takeover_and_protection_e2e(tmp_path):
    clock = _ControlledClock()
    backend = SQLiteStore(
        tmp_path / "http_fenced.sqlite", store_incarnation="inc-http", clock=clock
    )
    app = asgi_application(backend)
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve())
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(0.01)
        assert server.started

        client_a = ConnectStore.from_address(f"http://127.0.0.1:{port}")
        client_b = ConnectStore.from_address(f"http://127.0.0.1:{port}")
        assert (
            await client_a.fenced_execution_capability()
            == pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS
        )

        run_key = WorkflowKey(workflow_id="http-wf", run_id="r1")
        acq_a = await client_a.acquire_execution(
            pb.AcquireExecutionRequest(
                key=run_key.to_proto(),
                options=pb.FencedExecutionOptions(
                    owner_id="node-a",
                    acquisition_id="acq-a",
                    lease_duration=Duration(seconds=30),
                ),
                operation_id="op-acq-a",
                store_incarnation="inc-http",
            )
        )
        token_a = acq_a.receipt.acquired.token
        assert token_a.generation == 1

        # Legacy tokenless mutation over HTTP is refused with FencedRunProtectedError.
        with pytest.raises(FencedRunProtectedError):
            await client_a.put_workflow(
                pb.WorkflowRecord(
                    schema_version=WORKFLOW_RECORD_SCHEMA_VERSION,
                    key=run_key.to_proto(),
                    workflow_type="workflow:test",
                    status=pb.WORKFLOW_STATUS_IN_PROGRESS,
                    created_at=_ts(clock.now),
                )
            )
        with pytest.raises(FencedRunProtectedError):
            await client_a.delete_run(run_key)

        # Live holder blocks client B.
        with pytest.raises(ExecutionBusyError):
            await client_b.acquire_execution(
                pb.AcquireExecutionRequest(
                    key=run_key.to_proto(),
                    options=pb.FencedExecutionOptions(
                        owner_id="node-b",
                        acquisition_id="acq-b-live",
                        lease_duration=Duration(seconds=30),
                    ),
                    operation_id="op-acq-b-live",
                    store_incarnation="inc-http",
                )
            )

        # Expire A -> client B executes full fenced workflow.run over HTTP!
        clock.advance(timedelta(seconds=35))

        async def body_b(wf, req: StringValue) -> StringValue:
            async def work(x: StringValue) -> StringValue:
                return StringValue(value=f"http:{x.value}")

            return await wf.execute_activity(
                ActivityOptions(activity_id="work"), req, StringValue, work
            )

        res = await run(
            client_b,
            Options(
                workflow_id=run_key.workflow_id,
                run_id=run_key.run_id,
                fenced_execution=pb.FencedExecutionOptions(
                    owner_id="node-b",
                    acquisition_id="acq-b-takeover",
                    lease_duration=Duration(seconds=30),
                ),
            ),
            StringValue(value="ok"),
            StringValue,
            body_b,
        )
        assert res.value == "http:ok"

        # Stale token A rejected on renew, release, and mutate over HTTP.
        with pytest.raises(ExecutionFenceError):
            await client_a.renew_execution(
                pb.RenewExecutionRequest(
                    token=token_a, lease_duration=Duration(seconds=30), operation_id="op-stale-ren"
                )
            )
        with pytest.raises(ExecutionFenceError):
            await client_a.release_execution(
                pb.ReleaseExecutionRequest(token=token_a, operation_id="op-stale-rel")
            )
        with pytest.raises(ExecutionFenceError):
            await client_a.apply_execution_mutations(
                pb.ApplyExecutionMutationsRequest(
                    token=token_a,
                    operation_id="op-stale-mut",
                    mutations=[pb.ExecutionMutation(delete_workflow=run_key.to_proto())],
                )
            )

        # Read-only receipt lookup over HTTP returns A's historical acquire receipt.
        op = await client_a.get_execution_operation(
            pb.GetExecutionOperationRequest(
                key=run_key.to_proto(), store_incarnation="inc-http", operation_id="op-acq-a"
            )
        )
        assert op.found and op.receipt.acquired.token.generation == 1

        # QueryStore Sweep refuses fenced-protected run cleanly.
        query = ConnectQueryStore.local(backend)
        with pytest.raises(FencedRunProtectedError):
            await query.sweep("default", datetime.now(UTC) + timedelta(hours=2), timedelta(hours=1))
    finally:
        server.should_exit = True
        with contextlib.suppress(asyncio.CancelledError):
            await serve_task
        await backend.close()
