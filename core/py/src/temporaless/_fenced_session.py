from __future__ import annotations

import asyncio
import contextlib
import hashlib
from datetime import datetime, timedelta
from typing import Any

from google.protobuf.duration_pb2 import Duration

from temporaless.execution import (
    ExecutionFenceError,
    FencedExecutionStore,
    FencedRunProtectedError,
    is_fenced_coordination_error,
    validate_apply_execution_mutations_response,
    validate_release_execution_response,
    validate_renew_execution_response,
)
from temporaless.storage import (
    DEFAULT_NAMESPACE,
    ActivityKey,
    DueTimer,
    EventKey,
    Store,
    TimerKey,
    WorkflowKey,
    activity_key_from_proto,
    event_key_from_proto,
    timer_key_from_proto,
    workflow_key_from_proto,
)
from temporaless.v1 import temporaless_pb2 as pb


def fenced_operation_id(
    prefix: str,
    acquisition_id: str,
    generation: int = 0,
    seq: int = 0,
) -> str:
    if generation == 0:
        raw = f"{prefix}:{acquisition_id}"
    elif seq == 0:
        raw = f"{prefix}:{acquisition_id}:g{generation}"
    else:
        raw = f"{prefix}:{acquisition_id}:g{generation}:{seq}"
    if len(raw.encode("utf-8")) <= 256:
        return raw
    short_id = hashlib.sha256(acquisition_id.encode("utf-8")).hexdigest()[:32]
    if generation == 0:
        return f"{prefix}:{short_id}"
    if seq == 0:
        return f"{prefix}:{short_id}:g{generation}"
    return f"{prefix}:{short_id}:g{generation}:{seq}"


def heartbeat_interval_seconds(lease_duration: timedelta) -> float:
    secs = lease_duration.total_seconds()
    interval = secs / 3.0
    if interval < 0.001:
        interval = max(secs / 2.0, 0.001)
    return interval


class FencedSession:
    """Manages one active fenced execution lease, background renewal heartbeat,
    deterministic operation IDs, and conditional release on orderly exit.
    """

    def __init__(
        self,
        raw_store: Store,
        fenced_store: FencedExecutionStore,
        run_key: WorkflowKey,
        lease: pb.ExecutionLease,
        lease_duration: timedelta,
    ) -> None:
        self._raw_store = raw_store
        self._fenced_store = fenced_store
        self._run_key = run_key
        self._token = pb.ExecutionToken()
        self._token.CopyFrom(lease.token)
        self._lease_duration = lease_duration
        self._op_seq = 0
        self._lost_error: BaseException | None = None
        self._body_task: asyncio.Task[Any] | None = None
        self._stop_event = asyncio.Event()
        self._renew_task: asyncio.Task[None] = asyncio.create_task(self._renew_loop())

    @property
    def token(self) -> pb.ExecutionToken:
        out = pb.ExecutionToken()
        out.CopyFrom(self._token)
        return out

    @property
    def lost_error(self) -> BaseException | None:
        return self._lost_error

    def set_body_task(self, task: asyncio.Task[Any] | None) -> None:
        self._body_task = task
        if task is not None and self._lost_error is not None and not task.done():
            task.cancel()

    def mark_lost(self, exc: BaseException) -> None:
        if self._lost_error is None:
            self._lost_error = exc
        if self._body_task is not None and not self._body_task.done():
            self._body_task.cancel()

    def _next_op_id(self, prefix: str) -> str:
        self._op_seq += 1
        return fenced_operation_id(
            prefix,
            self._token.acquisition_id,
            self._token.generation,
            self._op_seq,
        )

    async def _renew_loop(self) -> None:
        interval = heartbeat_interval_seconds(self._lease_duration)
        lease_pb = Duration()
        lease_pb.FromTimedelta(self._lease_duration)
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                return
            except TimeoutError:
                pass
            if self._stop_event.is_set() or self._lost_error is not None:
                return
            req = pb.RenewExecutionRequest(
                token=self.token,
                lease_duration=lease_pb,
                operation_id=self._next_op_id("ren"),
            )
            try:
                resp = await self._fenced_store.renew_execution(req)
                validate_renew_execution_response(req, resp)
            except asyncio.CancelledError:
                return
            except BaseException as exc:  # noqa: BLE001
                if is_fenced_coordination_error(exc):
                    self.mark_lost(exc)
                    return
                interval = max(interval / 2.0, 0.001)
                continue
            interval = heartbeat_interval_seconds(self._lease_duration)

    async def stop_renewal(self) -> None:
        self._stop_event.set()
        if not self._renew_task.done():
            self._renew_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._renew_task

    async def release(self) -> None:
        await self.stop_renewal()
        if self._lost_error is not None:
            return
        req = pb.ReleaseExecutionRequest(
            token=self.token,
            operation_id=fenced_operation_id(
                "rel",
                self._token.acquisition_id,
                self._token.generation,
                0,
            ),
        )
        try:
            resp = await self._fenced_store.release_execution(req)
            validate_release_execution_response(req, resp)
        except BaseException as exc:
            if is_fenced_coordination_error(exc):
                self.mark_lost(exc)
            raise

    async def apply_mutations(
        self,
        mutations: list[pb.ExecutionMutation],
    ) -> pb.ExecutionMutationResults:
        if self._lost_error is not None:
            raise self._lost_error
        req = pb.ApplyExecutionMutationsRequest(
            token=self.token,
            operation_id=self._next_op_id("mut"),
            mutations=mutations,
        )
        try:
            resp = await self._fenced_store.apply_execution_mutations(req)
            validate_apply_execution_mutations_response(req, resp)
            return resp.receipt.applied
        except BaseException as exc:
            if is_fenced_coordination_error(exc):
                self.mark_lost(exc)
            raise

    def store(self) -> FencedSessionStore:
        return FencedSessionStore(self)


class FencedSessionStore:
    """Store adapter routing every run mutation through ``ApplyExecutionMutations``."""

    def __init__(self, session: FencedSession) -> None:
        self._session = session

    def _ensure_in_scope(self, namespace: str, workflow_id: str, run_id: str) -> None:
        ns = namespace or DEFAULT_NAMESPACE
        run = self._session._run_key
        if ns != run.namespace or workflow_id != run.workflow_id or run_id != run.run_id:
            raise ExecutionFenceError(
                f"fenced session for {run.namespace}/{run.workflow_id}/{run.run_id} "
                f"cannot mutate {ns}/{workflow_id}/{run_id}"
            )

    async def get_workflow(self, key: WorkflowKey) -> pb.WorkflowRecord | None:
        return await self._session._raw_store.get_workflow(key)

    async def put_workflow(self, record: pb.WorkflowRecord) -> None:
        key = workflow_key_from_proto(record.key)
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        await self._session.apply_mutations([pb.ExecutionMutation(put_workflow=record)])

    async def get_latest_workflow_run(
        self, namespace: str, workflow_id: str
    ) -> pb.LatestWorkflowRunPointer | None:
        return await self._session._raw_store.get_latest_workflow_run(namespace, workflow_id)

    async def delete_workflow(self, key: WorkflowKey) -> bool:
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        applied = await self._session.apply_mutations(
            [pb.ExecutionMutation(delete_workflow=key.to_proto())]
        )
        return applied.results[0].existed

    async def delete_run(self, key: WorkflowKey) -> int:
        raise FencedRunProtectedError(
            f"tokenless delete_run is refused inside fenced session for "
            f"{key.workflow_id}/{key.run_id}"
        )

    async def get_activity(self, key: ActivityKey) -> pb.ActivityRecord | None:
        return await self._session._raw_store.get_activity(key)

    async def put_activity(self, record: pb.ActivityRecord) -> None:
        key = activity_key_from_proto(record.key)
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        await self._session.apply_mutations([pb.ExecutionMutation(put_activity=record)])

    async def list_activities(self, key: WorkflowKey) -> list[pb.ActivityRecord]:
        return await self._session._raw_store.list_activities(key)

    async def delete_activity(self, key: ActivityKey) -> bool:
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        applied = await self._session.apply_mutations(
            [pb.ExecutionMutation(delete_activity=key.to_proto())]
        )
        return applied.results[0].existed

    async def get_timer(self, key: TimerKey) -> pb.TimerRecord | None:
        return await self._session._raw_store.get_timer(key)

    async def put_timer(self, record: pb.TimerRecord) -> None:
        key = timer_key_from_proto(record.key)
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        await self._session.apply_mutations([pb.ExecutionMutation(put_timer=record)])

    async def list_timers(self, key: WorkflowKey, status: pb.TimerStatus) -> list[pb.TimerRecord]:
        return await self._session._raw_store.list_timers(key, status)

    async def delete_timer(self, key: TimerKey) -> bool:
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        applied = await self._session.apply_mutations(
            [pb.ExecutionMutation(delete_timer=key.to_proto())]
        )
        return applied.results[0].existed

    async def get_event(self, key: EventKey) -> pb.EventRecord | None:
        return await self._session._raw_store.get_event(key)

    async def put_event(self, record: pb.EventRecord) -> None:
        key = event_key_from_proto(record.key)
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        await self._session.apply_mutations([pb.ExecutionMutation(put_event=record)])

    async def list_events(self, key: WorkflowKey) -> list[pb.EventRecord]:
        return await self._session._raw_store.list_events(key)

    async def delete_event(self, key: EventKey) -> bool:
        self._ensure_in_scope(key.namespace, key.workflow_id, key.run_id)
        applied = await self._session.apply_mutations(
            [pb.ExecutionMutation(delete_event=key.to_proto())]
        )
        return applied.results[0].existed

    async def due_timers(self, namespace: str, now: datetime) -> list[DueTimer]:
        return await self._session._raw_store.due_timers(namespace, now)
