from __future__ import annotations

import asyncio
import sqlite3
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from google.protobuf.timestamp_pb2 import Timestamp
from protovalidate import validate

from temporaless.execution import (
    DEFAULT_MAX_EXECUTION_BATCH_BYTES,
    FENCED_EXECUTION_ATOMIC_RUN_MUTATIONS,
    MAX_EXECUTION_GENERATION,
    ExecutionBusyError,
    ExecutionFenceError,
    FencedRunProtectedError,
    GenerationExhaustedError,
    OperationConflictError,
    RunRetiredError,
    StoreIncarnationMismatchError,
    TerminalImmutableError,
    execution_request_sha256,
)
from temporaless.storage import (
    CREATE_ONLY_CLAIMS,
    CREATE_ONLY_EVENT_DELIVERY,
    DEFAULT_NAMESPACE,
    ActivityKey,
    ClaimKey,
    DueTimer,
    EventDeliveryConflictError,
    EventKey,
    TimerKey,
    WorkflowKey,
    _same_event_payload,
    _should_replace_latest_pointer,
    _timestamp_from_proto,
    _validate_activity_record,
    _validate_claim_record,
    _validate_event_delivery_record,
    _validate_event_record,
    _validate_latest_workflow_run_reference,
    _validate_pointer_key,
    _validate_timer_record,
    _validate_workflow_record,
    _workflow_record_time,
    _workflow_run_order_time,
    activity_key_from_proto,
    event_key_from_proto,
    timer_key_from_proto,
    workflow_key_from_proto,
)
from temporaless.v1 import temporaless_pb2 as pb

_CONCURRENCY_WORKFLOW_ID = pb.ReservedNames().concurrency_workflow_id


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _ts_from_dt(dt: datetime) -> Timestamp:
    ts = Timestamp()
    ts.FromDatetime(dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC))
    return ts


def _ts_pair(ts: Timestamp) -> tuple[int, int]:
    return (int(ts.seconds), int(ts.nanos))


def _ts_from_pair(seconds: int, nanos: int) -> Timestamp:
    return Timestamp(seconds=seconds, nanos=nanos)


def _ts_lt(left: Timestamp, right: Timestamp) -> bool:
    return (left.seconds, left.nanos) < (right.seconds, right.nanos)


def _clone_workflow(rec: pb.WorkflowRecord) -> pb.WorkflowRecord:
    out = pb.WorkflowRecord()
    out.CopyFrom(rec)
    return out


def _clone_activity(rec: pb.ActivityRecord) -> pb.ActivityRecord:
    out = pb.ActivityRecord()
    out.CopyFrom(rec)
    return out


def _clone_timer(rec: pb.TimerRecord) -> pb.TimerRecord:
    out = pb.TimerRecord()
    out.CopyFrom(rec)
    return out


def _clone_event(rec: pb.EventRecord) -> pb.EventRecord:
    out = pb.EventRecord()
    out.CopyFrom(rec)
    return out


def _clone_claim(rec: pb.ClaimRecord) -> pb.ClaimRecord:
    out = pb.ClaimRecord()
    out.CopyFrom(rec)
    return out


def _clone_pointer(ptr: pb.LatestWorkflowRunPointer) -> pb.LatestWorkflowRunPointer:
    out = pb.LatestWorkflowRunPointer()
    out.CopyFrom(ptr)
    return out


def _clone_receipt(receipt: pb.ExecutionOperationReceipt) -> pb.ExecutionOperationReceipt:
    out = pb.ExecutionOperationReceipt()
    out.CopyFrom(receipt)
    return out


def _clone_token(token: pb.ExecutionToken) -> pb.ExecutionToken:
    out = pb.ExecutionToken()
    out.CopyFrom(token)
    return out


def _is_terminal_workflow(status: int) -> bool:
    return status in (pb.WORKFLOW_STATUS_COMPLETED, pb.WORKFLOW_STATUS_FAILED)


def _is_terminal_activity(status: int) -> bool:
    return status in (pb.ACTIVITY_STATUS_COMPLETED, pb.ACTIVITY_STATUS_FAILED)


def _status_has_latest_pointer(status: pb.WorkflowStatus) -> bool:
    return status in (
        pb.WORKFLOW_STATUS_IN_PROGRESS,
        pb.WORKFLOW_STATUS_COMPLETED,
        pb.WORKFLOW_STATUS_FAILED,
    )


def _compute_expiry(lease_duration: Any, now: datetime) -> tuple[Timestamp, Timestamp]:
    try:
        delta = lease_duration.ToTimedelta()
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"invalid lease_duration: {exc}") from exc
    if delta <= timedelta(0):
        raise ValueError("lease_duration must be positive")
    try:
        expires_dt = now + delta
    except OverflowError as exc:
        raise ValueError("lease_duration overflows timestamp range") from exc
    observed_ts = _ts_from_dt(now)
    expires_ts = _ts_from_dt(expires_dt)
    if not _ts_lt(observed_ts, expires_ts):
        raise ValueError("lease_duration must advance expiration past observed time")
    return observed_ts, expires_ts


def _validate_mutation_payload(mutation: pb.ExecutionMutation, run_key: WorkflowKey) -> None:
    which = mutation.WhichOneof("mutation")
    if which == "put_workflow":
        key = _validate_workflow_record(mutation.put_workflow)
        if key != run_key:
            raise ValueError("put_workflow key crosses execution token run")
    elif which == "put_activity":
        key = _validate_activity_record(mutation.put_activity, expected_run=run_key)
        _ = key
    elif which == "put_timer":
        key = _validate_timer_record(mutation.put_timer, expected_run=run_key)
        _ = key
    elif which == "put_event":
        key = _validate_event_record(mutation.put_event, expected_run=run_key)
        _ = key
    elif which == "delete_workflow":
        key = workflow_key_from_proto(mutation.delete_workflow)
        key.validate()
        if key != run_key:
            raise ValueError("delete_workflow key crosses execution token run")
    elif which == "delete_activity":
        key = activity_key_from_proto(mutation.delete_activity)
        key.validate()
        if (
            key.namespace != run_key.namespace
            or key.workflow_id != run_key.workflow_id
            or key.run_id != run_key.run_id
        ):
            raise ValueError("delete_activity key crosses execution token run")
    elif which == "delete_timer":
        key = timer_key_from_proto(mutation.delete_timer)
        key.validate()
        if (
            key.namespace != run_key.namespace
            or key.workflow_id != run_key.workflow_id
            or key.run_id != run_key.run_id
        ):
            raise ValueError("delete_timer key crosses execution token run")
    elif which == "delete_event":
        key = event_key_from_proto(mutation.delete_event)
        key.validate()
        if (
            key.namespace != run_key.namespace
            or key.workflow_id != run_key.workflow_id
            or key.run_id != run_key.run_id
        ):
            raise ValueError("delete_event key crosses execution token run")
    else:
        raise ValueError("mutation variant is required")


def _build_latest_pointer(
    existing: pb.LatestWorkflowRunPointer | None,
    record: pb.WorkflowRecord,
    now: datetime,
) -> pb.LatestWorkflowRunPointer | None:
    if not _status_has_latest_pointer(record.status):
        return None
    record_time = _workflow_record_time(record)
    run_order_time = _workflow_run_order_time(record, record_time)
    if existing is not None and not _should_replace_latest_pointer(
        existing, run_order_time, record_time
    ):
        return None
    return pb.LatestWorkflowRunPointer(
        key=record.key,
        status=record.status,
        record_time=_ts_from_dt(record_time),
        updated_at=_ts_from_dt(now),
        run_order_time=_ts_from_dt(run_order_time),
    )


@dataclass
class _RunFenceState:
    protected: bool = False
    retired: bool = False
    generation: int = 0
    held: bool = False
    owner_id: str = ""
    acquisition_id: str = ""
    observed_at: Timestamp | None = None
    expires_at: Timestamp | None = None


@dataclass
class _StoredOperation:
    request_sha256: bytes
    receipt: pb.ExecutionOperationReceipt


class TransactionalStore:
    """In-memory single-transaction atomic store qualified for
    ``FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS``.
    """

    def __init__(
        self,
        *,
        store_incarnation: str | None = None,
        clock: Callable[[], datetime] = _utc_now,
        max_batch_bytes: int = DEFAULT_MAX_EXECUTION_BATCH_BYTES,
    ) -> None:
        self._incarnation = store_incarnation or f"inc_{uuid.uuid4()}"
        self._clock = clock
        self._max_batch_bytes = max_batch_bytes
        self._lock = threading.Lock()

        self._workflows: dict[WorkflowKey, pb.WorkflowRecord] = {}
        self._activities: dict[ActivityKey, pb.ActivityRecord] = {}
        self._timers: dict[TimerKey, pb.TimerRecord] = {}
        self._events: dict[EventKey, pb.EventRecord] = {}
        self._claims: dict[ClaimKey, pb.ClaimRecord] = {}
        self._latest: dict[tuple[str, str], pb.LatestWorkflowRunPointer] = {}
        self._fences: dict[WorkflowKey, _RunFenceState] = {}
        self._operations: dict[tuple[WorkflowKey, str], _StoredOperation] = {}

    @property
    def store_incarnation(self) -> str:
        return self._incarnation

    def _now(self) -> datetime:
        dt = self._clock()
        return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)

    def _check_unprotected_locked(self, run_key: WorkflowKey) -> None:
        fence = self._fences.get(run_key)
        if fence is None:
            return
        if fence.retired:
            raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
        if fence.protected:
            raise FencedRunProtectedError(
                f"run {run_key.workflow_id}/{run_key.run_id} requires fenced execution authority"
            )

    def _check_live_token_locked(
        self, token: pb.ExecutionToken, now_ts: Timestamp
    ) -> tuple[_RunFenceState, WorkflowKey]:
        run_key = workflow_key_from_proto(token.key)
        if token.store_incarnation != self._incarnation:
            raise StoreIncarnationMismatchError(
                f"store incarnation mismatch: got {token.store_incarnation!r}, "
                f"want {self._incarnation!r}"
            )
        fence = self._fences.get(run_key)
        if fence is None:
            raise ExecutionFenceError(
                f"run {run_key.workflow_id}/{run_key.run_id} has no active lease"
            )
        if fence.retired:
            raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
        if not fence.held or fence.expires_at is None:
            raise ExecutionFenceError("execution lease is not held")
        if (
            fence.generation != token.generation
            or fence.owner_id != token.owner_id
            or fence.acquisition_id != token.acquisition_id
        ):
            raise ExecutionFenceError(
                f"token generation {token.generation} does not match active "
                f"generation {fence.generation}"
            )
        if not _ts_lt(now_ts, fence.expires_at):
            raise ExecutionFenceError("execution lease has expired")
        return fence, run_key

    def _lookup_op_locked(
        self, run_key: WorkflowKey, operation_id: str, digest: bytes
    ) -> pb.ExecutionOperationReceipt | None:
        stored = self._operations.get((run_key, operation_id))
        if stored is None:
            return None
        if stored.request_sha256 != digest:
            raise OperationConflictError(
                f"operation_id {operation_id!r} was already committed with different contents"
            )
        return _clone_receipt(stored.receipt)

    async def retire_run(self, key: WorkflowKey) -> None:
        key.validate()
        with self._lock:
            now_ts = _ts_from_dt(self._now())
            fence = self._fences.get(key)
            if (
                fence is not None
                and fence.held
                and fence.expires_at is not None
                and _ts_lt(now_ts, fence.expires_at)
            ):
                raise ExecutionBusyError(
                    f"run {key.workflow_id}/{key.run_id} has a live execution lease"
                )
            if fence is None:
                fence = _RunFenceState()
                self._fences[key] = fence
            fence.protected = True
            fence.retired = True
            fence.held = False
            fence.owner_id = ""
            fence.acquisition_id = ""
            fence.observed_at = None
            fence.expires_at = None

    def set_generation_for_testing(self, key: WorkflowKey, generation: int) -> None:
        key.validate()
        with self._lock:
            fence = self._fences.setdefault(key, _RunFenceState(protected=True))
            fence.protected = True
            fence.generation = generation

    # ------------------------------------------------------------------
    # FencedExecutionStore
    # ------------------------------------------------------------------

    async def get_store_capabilities(
        self, request: pb.GetStoreCapabilitiesRequest
    ) -> pb.GetStoreCapabilitiesResponse:
        _ = request
        return pb.GetStoreCapabilitiesResponse(
            claim_capability=CREATE_ONLY_CLAIMS,
            event_delivery_capability=CREATE_ONLY_EVENT_DELIVERY,
            fenced_execution_capability=FENCED_EXECUTION_ATOMIC_RUN_MUTATIONS,
            fenced_execution_store_incarnation=self._incarnation,
        )

    async def acquire_execution(
        self, request: pb.AcquireExecutionRequest
    ) -> pb.AcquireExecutionResponse:
        validate(request)
        digest = execution_request_sha256(request)
        run_key = workflow_key_from_proto(request.key)
        with self._lock:
            if request.store_incarnation != self._incarnation:
                raise StoreIncarnationMismatchError(
                    f"store incarnation mismatch: got {request.store_incarnation!r}, "
                    f"want {self._incarnation!r}"
                )
            existing = self._lookup_op_locked(run_key, request.operation_id, digest)
            if existing is not None:
                if existing.WhichOneof("result") != "acquired":
                    raise OperationConflictError(
                        f"operation_id {request.operation_id!r} belongs to another operation kind"
                    )
                return pb.AcquireExecutionResponse(receipt=existing)

            now = self._now()
            observed_ts, expires_ts = _compute_expiry(request.options.lease_duration, now)
            fence = self._fences.get(run_key)
            if fence is not None:
                if fence.retired:
                    raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
                if (
                    fence.held
                    and fence.expires_at is not None
                    and _ts_lt(observed_ts, fence.expires_at)
                ):
                    raise ExecutionBusyError(
                        f"run {run_key.workflow_id}/{run_key.run_id} is held by {fence.owner_id!r}"
                    )
                if fence.generation >= MAX_EXECUTION_GENERATION:
                    raise GenerationExhaustedError(
                        f"run {run_key.workflow_id}/{run_key.run_id} exhausted generation space"
                    )
            else:
                fence = _RunFenceState()
                self._fences[run_key] = fence

            next_gen = fence.generation + 1
            fence.protected = True
            fence.generation = next_gen
            fence.held = True
            fence.owner_id = request.options.owner_id
            fence.acquisition_id = request.options.acquisition_id
            fence.observed_at = observed_ts
            fence.expires_at = expires_ts

            token = pb.ExecutionToken(
                key=run_key.to_proto(),
                store_incarnation=self._incarnation,
                owner_id=fence.owner_id,
                acquisition_id=fence.acquisition_id,
                generation=next_gen,
            )
            lease = pb.ExecutionLease(
                token=token,
                observed_at=observed_ts,
                expires_at=expires_ts,
            )
            receipt = pb.ExecutionOperationReceipt(
                key=run_key.to_proto(),
                operation_id=request.operation_id,
                request_sha256=digest,
                store_incarnation=self._incarnation,
                acquired=lease,
            )
            self._operations[(run_key, request.operation_id)] = _StoredOperation(
                request_sha256=digest,
                receipt=_clone_receipt(receipt),
            )
            return pb.AcquireExecutionResponse(receipt=receipt)

    async def renew_execution(self, request: pb.RenewExecutionRequest) -> pb.RenewExecutionResponse:
        validate(request)
        digest = execution_request_sha256(request)
        run_key = workflow_key_from_proto(request.token.key)
        with self._lock:
            if request.token.store_incarnation != self._incarnation:
                raise StoreIncarnationMismatchError(
                    f"store incarnation mismatch: got {request.token.store_incarnation!r}, "
                    f"want {self._incarnation!r}"
                )
            existing = self._lookup_op_locked(run_key, request.operation_id, digest)
            if existing is not None:
                if existing.WhichOneof("result") != "renewed":
                    raise OperationConflictError(
                        f"operation_id {request.operation_id!r} belongs to another operation kind"
                    )
                return pb.RenewExecutionResponse(receipt=existing)

            now = self._now()
            observed_ts, expires_ts = _compute_expiry(request.lease_duration, now)
            fence, _ = self._check_live_token_locked(request.token, observed_ts)
            fence.observed_at = observed_ts
            fence.expires_at = expires_ts

            token = _clone_token(request.token)
            token.key.CopyFrom(run_key.to_proto())
            lease = pb.ExecutionLease(
                token=token,
                observed_at=observed_ts,
                expires_at=expires_ts,
            )
            receipt = pb.ExecutionOperationReceipt(
                key=run_key.to_proto(),
                operation_id=request.operation_id,
                request_sha256=digest,
                store_incarnation=self._incarnation,
                renewed=lease,
            )
            self._operations[(run_key, request.operation_id)] = _StoredOperation(
                request_sha256=digest,
                receipt=_clone_receipt(receipt),
            )
            return pb.RenewExecutionResponse(receipt=receipt)

    async def release_execution(
        self, request: pb.ReleaseExecutionRequest
    ) -> pb.ReleaseExecutionResponse:
        validate(request)
        digest = execution_request_sha256(request)
        run_key = workflow_key_from_proto(request.token.key)
        with self._lock:
            if request.token.store_incarnation != self._incarnation:
                raise StoreIncarnationMismatchError(
                    f"store incarnation mismatch: got {request.token.store_incarnation!r}, "
                    f"want {self._incarnation!r}"
                )
            existing = self._lookup_op_locked(run_key, request.operation_id, digest)
            if existing is not None:
                if existing.WhichOneof("result") != "released":
                    raise OperationConflictError(
                        f"operation_id {request.operation_id!r} belongs to another operation kind"
                    )
                return pb.ReleaseExecutionResponse(receipt=existing)

            now_ts = _ts_from_dt(self._now())
            fence, _ = self._check_live_token_locked(request.token, now_ts)
            fence.held = False
            fence.owner_id = ""
            fence.acquisition_id = ""
            fence.observed_at = None
            fence.expires_at = None

            token = _clone_token(request.token)
            token.key.CopyFrom(run_key.to_proto())
            receipt = pb.ExecutionOperationReceipt(
                key=run_key.to_proto(),
                operation_id=request.operation_id,
                request_sha256=digest,
                store_incarnation=self._incarnation,
                released=token,
            )
            self._operations[(run_key, request.operation_id)] = _StoredOperation(
                request_sha256=digest,
                receipt=_clone_receipt(receipt),
            )
            return pb.ReleaseExecutionResponse(receipt=receipt)

    async def apply_execution_mutations(
        self, request: pb.ApplyExecutionMutationsRequest
    ) -> pb.ApplyExecutionMutationsResponse:
        if request.ByteSize() > self._max_batch_bytes:
            raise ValueError(
                f"apply execution mutations request exceeds {self._max_batch_bytes} bytes"
            )
        validate(request)
        run_key = workflow_key_from_proto(request.token.key)
        for mutation in request.mutations:
            _validate_mutation_payload(mutation, run_key)
        digest = execution_request_sha256(request)

        with self._lock:
            if request.token.store_incarnation != self._incarnation:
                raise StoreIncarnationMismatchError(
                    f"store incarnation mismatch: got {request.token.store_incarnation!r}, "
                    f"want {self._incarnation!r}"
                )
            existing = self._lookup_op_locked(run_key, request.operation_id, digest)
            if existing is not None:
                if existing.WhichOneof("result") != "applied":
                    raise OperationConflictError(
                        f"operation_id {request.operation_id!r} belongs to another operation kind"
                    )
                return pb.ApplyExecutionMutationsResponse(receipt=existing)

            now = self._now()
            now_ts = _ts_from_dt(now)
            self._check_live_token_locked(request.token, now_ts)

            staged_wf: dict[WorkflowKey, pb.WorkflowRecord | None] = {}
            staged_act: dict[ActivityKey, pb.ActivityRecord | None] = {}
            staged_tim: dict[TimerKey, pb.TimerRecord | None] = {}
            staged_ev: dict[EventKey, pb.EventRecord | None] = {}
            staged_latest: dict[tuple[str, str], pb.LatestWorkflowRunPointer] = {}

            def get_wf(k: WorkflowKey) -> pb.WorkflowRecord | None:
                if k in staged_wf:
                    return staged_wf[k]
                return self._workflows.get(k)

            def get_act(k: ActivityKey) -> pb.ActivityRecord | None:
                if k in staged_act:
                    return staged_act[k]
                return self._activities.get(k)

            def get_tim(k: TimerKey) -> pb.TimerRecord | None:
                if k in staged_tim:
                    return staged_tim[k]
                return self._timers.get(k)

            def get_ev(k: EventKey) -> pb.EventRecord | None:
                if k in staged_ev:
                    return staged_ev[k]
                return self._events.get(k)

            def get_latest(k: tuple[str, str]) -> pb.LatestWorkflowRunPointer | None:
                if k in staged_latest:
                    return staged_latest[k]
                return self._latest.get(k)

            results: list[pb.ExecutionMutationResult] = []
            for mutation in request.mutations:
                which = mutation.WhichOneof("mutation")
                if which == "put_workflow":
                    rec = _clone_workflow(mutation.put_workflow)
                    wk = workflow_key_from_proto(rec.key)
                    rec.key.CopyFrom(wk.to_proto())
                    prior = get_wf(wk)
                    if prior is not None and _is_terminal_workflow(prior.status):
                        raise TerminalImmutableError(
                            f"workflow {wk.workflow_id}/{wk.run_id} is already terminal"
                        )
                    staged_wf[wk] = rec
                    ptr_key = (wk.namespace, wk.workflow_id)
                    ptr = _build_latest_pointer(get_latest(ptr_key), rec, now)
                    if ptr is not None:
                        staged_latest[ptr_key] = ptr
                    results.append(pb.ExecutionMutationResult(existed=prior is not None))
                elif which == "put_activity":
                    rec_a = _clone_activity(mutation.put_activity)
                    ak = activity_key_from_proto(rec_a.key)
                    rec_a.key.CopyFrom(ak.to_proto())
                    prior_a = get_act(ak)
                    if prior_a is not None and _is_terminal_activity(prior_a.status):
                        raise TerminalImmutableError(
                            f"activity {ak.activity_id} is already terminal"
                        )
                    staged_act[ak] = rec_a
                    results.append(pb.ExecutionMutationResult(existed=prior_a is not None))
                elif which == "put_timer":
                    rec_t = _clone_timer(mutation.put_timer)
                    tk = timer_key_from_proto(rec_t.key)
                    rec_t.key.CopyFrom(tk.to_proto())
                    prior_t = get_tim(tk)
                    staged_tim[tk] = rec_t
                    results.append(pb.ExecutionMutationResult(existed=prior_t is not None))
                elif which == "put_event":
                    rec_e = _clone_event(mutation.put_event)
                    ek = event_key_from_proto(rec_e.key)
                    rec_e.key.CopyFrom(ek.to_proto())
                    prior_e = get_ev(ek)
                    staged_ev[ek] = rec_e
                    results.append(pb.ExecutionMutationResult(existed=prior_e is not None))
                elif which == "delete_workflow":
                    wk = workflow_key_from_proto(mutation.delete_workflow)
                    prior = get_wf(wk)
                    if prior is not None and _is_terminal_workflow(prior.status):
                        raise TerminalImmutableError(
                            f"cannot delete terminal workflow {wk.workflow_id}/{wk.run_id}"
                        )
                    staged_wf[wk] = None
                    results.append(pb.ExecutionMutationResult(existed=prior is not None))
                elif which == "delete_activity":
                    ak = activity_key_from_proto(mutation.delete_activity)
                    prior_a = get_act(ak)
                    if prior_a is not None and _is_terminal_activity(prior_a.status):
                        raise TerminalImmutableError(
                            f"cannot delete terminal activity {ak.activity_id}"
                        )
                    staged_act[ak] = None
                    results.append(pb.ExecutionMutationResult(existed=prior_a is not None))
                elif which == "delete_timer":
                    tk = timer_key_from_proto(mutation.delete_timer)
                    prior_t = get_tim(tk)
                    staged_tim[tk] = None
                    results.append(pb.ExecutionMutationResult(existed=prior_t is not None))
                elif which == "delete_event":
                    ek = event_key_from_proto(mutation.delete_event)
                    prior_e = get_ev(ek)
                    staged_ev[ek] = None
                    results.append(pb.ExecutionMutationResult(existed=prior_e is not None))
                else:
                    raise ValueError(f"unsupported mutation variant {which!r}")

            for wk, wf_val in staged_wf.items():
                if wf_val is None:
                    self._workflows.pop(wk, None)
                else:
                    self._workflows[wk] = wf_val
            for ak, act_val in staged_act.items():
                if act_val is None:
                    self._activities.pop(ak, None)
                else:
                    self._activities[ak] = act_val
            for tk, tim_val in staged_tim.items():
                if tim_val is None:
                    self._timers.pop(tk, None)
                else:
                    self._timers[tk] = tim_val
            for ek, ev_val in staged_ev.items():
                if ev_val is None:
                    self._events.pop(ek, None)
                else:
                    self._events[ek] = ev_val
            for pk, ptr_val in staged_latest.items():
                self._latest[pk] = ptr_val

            receipt = pb.ExecutionOperationReceipt(
                key=run_key.to_proto(),
                operation_id=request.operation_id,
                request_sha256=digest,
                store_incarnation=self._incarnation,
                applied=pb.ExecutionMutationResults(results=results),
            )
            self._operations[(run_key, request.operation_id)] = _StoredOperation(
                request_sha256=digest,
                receipt=_clone_receipt(receipt),
            )
            return pb.ApplyExecutionMutationsResponse(receipt=receipt)

    async def get_execution_operation(
        self, request: pb.GetExecutionOperationRequest
    ) -> pb.GetExecutionOperationResponse:
        validate(request)
        run_key = workflow_key_from_proto(request.key)
        with self._lock:
            if request.store_incarnation != self._incarnation:
                raise StoreIncarnationMismatchError(
                    f"store incarnation mismatch: got {request.store_incarnation!r}, "
                    f"want {self._incarnation!r}"
                )
            stored = self._operations.get((run_key, request.operation_id))
            if stored is None:
                return pb.GetExecutionOperationResponse(found=False)
            return pb.GetExecutionOperationResponse(
                found=True,
                receipt=_clone_receipt(stored.receipt),
            )

    # ------------------------------------------------------------------
    # Store + ClaimRunStore + EventDeliveryStore + QueryStore
    # ------------------------------------------------------------------

    async def claim_capability(self) -> pb.ClaimCapability:
        return CREATE_ONLY_CLAIMS

    async def event_delivery_capability(self) -> pb.EventDeliveryCapability:
        return CREATE_ONLY_EVENT_DELIVERY

    async def get_workflow(self, key: WorkflowKey) -> pb.WorkflowRecord | None:
        key.validate()
        with self._lock:
            rec = self._workflows.get(key)
            return _clone_workflow(rec) if rec is not None else None

    async def put_workflow(self, record: pb.WorkflowRecord) -> None:
        key = _validate_workflow_record(record)
        cloned = _clone_workflow(record)
        cloned.key.CopyFrom(key.to_proto())
        with self._lock:
            self._check_unprotected_locked(key)
            self._workflows[key] = cloned
            ptr_key = (key.namespace, key.workflow_id)
            ptr = _build_latest_pointer(self._latest.get(ptr_key), cloned, self._now())
            if ptr is not None:
                self._latest[ptr_key] = ptr

    async def get_latest_workflow_run(
        self, namespace: str, workflow_id: str
    ) -> pb.LatestWorkflowRunPointer | None:
        ns = namespace or DEFAULT_NAMESPACE
        _validate_pointer_key(ns, workflow_id)
        with self._lock:
            ptr = self._latest.get((ns, workflow_id))
            if ptr is None:
                return None
            ref = self._workflows.get(workflow_key_from_proto(ptr.key))
            if not _validate_latest_workflow_run_reference(ptr, ref):
                return None
            return _clone_pointer(ptr)

    async def delete_workflow(self, key: WorkflowKey) -> bool:
        key.validate()
        with self._lock:
            self._check_unprotected_locked(key)
            return self._workflows.pop(key, None) is not None

    async def delete_run(self, key: WorkflowKey) -> int:
        key.validate()
        with self._lock:
            self._check_unprotected_locked(key)
            return self._delete_unprotected_run_locked(key)

    def _delete_unprotected_run_locked(self, key: WorkflowKey) -> int:
        deleted = 0
        for ck in [
            k
            for k in self._claims
            if k.namespace == key.namespace
            and k.workflow_id == key.workflow_id
            and k.run_id == key.run_id
        ]:
            del self._claims[ck]
            deleted += 1
        for ak in [
            k
            for k in self._activities
            if k.namespace == key.namespace
            and k.workflow_id == key.workflow_id
            and k.run_id == key.run_id
        ]:
            del self._activities[ak]
            deleted += 1
        for tk in [
            k
            for k in self._timers
            if k.namespace == key.namespace
            and k.workflow_id == key.workflow_id
            and k.run_id == key.run_id
        ]:
            del self._timers[tk]
            deleted += 1
        for ek in [
            k
            for k in self._events
            if k.namespace == key.namespace
            and k.workflow_id == key.workflow_id
            and k.run_id == key.run_id
        ]:
            del self._events[ek]
            deleted += 1
        if self._workflows.pop(key, None) is not None:
            deleted += 1
        return deleted

    async def get_activity(self, key: ActivityKey) -> pb.ActivityRecord | None:
        key.validate()
        with self._lock:
            rec = self._activities.get(key)
            return _clone_activity(rec) if rec is not None else None

    async def put_activity(self, record: pb.ActivityRecord) -> None:
        key = _validate_activity_record(record)
        cloned = _clone_activity(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            self._check_unprotected_locked(run_key)
            self._activities[key] = cloned

    async def list_activities(self, key: WorkflowKey) -> list[pb.ActivityRecord]:
        key.validate()
        with self._lock:
            items = [
                _clone_activity(rec)
                for k, rec in self._activities.items()
                if k.namespace == key.namespace
                and k.workflow_id == key.workflow_id
                and k.run_id == key.run_id
            ]
        items.sort(key=lambda r: r.key.activity_id)
        return items

    async def delete_activity(self, key: ActivityKey) -> bool:
        key.validate()
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            self._check_unprotected_locked(run_key)
            return self._activities.pop(key, None) is not None

    async def get_timer(self, key: TimerKey) -> pb.TimerRecord | None:
        key.validate()
        with self._lock:
            rec = self._timers.get(key)
            return _clone_timer(rec) if rec is not None else None

    async def put_timer(self, record: pb.TimerRecord) -> None:
        key = _validate_timer_record(record)
        cloned = _clone_timer(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            self._check_unprotected_locked(run_key)
            self._timers[key] = cloned

    async def list_timers(self, key: WorkflowKey, status: pb.TimerStatus) -> list[pb.TimerRecord]:
        key.validate()
        with self._lock:
            items = [
                _clone_timer(rec)
                for k, rec in self._timers.items()
                if k.namespace == key.namespace
                and k.workflow_id == key.workflow_id
                and k.run_id == key.run_id
                and (status == pb.TIMER_STATUS_UNSPECIFIED or rec.status == status)
            ]
        items.sort(key=lambda r: r.key.timer_id)
        return items

    async def delete_timer(self, key: TimerKey) -> bool:
        key.validate()
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            self._check_unprotected_locked(run_key)
            return self._timers.pop(key, None) is not None

    async def get_event(self, key: EventKey) -> pb.EventRecord | None:
        key.validate()
        with self._lock:
            rec = self._events.get(key)
            return _clone_event(rec) if rec is not None else None

    async def put_event(self, record: pb.EventRecord) -> None:
        key = _validate_event_record(record)
        cloned = _clone_event(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            self._check_unprotected_locked(run_key)
            self._events[key] = cloned

    async def deliver_event(self, record: pb.EventRecord) -> pb.EventDeliveryDisposition:
        key = _validate_event_delivery_record(record)
        cloned = _clone_event(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            fence = self._fences.get(run_key)
            if fence is not None and fence.retired:
                raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
            existing = self._events.get(key)
            if existing is not None:
                _validate_event_delivery_record(existing, expected_key=key)
                if _same_event_payload(existing, cloned):
                    return pb.EVENT_DELIVERY_DISPOSITION_IDEMPOTENT
                raise EventDeliveryConflictError(key)
            self._events[key] = cloned
            return pb.EVENT_DELIVERY_DISPOSITION_CREATED

    async def list_events(self, key: WorkflowKey) -> list[pb.EventRecord]:
        key.validate()
        with self._lock:
            items = [
                _clone_event(rec)
                for k, rec in self._events.items()
                if k.namespace == key.namespace
                and k.workflow_id == key.workflow_id
                and k.run_id == key.run_id
            ]
        items.sort(key=lambda r: r.key.event_id)
        return items

    async def delete_event(self, key: EventKey) -> bool:
        key.validate()
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )
        with self._lock:
            self._check_unprotected_locked(run_key)
            return self._events.pop(key, None) is not None

    async def get_claim(self, key: ClaimKey) -> pb.ClaimRecord | None:
        key.validate()
        with self._lock:
            rec = self._claims.get(key)
            return _clone_claim(rec) if rec is not None else None

    async def try_create_claim(self, record: pb.ClaimRecord) -> bool:
        key = _validate_claim_record(record)
        cloned = _clone_claim(record)
        cloned.key.CopyFrom(key.to_proto())
        with self._lock:
            if key.workflow_id != _CONCURRENCY_WORKFLOW_ID:
                self._check_unprotected_locked(
                    WorkflowKey(
                        namespace=key.namespace,
                        workflow_id=key.workflow_id,
                        run_id=key.run_id,
                    )
                )
            if key in self._claims:
                return False
            self._claims[key] = cloned
            return True

    async def delete_claim(self, key: ClaimKey) -> bool:
        key.validate()
        with self._lock:
            if key.workflow_id != _CONCURRENCY_WORKFLOW_ID:
                self._check_unprotected_locked(
                    WorkflowKey(
                        namespace=key.namespace,
                        workflow_id=key.workflow_id,
                        run_id=key.run_id,
                    )
                )
            return self._claims.pop(key, None) is not None

    async def list_claims(self, key: WorkflowKey) -> list[pb.ClaimRecord]:
        key.validate()
        with self._lock:
            items = [
                _clone_claim(rec)
                for k, rec in self._claims.items()
                if k.namespace == key.namespace
                and k.workflow_id == key.workflow_id
                and k.run_id == key.run_id
            ]
        items.sort(key=lambda r: r.key.claim_id)
        return items

    async def due_timers(self, namespace: str, now: datetime) -> list[DueTimer]:
        if namespace:
            _validate_pointer_key(namespace, "placeholder")
        now_utc = now.astimezone(UTC) if now.tzinfo is not None else now.replace(tzinfo=UTC)
        with self._lock:
            due: list[DueTimer] = []
            for k, timer in self._timers.items():
                if namespace and k.namespace != namespace:
                    continue
                if timer.status != pb.TIMER_STATUS_SCHEDULED:
                    continue
                if not timer.HasField("fire_at") or _timestamp_from_proto(timer.fire_at) > now_utc:
                    continue
                wf_key = WorkflowKey(
                    namespace=k.namespace, workflow_id=k.workflow_id, run_id=k.run_id
                )
                wf = self._workflows.get(wf_key)
                if wf is None or wf.status != pb.WORKFLOW_STATUS_IN_PROGRESS:
                    continue
                due.append(
                    DueTimer(
                        key=k,
                        record=_clone_timer(timer),
                        workflow=_clone_workflow(wf),
                    )
                )
        due.sort(
            key=lambda d: (
                _timestamp_from_proto(d.record.fire_at),
                d.key.namespace,
                d.key.workflow_id,
                d.key.run_id,
                d.key.timer_id,
            )
        )
        return due

    async def list_workflows(
        self,
        namespace: str,
        workflow_id: str,
        status: pb.WorkflowStatus,
        *,
        order_by: str = "",
        page_size: int = 0,
        page_token: str = "",
    ) -> tuple[list[pb.WorkflowRecord], str]:
        _ = (order_by, page_size, page_token)
        with self._lock:
            records = [
                _clone_workflow(rec)
                for k, rec in self._workflows.items()
                if (not namespace or k.namespace == namespace)
                and (not workflow_id or k.workflow_id == workflow_id)
                and (status == pb.WORKFLOW_STATUS_UNSPECIFIED or rec.status == status)
            ]
        records.sort(key=lambda r: (r.key.namespace, r.key.workflow_id, r.key.run_id))
        return records, ""

    async def list_activities_query(
        self,
        namespace: str,
        workflow_id: str,
        run_id: str,
        status: pb.ActivityStatus,
        *,
        order_by: str = "",
        page_size: int = 0,
        page_token: str = "",
    ) -> tuple[list[pb.ActivityRecord], str]:
        _ = (order_by, page_size, page_token)
        with self._lock:
            records = [
                _clone_activity(rec)
                for k, rec in self._activities.items()
                if (not namespace or k.namespace == namespace)
                and (not workflow_id or k.workflow_id == workflow_id)
                and (not run_id or k.run_id == run_id)
                and (status == pb.ACTIVITY_STATUS_UNSPECIFIED or rec.status == status)
            ]
        records.sort(
            key=lambda r: (r.key.namespace, r.key.workflow_id, r.key.run_id, r.key.activity_id)
        )
        return records, ""

    async def sweep(self, namespace: str, now: datetime, max_age: timedelta) -> int:
        if max_age <= timedelta(0):
            raise ValueError("max_age must be positive")
        now_utc = now.astimezone(UTC) if now.tzinfo is not None else now.replace(tzinfo=UTC)
        cutoff = now_utc - max_age
        with self._lock:
            candidates: list[WorkflowKey] = []
            for k, wf in self._workflows.items():
                if namespace and k.namespace != namespace:
                    continue
                if wf.status != pb.WORKFLOW_STATUS_COMPLETED:
                    continue
                if (
                    not wf.HasField("completed_at")
                    or _timestamp_from_proto(wf.completed_at) > cutoff
                ):
                    continue
                self._check_unprotected_locked(k)
                candidates.append(k)
            for k in candidates:
                self._delete_unprotected_run_locked(k)
            return len(candidates)


_SQLITE_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS store_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS workflows (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        status INTEGER NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS activities (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        activity_id TEXT NOT NULL,
        status INTEGER NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id, activity_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS timers (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        timer_id TEXT NOT NULL,
        status INTEGER NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id, timer_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS events (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        event_id TEXT NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id, event_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS claims (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        claim_id TEXT NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id, claim_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS latest_pointers (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_fences (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        protected INTEGER NOT NULL,
        retired INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        held INTEGER NOT NULL,
        owner_id TEXT NOT NULL,
        acquisition_id TEXT NOT NULL,
        observed_sec INTEGER NOT NULL,
        observed_nanos INTEGER NOT NULL,
        expires_sec INTEGER NOT NULL,
        expires_nanos INTEGER NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS execution_operations (
        namespace TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        operation_id TEXT NOT NULL,
        request_sha256 BLOB NOT NULL,
        receipt BLOB NOT NULL,
        PRIMARY KEY (namespace, workflow_id, run_id, operation_id)
    )
    """,
)


class SQLiteStore:
    """SQLite ACID transactional store qualified for
    ``FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS``.

    Uses explicit ``BEGIN IMMEDIATE`` single-transaction commits so lease
    validation, generation monotonicity, multi-record mutations, derived
    latest pointers, operation receipts, and legacy-protection guards commit
    or roll back atomically. Persists ``store_incarnation`` in ``store_meta``
    so reopening a database file preserves its exact store incarnation.
    """

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        *,
        store_incarnation: str | None = None,
        clock: Callable[[], datetime] = _utc_now,
        max_batch_bytes: int = DEFAULT_MAX_EXECUTION_BATCH_BYTES,
    ) -> None:
        self._path = str(db_path)
        self._clock = clock
        self._max_batch_bytes = max_batch_bytes
        self._lock = threading.Lock()
        self._closed = False
        self._conn = sqlite3.connect(
            self._path,
            isolation_level=None,
            check_same_thread=False,
            timeout=5.0,
        )
        self._conn.execute("PRAGMA busy_timeout = 5000")
        if self._path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = FULL")
        with self._tx(immediate=True):
            for ddl in _SQLITE_SCHEMA:
                self._conn.execute(ddl)
            row = self._conn.execute(
                "SELECT value FROM store_meta WHERE key = 'store_incarnation'"
            ).fetchone()
            if row is not None:
                persisted = str(row[0])
                if store_incarnation is not None and store_incarnation != persisted:
                    raise StoreIncarnationMismatchError(
                        f"database already bound to store incarnation {persisted!r}, "
                        f"cannot reopen as {store_incarnation!r}"
                    )
                self._incarnation = persisted
            else:
                self._incarnation = store_incarnation or f"inc_{uuid.uuid4()}"
                self._conn.execute(
                    "INSERT INTO store_meta(key, value) VALUES('store_incarnation', ?)",
                    (self._incarnation,),
                )

    @property
    def store_incarnation(self) -> str:
        return self._incarnation

    async def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                self._conn.close()

    async def __aenter__(self) -> SQLiteStore:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    class _Tx:
        def __init__(self, conn: sqlite3.Connection, immediate: bool) -> None:
            self._conn = conn
            self._immediate = immediate

        def __enter__(self) -> sqlite3.Connection:
            self._conn.execute("BEGIN IMMEDIATE" if self._immediate else "BEGIN")
            return self._conn

        def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
            if exc_type is None:
                self._conn.execute("COMMIT")
            else:
                self._conn.execute("ROLLBACK")

    def _tx(self, *, immediate: bool = False) -> _Tx:
        if self._closed:
            raise RuntimeError("SQLiteStore is closed")
        return SQLiteStore._Tx(self._conn, immediate)

    def _now(self) -> datetime:
        dt = self._clock()
        return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)

    def _load_fence_tx(self, conn: sqlite3.Connection, key: WorkflowKey) -> _RunFenceState | None:
        row = conn.execute(
            """
            SELECT protected, retired, generation, held, owner_id, acquisition_id,
                   observed_sec, observed_nanos, expires_sec, expires_nanos
            FROM execution_fences
            WHERE namespace = ? AND workflow_id = ? AND run_id = ?
            """,
            (key.namespace, key.workflow_id, key.run_id),
        ).fetchone()
        if row is None:
            return None
        held = bool(row[3])
        return _RunFenceState(
            protected=bool(row[0]),
            retired=bool(row[1]),
            generation=int(row[2]),
            held=held,
            owner_id=str(row[4]),
            acquisition_id=str(row[5]),
            observed_at=_ts_from_pair(int(row[6]), int(row[7])) if held else None,
            expires_at=_ts_from_pair(int(row[8]), int(row[9])) if held else None,
        )

    def _save_fence_tx(
        self, conn: sqlite3.Connection, key: WorkflowKey, fence: _RunFenceState
    ) -> None:
        obs_sec, obs_nanos = (
            _ts_pair(fence.observed_at) if fence.observed_at is not None else (0, 0)
        )
        exp_sec, exp_nanos = _ts_pair(fence.expires_at) if fence.expires_at is not None else (0, 0)
        conn.execute(
            """
            INSERT INTO execution_fences (
                namespace, workflow_id, run_id, protected, retired, generation,
                held, owner_id, acquisition_id, observed_sec, observed_nanos,
                expires_sec, expires_nanos
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(namespace, workflow_id, run_id) DO UPDATE SET
                protected = excluded.protected,
                retired = excluded.retired,
                generation = excluded.generation,
                held = excluded.held,
                owner_id = excluded.owner_id,
                acquisition_id = excluded.acquisition_id,
                observed_sec = excluded.observed_sec,
                observed_nanos = excluded.observed_nanos,
                expires_sec = excluded.expires_sec,
                expires_nanos = excluded.expires_nanos
            """,
            (
                key.namespace,
                key.workflow_id,
                key.run_id,
                1 if fence.protected else 0,
                1 if fence.retired else 0,
                fence.generation,
                1 if fence.held else 0,
                fence.owner_id,
                fence.acquisition_id,
                obs_sec,
                obs_nanos,
                exp_sec,
                exp_nanos,
            ),
        )

    def _check_unprotected_tx(self, conn: sqlite3.Connection, run_key: WorkflowKey) -> None:
        fence = self._load_fence_tx(conn, run_key)
        if fence is None:
            return
        if fence.retired:
            raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
        if fence.protected:
            raise FencedRunProtectedError(
                f"run {run_key.workflow_id}/{run_key.run_id} requires fenced execution authority"
            )

    def _check_live_token_tx(
        self, conn: sqlite3.Connection, token: pb.ExecutionToken, now_ts: Timestamp
    ) -> tuple[_RunFenceState, WorkflowKey]:
        run_key = workflow_key_from_proto(token.key)
        if token.store_incarnation != self._incarnation:
            raise StoreIncarnationMismatchError(
                f"store incarnation mismatch: got {token.store_incarnation!r}, "
                f"want {self._incarnation!r}"
            )
        fence = self._load_fence_tx(conn, run_key)
        if fence is None:
            raise ExecutionFenceError(
                f"run {run_key.workflow_id}/{run_key.run_id} has no active lease"
            )
        if fence.retired:
            raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
        if not fence.held or fence.expires_at is None:
            raise ExecutionFenceError("execution lease is not held")
        if (
            fence.generation != token.generation
            or fence.owner_id != token.owner_id
            or fence.acquisition_id != token.acquisition_id
        ):
            raise ExecutionFenceError(
                f"token generation {token.generation} does not match active "
                f"generation {fence.generation}"
            )
        if not _ts_lt(now_ts, fence.expires_at):
            raise ExecutionFenceError("execution lease has expired")
        return fence, run_key

    def _lookup_op_tx(
        self,
        conn: sqlite3.Connection,
        run_key: WorkflowKey,
        operation_id: str,
        digest: bytes,
    ) -> pb.ExecutionOperationReceipt | None:
        row = conn.execute(
            """
            SELECT request_sha256, receipt
            FROM execution_operations
            WHERE namespace = ? AND workflow_id = ? AND run_id = ? AND operation_id = ?
            """,
            (run_key.namespace, run_key.workflow_id, run_key.run_id, operation_id),
        ).fetchone()
        if row is None:
            return None
        if bytes(row[0]) != digest:
            raise OperationConflictError(
                f"operation_id {operation_id!r} was already committed with different contents"
            )
        receipt = pb.ExecutionOperationReceipt()
        receipt.ParseFromString(bytes(row[1]))
        return receipt

    def _save_op_tx(
        self,
        conn: sqlite3.Connection,
        run_key: WorkflowKey,
        operation_id: str,
        digest: bytes,
        receipt: pb.ExecutionOperationReceipt,
    ) -> None:
        conn.execute(
            """
            INSERT INTO execution_operations (
                namespace, workflow_id, run_id, operation_id, request_sha256, receipt
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                run_key.namespace,
                run_key.workflow_id,
                run_key.run_id,
                operation_id,
                digest,
                receipt.SerializeToString(deterministic=True),
            ),
        )

    def _update_latest_tx(
        self, conn: sqlite3.Connection, record: pb.WorkflowRecord, now: datetime
    ) -> None:
        if not _status_has_latest_pointer(record.status):
            return
        wk = workflow_key_from_proto(record.key)
        row = conn.execute(
            "SELECT payload FROM latest_pointers WHERE namespace = ? AND workflow_id = ?",
            (wk.namespace, wk.workflow_id),
        ).fetchone()
        existing: pb.LatestWorkflowRunPointer | None = None
        if row is not None:
            existing = pb.LatestWorkflowRunPointer()
            existing.ParseFromString(bytes(row[0]))
        ptr = _build_latest_pointer(existing, record, now)
        if ptr is not None:
            conn.execute(
                """
                INSERT INTO latest_pointers(namespace, workflow_id, payload)
                VALUES (?, ?, ?)
                ON CONFLICT(namespace, workflow_id) DO UPDATE SET payload = excluded.payload
                """,
                (wk.namespace, wk.workflow_id, ptr.SerializeToString(deterministic=True)),
            )

    def _delete_unprotected_run_tx(self, conn: sqlite3.Connection, key: WorkflowKey) -> int:
        deleted = 0
        for table in ("claims", "activities", "timers", "events", "workflows"):
            cur = conn.execute(
                f"DELETE FROM {table} WHERE namespace = ? AND workflow_id = ? AND run_id = ?",
                (key.namespace, key.workflow_id, key.run_id),
            )
            deleted += cur.rowcount if cur.rowcount > 0 else 0
        return deleted

    async def retire_run(self, key: WorkflowKey) -> None:
        key.validate()

        def _op() -> None:
            with self._lock, self._tx(immediate=True) as conn:
                now_ts = _ts_from_dt(self._now())
                fence = self._load_fence_tx(conn, key)
                if (
                    fence is not None
                    and fence.held
                    and fence.expires_at is not None
                    and _ts_lt(now_ts, fence.expires_at)
                ):
                    raise ExecutionBusyError(
                        f"run {key.workflow_id}/{key.run_id} has a live execution lease"
                    )
                if fence is None:
                    fence = _RunFenceState()
                fence.protected = True
                fence.retired = True
                fence.held = False
                fence.owner_id = ""
                fence.acquisition_id = ""
                fence.observed_at = None
                fence.expires_at = None
                self._save_fence_tx(conn, key, fence)

        await asyncio.to_thread(_op)

    def set_generation_for_testing(self, key: WorkflowKey, generation: int) -> None:
        key.validate()
        with self._lock, self._tx(immediate=True) as conn:
            fence = self._load_fence_tx(conn, key) or _RunFenceState(protected=True)
            fence.protected = True
            fence.generation = generation
            self._save_fence_tx(conn, key, fence)

    # ------------------------------------------------------------------
    # FencedExecutionStore
    # ------------------------------------------------------------------

    async def get_store_capabilities(
        self, request: pb.GetStoreCapabilitiesRequest
    ) -> pb.GetStoreCapabilitiesResponse:
        _ = request
        return pb.GetStoreCapabilitiesResponse(
            claim_capability=CREATE_ONLY_CLAIMS,
            event_delivery_capability=CREATE_ONLY_EVENT_DELIVERY,
            fenced_execution_capability=FENCED_EXECUTION_ATOMIC_RUN_MUTATIONS,
            fenced_execution_store_incarnation=self._incarnation,
        )

    async def acquire_execution(
        self, request: pb.AcquireExecutionRequest
    ) -> pb.AcquireExecutionResponse:
        validate(request)
        digest = execution_request_sha256(request)
        run_key = workflow_key_from_proto(request.key)

        def _op() -> pb.AcquireExecutionResponse:
            with self._lock, self._tx(immediate=True) as conn:
                if request.store_incarnation != self._incarnation:
                    raise StoreIncarnationMismatchError(
                        f"store incarnation mismatch: got {request.store_incarnation!r}, "
                        f"want {self._incarnation!r}"
                    )
                existing = self._lookup_op_tx(conn, run_key, request.operation_id, digest)
                if existing is not None:
                    if existing.WhichOneof("result") != "acquired":
                        raise OperationConflictError(
                            f"operation_id {request.operation_id!r} belongs to another kind"
                        )
                    return pb.AcquireExecutionResponse(receipt=existing)

                now = self._now()
                observed_ts, expires_ts = _compute_expiry(request.options.lease_duration, now)
                fence = self._load_fence_tx(conn, run_key)
                if fence is not None:
                    if fence.retired:
                        raise RunRetiredError(
                            f"run {run_key.workflow_id}/{run_key.run_id} is retired"
                        )
                    if (
                        fence.held
                        and fence.expires_at is not None
                        and _ts_lt(observed_ts, fence.expires_at)
                    ):
                        raise ExecutionBusyError(
                            f"run {run_key.workflow_id}/{run_key.run_id} is held by "
                            f"{fence.owner_id!r}"
                        )
                    if fence.generation >= MAX_EXECUTION_GENERATION:
                        raise GenerationExhaustedError(
                            f"run {run_key.workflow_id}/{run_key.run_id} exhausted generation"
                        )
                else:
                    fence = _RunFenceState()

                next_gen = fence.generation + 1
                fence.protected = True
                fence.generation = next_gen
                fence.held = True
                fence.owner_id = request.options.owner_id
                fence.acquisition_id = request.options.acquisition_id
                fence.observed_at = observed_ts
                fence.expires_at = expires_ts
                self._save_fence_tx(conn, run_key, fence)

                token = pb.ExecutionToken(
                    key=run_key.to_proto(),
                    store_incarnation=self._incarnation,
                    owner_id=fence.owner_id,
                    acquisition_id=fence.acquisition_id,
                    generation=next_gen,
                )
                lease = pb.ExecutionLease(
                    token=token,
                    observed_at=observed_ts,
                    expires_at=expires_ts,
                )
                receipt = pb.ExecutionOperationReceipt(
                    key=run_key.to_proto(),
                    operation_id=request.operation_id,
                    request_sha256=digest,
                    store_incarnation=self._incarnation,
                    acquired=lease,
                )
                self._save_op_tx(conn, run_key, request.operation_id, digest, receipt)
                return pb.AcquireExecutionResponse(receipt=receipt)

        return await asyncio.to_thread(_op)

    async def renew_execution(self, request: pb.RenewExecutionRequest) -> pb.RenewExecutionResponse:
        validate(request)
        digest = execution_request_sha256(request)
        run_key = workflow_key_from_proto(request.token.key)

        def _op() -> pb.RenewExecutionResponse:
            with self._lock, self._tx(immediate=True) as conn:
                if request.token.store_incarnation != self._incarnation:
                    raise StoreIncarnationMismatchError(
                        f"store incarnation mismatch: got {request.token.store_incarnation!r}, "
                        f"want {self._incarnation!r}"
                    )
                existing = self._lookup_op_tx(conn, run_key, request.operation_id, digest)
                if existing is not None:
                    if existing.WhichOneof("result") != "renewed":
                        raise OperationConflictError(
                            f"operation_id {request.operation_id!r} belongs to another kind"
                        )
                    return pb.RenewExecutionResponse(receipt=existing)

                now = self._now()
                observed_ts, expires_ts = _compute_expiry(request.lease_duration, now)
                fence, _ = self._check_live_token_tx(conn, request.token, observed_ts)
                fence.observed_at = observed_ts
                fence.expires_at = expires_ts
                self._save_fence_tx(conn, run_key, fence)

                token = _clone_token(request.token)
                token.key.CopyFrom(run_key.to_proto())
                lease = pb.ExecutionLease(
                    token=token,
                    observed_at=observed_ts,
                    expires_at=expires_ts,
                )
                receipt = pb.ExecutionOperationReceipt(
                    key=run_key.to_proto(),
                    operation_id=request.operation_id,
                    request_sha256=digest,
                    store_incarnation=self._incarnation,
                    renewed=lease,
                )
                self._save_op_tx(conn, run_key, request.operation_id, digest, receipt)
                return pb.RenewExecutionResponse(receipt=receipt)

        return await asyncio.to_thread(_op)

    async def release_execution(
        self, request: pb.ReleaseExecutionRequest
    ) -> pb.ReleaseExecutionResponse:
        validate(request)
        digest = execution_request_sha256(request)
        run_key = workflow_key_from_proto(request.token.key)

        def _op() -> pb.ReleaseExecutionResponse:
            with self._lock, self._tx(immediate=True) as conn:
                if request.token.store_incarnation != self._incarnation:
                    raise StoreIncarnationMismatchError(
                        f"store incarnation mismatch: got {request.token.store_incarnation!r}, "
                        f"want {self._incarnation!r}"
                    )
                existing = self._lookup_op_tx(conn, run_key, request.operation_id, digest)
                if existing is not None:
                    if existing.WhichOneof("result") != "released":
                        raise OperationConflictError(
                            f"operation_id {request.operation_id!r} belongs to another kind"
                        )
                    return pb.ReleaseExecutionResponse(receipt=existing)

                now_ts = _ts_from_dt(self._now())
                fence, _ = self._check_live_token_tx(conn, request.token, now_ts)
                fence.held = False
                fence.owner_id = ""
                fence.acquisition_id = ""
                fence.observed_at = None
                fence.expires_at = None
                self._save_fence_tx(conn, run_key, fence)

                token = _clone_token(request.token)
                token.key.CopyFrom(run_key.to_proto())
                receipt = pb.ExecutionOperationReceipt(
                    key=run_key.to_proto(),
                    operation_id=request.operation_id,
                    request_sha256=digest,
                    store_incarnation=self._incarnation,
                    released=token,
                )
                self._save_op_tx(conn, run_key, request.operation_id, digest, receipt)
                return pb.ReleaseExecutionResponse(receipt=receipt)

        return await asyncio.to_thread(_op)

    async def apply_execution_mutations(
        self, request: pb.ApplyExecutionMutationsRequest
    ) -> pb.ApplyExecutionMutationsResponse:
        if request.ByteSize() > self._max_batch_bytes:
            raise ValueError(
                f"apply execution mutations request exceeds {self._max_batch_bytes} bytes"
            )
        validate(request)
        run_key = workflow_key_from_proto(request.token.key)
        for mutation in request.mutations:
            _validate_mutation_payload(mutation, run_key)
        digest = execution_request_sha256(request)

        def _op() -> pb.ApplyExecutionMutationsResponse:
            with self._lock, self._tx(immediate=True) as conn:
                if request.token.store_incarnation != self._incarnation:
                    raise StoreIncarnationMismatchError(
                        f"store incarnation mismatch: got {request.token.store_incarnation!r}, "
                        f"want {self._incarnation!r}"
                    )
                existing = self._lookup_op_tx(conn, run_key, request.operation_id, digest)
                if existing is not None:
                    if existing.WhichOneof("result") != "applied":
                        raise OperationConflictError(
                            f"operation_id {request.operation_id!r} belongs to another kind"
                        )
                    return pb.ApplyExecutionMutationsResponse(receipt=existing)

                now = self._now()
                now_ts = _ts_from_dt(now)
                self._check_live_token_tx(conn, request.token, now_ts)

                results: list[pb.ExecutionMutationResult] = []
                for mutation in request.mutations:
                    which = mutation.WhichOneof("mutation")
                    if which == "put_workflow":
                        rec = _clone_workflow(mutation.put_workflow)
                        wk = workflow_key_from_proto(rec.key)
                        rec.key.CopyFrom(wk.to_proto())
                        row = conn.execute(
                            "SELECT status FROM workflows "
                            "WHERE namespace=? AND workflow_id=? AND run_id=?",
                            (wk.namespace, wk.workflow_id, wk.run_id),
                        ).fetchone()
                        if row is not None and _is_terminal_workflow(int(row[0])):
                            raise TerminalImmutableError(
                                f"workflow {wk.workflow_id}/{wk.run_id} is already terminal"
                            )
                        conn.execute(
                            """
                            INSERT INTO workflows(namespace, workflow_id, run_id, status, payload)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(namespace, workflow_id, run_id) DO UPDATE SET
                                status = excluded.status,
                                payload = excluded.payload
                            """,
                            (
                                wk.namespace,
                                wk.workflow_id,
                                wk.run_id,
                                int(rec.status),
                                rec.SerializeToString(deterministic=True),
                            ),
                        )
                        self._update_latest_tx(conn, rec, now)
                        results.append(pb.ExecutionMutationResult(existed=row is not None))
                    elif which == "put_activity":
                        rec_a = _clone_activity(mutation.put_activity)
                        ak = activity_key_from_proto(rec_a.key)
                        rec_a.key.CopyFrom(ak.to_proto())
                        row = conn.execute(
                            "SELECT status FROM activities "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND activity_id=?",
                            (ak.namespace, ak.workflow_id, ak.run_id, ak.activity_id),
                        ).fetchone()
                        if row is not None and _is_terminal_activity(int(row[0])):
                            raise TerminalImmutableError(
                                f"activity {ak.activity_id} is already terminal"
                            )
                        conn.execute(
                            """
                            INSERT INTO activities(
                                namespace, workflow_id, run_id, activity_id, status, payload
                            )
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(namespace, workflow_id, run_id, activity_id) DO UPDATE SET
                                status = excluded.status,
                                payload = excluded.payload
                            """,
                            (
                                ak.namespace,
                                ak.workflow_id,
                                ak.run_id,
                                ak.activity_id,
                                int(rec_a.status),
                                rec_a.SerializeToString(deterministic=True),
                            ),
                        )
                        results.append(pb.ExecutionMutationResult(existed=row is not None))
                    elif which == "put_timer":
                        rec_t = _clone_timer(mutation.put_timer)
                        tk = timer_key_from_proto(rec_t.key)
                        rec_t.key.CopyFrom(tk.to_proto())
                        row = conn.execute(
                            "SELECT 1 FROM timers "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND timer_id=?",
                            (tk.namespace, tk.workflow_id, tk.run_id, tk.timer_id),
                        ).fetchone()
                        conn.execute(
                            """
                            INSERT INTO timers(
                                namespace, workflow_id, run_id, timer_id, status, payload
                            )
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(namespace, workflow_id, run_id, timer_id) DO UPDATE SET
                                status = excluded.status,
                                payload = excluded.payload
                            """,
                            (
                                tk.namespace,
                                tk.workflow_id,
                                tk.run_id,
                                tk.timer_id,
                                int(rec_t.status),
                                rec_t.SerializeToString(deterministic=True),
                            ),
                        )
                        results.append(pb.ExecutionMutationResult(existed=row is not None))
                    elif which == "put_event":
                        rec_e = _clone_event(mutation.put_event)
                        ek = event_key_from_proto(rec_e.key)
                        rec_e.key.CopyFrom(ek.to_proto())
                        row = conn.execute(
                            "SELECT 1 FROM events "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND event_id=?",
                            (ek.namespace, ek.workflow_id, ek.run_id, ek.event_id),
                        ).fetchone()
                        conn.execute(
                            """
                            INSERT INTO events(namespace, workflow_id, run_id, event_id, payload)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(namespace, workflow_id, run_id, event_id) DO UPDATE SET
                                payload = excluded.payload
                            """,
                            (
                                ek.namespace,
                                ek.workflow_id,
                                ek.run_id,
                                ek.event_id,
                                rec_e.SerializeToString(deterministic=True),
                            ),
                        )
                        results.append(pb.ExecutionMutationResult(existed=row is not None))
                    elif which == "delete_workflow":
                        wk = workflow_key_from_proto(mutation.delete_workflow)
                        row = conn.execute(
                            "SELECT status FROM workflows "
                            "WHERE namespace=? AND workflow_id=? AND run_id=?",
                            (wk.namespace, wk.workflow_id, wk.run_id),
                        ).fetchone()
                        if row is not None and _is_terminal_workflow(int(row[0])):
                            raise TerminalImmutableError(
                                f"cannot delete terminal workflow {wk.workflow_id}/{wk.run_id}"
                            )
                        conn.execute(
                            "DELETE FROM workflows "
                            "WHERE namespace=? AND workflow_id=? AND run_id=?",
                            (wk.namespace, wk.workflow_id, wk.run_id),
                        )
                        results.append(pb.ExecutionMutationResult(existed=row is not None))
                    elif which == "delete_activity":
                        ak = activity_key_from_proto(mutation.delete_activity)
                        row = conn.execute(
                            "SELECT status FROM activities "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND activity_id=?",
                            (ak.namespace, ak.workflow_id, ak.run_id, ak.activity_id),
                        ).fetchone()
                        if row is not None and _is_terminal_activity(int(row[0])):
                            raise TerminalImmutableError(
                                f"cannot delete terminal activity {ak.activity_id}"
                            )
                        conn.execute(
                            "DELETE FROM activities "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND activity_id=?",
                            (ak.namespace, ak.workflow_id, ak.run_id, ak.activity_id),
                        )
                        results.append(pb.ExecutionMutationResult(existed=row is not None))
                    elif which == "delete_timer":
                        tk = timer_key_from_proto(mutation.delete_timer)
                        cur = conn.execute(
                            "DELETE FROM timers "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND timer_id=?",
                            (tk.namespace, tk.workflow_id, tk.run_id, tk.timer_id),
                        )
                        results.append(pb.ExecutionMutationResult(existed=cur.rowcount > 0))
                    elif which == "delete_event":
                        ek = event_key_from_proto(mutation.delete_event)
                        cur = conn.execute(
                            "DELETE FROM events "
                            "WHERE namespace=? AND workflow_id=? AND run_id=? AND event_id=?",
                            (ek.namespace, ek.workflow_id, ek.run_id, ek.event_id),
                        )
                        results.append(pb.ExecutionMutationResult(existed=cur.rowcount > 0))
                    else:
                        raise ValueError(f"unsupported mutation variant {which!r}")

                receipt = pb.ExecutionOperationReceipt(
                    key=run_key.to_proto(),
                    operation_id=request.operation_id,
                    request_sha256=digest,
                    store_incarnation=self._incarnation,
                    applied=pb.ExecutionMutationResults(results=results),
                )
                self._save_op_tx(conn, run_key, request.operation_id, digest, receipt)
                return pb.ApplyExecutionMutationsResponse(receipt=receipt)

        return await asyncio.to_thread(_op)

    async def get_execution_operation(
        self, request: pb.GetExecutionOperationRequest
    ) -> pb.GetExecutionOperationResponse:
        validate(request)
        run_key = workflow_key_from_proto(request.key)

        def _op() -> pb.GetExecutionOperationResponse:
            with self._lock, self._tx() as conn:
                if request.store_incarnation != self._incarnation:
                    raise StoreIncarnationMismatchError(
                        f"store incarnation mismatch: got {request.store_incarnation!r}, "
                        f"want {self._incarnation!r}"
                    )
                row = conn.execute(
                    """
                    SELECT receipt FROM execution_operations
                    WHERE namespace=? AND workflow_id=? AND run_id=? AND operation_id=?
                    """,
                    (run_key.namespace, run_key.workflow_id, run_key.run_id, request.operation_id),
                ).fetchone()
                if row is None:
                    return pb.GetExecutionOperationResponse(found=False)
                receipt = pb.ExecutionOperationReceipt()
                receipt.ParseFromString(bytes(row[0]))
                return pb.GetExecutionOperationResponse(found=True, receipt=receipt)

        return await asyncio.to_thread(_op)

    # ------------------------------------------------------------------
    # Store + ClaimRunStore + EventDeliveryStore + QueryStore
    # ------------------------------------------------------------------

    async def claim_capability(self) -> pb.ClaimCapability:
        return CREATE_ONLY_CLAIMS

    async def event_delivery_capability(self) -> pb.EventDeliveryCapability:
        return CREATE_ONLY_EVENT_DELIVERY

    async def get_workflow(self, key: WorkflowKey) -> pb.WorkflowRecord | None:
        key.validate()

        def _op() -> pb.WorkflowRecord | None:
            with self._lock, self._tx() as conn:
                row = conn.execute(
                    "SELECT payload FROM workflows "
                    "WHERE namespace=? AND workflow_id=? AND run_id=?",
                    (key.namespace, key.workflow_id, key.run_id),
                ).fetchone()
                if row is None:
                    return None
                rec = pb.WorkflowRecord()
                rec.ParseFromString(bytes(row[0]))
                return rec

        return await asyncio.to_thread(_op)

    async def put_workflow(self, record: pb.WorkflowRecord) -> None:
        key = _validate_workflow_record(record)
        cloned = _clone_workflow(record)
        cloned.key.CopyFrom(key.to_proto())

        def _op() -> None:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, key)
                conn.execute(
                    """
                    INSERT INTO workflows(namespace, workflow_id, run_id, status, payload)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, workflow_id, run_id) DO UPDATE SET
                        status = excluded.status,
                        payload = excluded.payload
                    """,
                    (
                        key.namespace,
                        key.workflow_id,
                        key.run_id,
                        int(cloned.status),
                        cloned.SerializeToString(deterministic=True),
                    ),
                )
                self._update_latest_tx(conn, cloned, self._now())

        await asyncio.to_thread(_op)

    async def get_latest_workflow_run(
        self, namespace: str, workflow_id: str
    ) -> pb.LatestWorkflowRunPointer | None:
        ns = namespace or DEFAULT_NAMESPACE
        _validate_pointer_key(ns, workflow_id)

        def _op() -> pb.LatestWorkflowRunPointer | None:
            with self._lock, self._tx() as conn:
                row = conn.execute(
                    "SELECT payload FROM latest_pointers WHERE namespace=? AND workflow_id=?",
                    (ns, workflow_id),
                ).fetchone()
                if row is None:
                    return None
                ptr = pb.LatestWorkflowRunPointer()
                ptr.ParseFromString(bytes(row[0]))
                ref_key = workflow_key_from_proto(ptr.key)
                wf_row = conn.execute(
                    "SELECT payload FROM workflows "
                    "WHERE namespace=? AND workflow_id=? AND run_id=?",
                    (ref_key.namespace, ref_key.workflow_id, ref_key.run_id),
                ).fetchone()
                ref: pb.WorkflowRecord | None = None
                if wf_row is not None:
                    ref = pb.WorkflowRecord()
                    ref.ParseFromString(bytes(wf_row[0]))
                if not _validate_latest_workflow_run_reference(ptr, ref):
                    return None
                return ptr

        return await asyncio.to_thread(_op)

    async def delete_workflow(self, key: WorkflowKey) -> bool:
        key.validate()

        def _op() -> bool:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, key)
                cur = conn.execute(
                    "DELETE FROM workflows WHERE namespace=? AND workflow_id=? AND run_id=?",
                    (key.namespace, key.workflow_id, key.run_id),
                )
                return cur.rowcount > 0

        return await asyncio.to_thread(_op)

    async def delete_run(self, key: WorkflowKey) -> int:
        key.validate()

        def _op() -> int:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, key)
                return self._delete_unprotected_run_tx(conn, key)

        return await asyncio.to_thread(_op)

    async def get_activity(self, key: ActivityKey) -> pb.ActivityRecord | None:
        key.validate()

        def _op() -> pb.ActivityRecord | None:
            with self._lock, self._tx() as conn:
                row = conn.execute(
                    "SELECT payload FROM activities "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND activity_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.activity_id),
                ).fetchone()
                if row is None:
                    return None
                rec = pb.ActivityRecord()
                rec.ParseFromString(bytes(row[0]))
                return rec

        return await asyncio.to_thread(_op)

    async def put_activity(self, record: pb.ActivityRecord) -> None:
        key = _validate_activity_record(record)
        cloned = _clone_activity(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> None:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, run_key)
                conn.execute(
                    """
                    INSERT INTO activities(
                        namespace, workflow_id, run_id, activity_id, status, payload
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, workflow_id, run_id, activity_id) DO UPDATE SET
                        status = excluded.status,
                        payload = excluded.payload
                    """,
                    (
                        key.namespace,
                        key.workflow_id,
                        key.run_id,
                        key.activity_id,
                        int(cloned.status),
                        cloned.SerializeToString(deterministic=True),
                    ),
                )

        await asyncio.to_thread(_op)

    async def list_activities(self, key: WorkflowKey) -> list[pb.ActivityRecord]:
        key.validate()

        def _op() -> list[pb.ActivityRecord]:
            with self._lock, self._tx() as conn:
                rows = conn.execute(
                    """
                    SELECT payload FROM activities
                    WHERE namespace=? AND workflow_id=? AND run_id=?
                    ORDER BY activity_id
                    """,
                    (key.namespace, key.workflow_id, key.run_id),
                ).fetchall()
                out: list[pb.ActivityRecord] = []
                for (blob,) in rows:
                    rec = pb.ActivityRecord()
                    rec.ParseFromString(bytes(blob))
                    out.append(rec)
                return out

        return await asyncio.to_thread(_op)

    async def delete_activity(self, key: ActivityKey) -> bool:
        key.validate()
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> bool:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, run_key)
                cur = conn.execute(
                    "DELETE FROM activities "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND activity_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.activity_id),
                )
                return cur.rowcount > 0

        return await asyncio.to_thread(_op)

    async def get_timer(self, key: TimerKey) -> pb.TimerRecord | None:
        key.validate()

        def _op() -> pb.TimerRecord | None:
            with self._lock, self._tx() as conn:
                row = conn.execute(
                    "SELECT payload FROM timers "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND timer_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.timer_id),
                ).fetchone()
                if row is None:
                    return None
                rec = pb.TimerRecord()
                rec.ParseFromString(bytes(row[0]))
                return rec

        return await asyncio.to_thread(_op)

    async def put_timer(self, record: pb.TimerRecord) -> None:
        key = _validate_timer_record(record)
        cloned = _clone_timer(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> None:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, run_key)
                conn.execute(
                    """
                    INSERT INTO timers(namespace, workflow_id, run_id, timer_id, status, payload)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, workflow_id, run_id, timer_id) DO UPDATE SET
                        status = excluded.status,
                        payload = excluded.payload
                    """,
                    (
                        key.namespace,
                        key.workflow_id,
                        key.run_id,
                        key.timer_id,
                        int(cloned.status),
                        cloned.SerializeToString(deterministic=True),
                    ),
                )

        await asyncio.to_thread(_op)

    async def list_timers(self, key: WorkflowKey, status: pb.TimerStatus) -> list[pb.TimerRecord]:
        key.validate()

        def _op() -> list[pb.TimerRecord]:
            with self._lock, self._tx() as conn:
                if status == pb.TIMER_STATUS_UNSPECIFIED:
                    rows = conn.execute(
                        "SELECT payload FROM timers "
                        "WHERE namespace=? AND workflow_id=? AND run_id=? ORDER BY timer_id",
                        (key.namespace, key.workflow_id, key.run_id),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT payload FROM timers "
                        "WHERE namespace=? AND workflow_id=? AND run_id=? AND status=? "
                        "ORDER BY timer_id",
                        (key.namespace, key.workflow_id, key.run_id, int(status)),
                    ).fetchall()
                out: list[pb.TimerRecord] = []
                for (blob,) in rows:
                    rec = pb.TimerRecord()
                    rec.ParseFromString(bytes(blob))
                    out.append(rec)
                return out

        return await asyncio.to_thread(_op)

    async def delete_timer(self, key: TimerKey) -> bool:
        key.validate()
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> bool:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, run_key)
                cur = conn.execute(
                    "DELETE FROM timers "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND timer_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.timer_id),
                )
                return cur.rowcount > 0

        return await asyncio.to_thread(_op)

    async def get_event(self, key: EventKey) -> pb.EventRecord | None:
        key.validate()

        def _op() -> pb.EventRecord | None:
            with self._lock, self._tx() as conn:
                row = conn.execute(
                    "SELECT payload FROM events "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND event_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.event_id),
                ).fetchone()
                if row is None:
                    return None
                rec = pb.EventRecord()
                rec.ParseFromString(bytes(row[0]))
                return rec

        return await asyncio.to_thread(_op)

    async def put_event(self, record: pb.EventRecord) -> None:
        key = _validate_event_record(record)
        cloned = _clone_event(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> None:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, run_key)
                conn.execute(
                    """
                    INSERT INTO events(namespace, workflow_id, run_id, event_id, payload)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, workflow_id, run_id, event_id) DO UPDATE SET
                        payload = excluded.payload
                    """,
                    (
                        key.namespace,
                        key.workflow_id,
                        key.run_id,
                        key.event_id,
                        cloned.SerializeToString(deterministic=True),
                    ),
                )

        await asyncio.to_thread(_op)

    async def deliver_event(self, record: pb.EventRecord) -> pb.EventDeliveryDisposition:
        key = _validate_event_delivery_record(record)
        cloned = _clone_event(record)
        cloned.key.CopyFrom(key.to_proto())
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> pb.EventDeliveryDisposition:
            with self._lock, self._tx(immediate=True) as conn:
                fence = self._load_fence_tx(conn, run_key)
                if fence is not None and fence.retired:
                    raise RunRetiredError(f"run {run_key.workflow_id}/{run_key.run_id} is retired")
                row = conn.execute(
                    "SELECT payload FROM events "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND event_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.event_id),
                ).fetchone()
                if row is not None:
                    existing = pb.EventRecord()
                    existing.ParseFromString(bytes(row[0]))
                    _validate_event_delivery_record(existing, expected_key=key)
                    if _same_event_payload(existing, cloned):
                        return pb.EVENT_DELIVERY_DISPOSITION_IDEMPOTENT
                    raise EventDeliveryConflictError(key)
                conn.execute(
                    "INSERT INTO events(namespace, workflow_id, run_id, event_id, payload) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        key.namespace,
                        key.workflow_id,
                        key.run_id,
                        key.event_id,
                        cloned.SerializeToString(deterministic=True),
                    ),
                )
                return pb.EVENT_DELIVERY_DISPOSITION_CREATED

        return await asyncio.to_thread(_op)

    async def list_events(self, key: WorkflowKey) -> list[pb.EventRecord]:
        key.validate()

        def _op() -> list[pb.EventRecord]:
            with self._lock, self._tx() as conn:
                rows = conn.execute(
                    "SELECT payload FROM events "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? ORDER BY event_id",
                    (key.namespace, key.workflow_id, key.run_id),
                ).fetchall()
                out: list[pb.EventRecord] = []
                for (blob,) in rows:
                    rec = pb.EventRecord()
                    rec.ParseFromString(bytes(blob))
                    out.append(rec)
                return out

        return await asyncio.to_thread(_op)

    async def delete_event(self, key: EventKey) -> bool:
        key.validate()
        run_key = WorkflowKey(
            namespace=key.namespace, workflow_id=key.workflow_id, run_id=key.run_id
        )

        def _op() -> bool:
            with self._lock, self._tx(immediate=True) as conn:
                self._check_unprotected_tx(conn, run_key)
                cur = conn.execute(
                    "DELETE FROM events "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND event_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.event_id),
                )
                return cur.rowcount > 0

        return await asyncio.to_thread(_op)

    async def get_claim(self, key: ClaimKey) -> pb.ClaimRecord | None:
        key.validate()

        def _op() -> pb.ClaimRecord | None:
            with self._lock, self._tx() as conn:
                row = conn.execute(
                    "SELECT payload FROM claims "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND claim_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.claim_id),
                ).fetchone()
                if row is None:
                    return None
                rec = pb.ClaimRecord()
                rec.ParseFromString(bytes(row[0]))
                return rec

        return await asyncio.to_thread(_op)

    async def try_create_claim(self, record: pb.ClaimRecord) -> bool:
        key = _validate_claim_record(record)
        cloned = _clone_claim(record)
        cloned.key.CopyFrom(key.to_proto())

        def _op() -> bool:
            with self._lock, self._tx(immediate=True) as conn:
                if key.workflow_id != _CONCURRENCY_WORKFLOW_ID:
                    self._check_unprotected_tx(
                        conn,
                        WorkflowKey(
                            namespace=key.namespace,
                            workflow_id=key.workflow_id,
                            run_id=key.run_id,
                        ),
                    )
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO claims(namespace, workflow_id, run_id, claim_id, payload)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        key.namespace,
                        key.workflow_id,
                        key.run_id,
                        key.claim_id,
                        cloned.SerializeToString(deterministic=True),
                    ),
                )
                return cur.rowcount > 0

        return await asyncio.to_thread(_op)

    async def delete_claim(self, key: ClaimKey) -> bool:
        key.validate()

        def _op() -> bool:
            with self._lock, self._tx(immediate=True) as conn:
                if key.workflow_id != _CONCURRENCY_WORKFLOW_ID:
                    self._check_unprotected_tx(
                        conn,
                        WorkflowKey(
                            namespace=key.namespace,
                            workflow_id=key.workflow_id,
                            run_id=key.run_id,
                        ),
                    )
                cur = conn.execute(
                    "DELETE FROM claims "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? AND claim_id=?",
                    (key.namespace, key.workflow_id, key.run_id, key.claim_id),
                )
                return cur.rowcount > 0

        return await asyncio.to_thread(_op)

    async def list_claims(self, key: WorkflowKey) -> list[pb.ClaimRecord]:
        key.validate()

        def _op() -> list[pb.ClaimRecord]:
            with self._lock, self._tx() as conn:
                rows = conn.execute(
                    "SELECT payload FROM claims "
                    "WHERE namespace=? AND workflow_id=? AND run_id=? ORDER BY claim_id",
                    (key.namespace, key.workflow_id, key.run_id),
                ).fetchall()
                out: list[pb.ClaimRecord] = []
                for (blob,) in rows:
                    rec = pb.ClaimRecord()
                    rec.ParseFromString(bytes(blob))
                    out.append(rec)
                return out

        return await asyncio.to_thread(_op)

    async def due_timers(self, namespace: str, now: datetime) -> list[DueTimer]:
        if namespace:
            _validate_pointer_key(namespace, "placeholder")
        now_utc = now.astimezone(UTC) if now.tzinfo is not None else now.replace(tzinfo=UTC)

        def _op() -> list[DueTimer]:
            with self._lock, self._tx() as conn:
                if namespace:
                    rows = conn.execute(
                        """
                        SELECT t.payload, w.payload
                        FROM timers t
                        JOIN workflows w
                          ON t.namespace = w.namespace
                         AND t.workflow_id = w.workflow_id
                         AND t.run_id = w.run_id
                        WHERE t.namespace = ?
                          AND t.status = ?
                          AND w.status = ?
                        """,
                        (
                            namespace,
                            int(pb.TIMER_STATUS_SCHEDULED),
                            int(pb.WORKFLOW_STATUS_IN_PROGRESS),
                        ),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT t.payload, w.payload
                        FROM timers t
                        JOIN workflows w
                          ON t.namespace = w.namespace
                         AND t.workflow_id = w.workflow_id
                         AND t.run_id = w.run_id
                        WHERE t.status = ?
                          AND w.status = ?
                        """,
                        (int(pb.TIMER_STATUS_SCHEDULED), int(pb.WORKFLOW_STATUS_IN_PROGRESS)),
                    ).fetchall()
                due: list[DueTimer] = []
                for timer_blob, wf_blob in rows:
                    timer = pb.TimerRecord()
                    timer.ParseFromString(bytes(timer_blob))
                    if (
                        not timer.HasField("fire_at")
                        or _timestamp_from_proto(timer.fire_at) > now_utc
                    ):
                        continue
                    wf = pb.WorkflowRecord()
                    wf.ParseFromString(bytes(wf_blob))
                    due.append(
                        DueTimer(
                            key=timer_key_from_proto(timer.key),
                            record=timer,
                            workflow=wf,
                        )
                    )
                due.sort(
                    key=lambda d: (
                        _timestamp_from_proto(d.record.fire_at),
                        d.key.namespace,
                        d.key.workflow_id,
                        d.key.run_id,
                        d.key.timer_id,
                    )
                )
                return due

        return await asyncio.to_thread(_op)

    async def list_workflows(
        self,
        namespace: str,
        workflow_id: str,
        status: pb.WorkflowStatus,
        *,
        order_by: str = "",
        page_size: int = 0,
        page_token: str = "",
    ) -> tuple[list[pb.WorkflowRecord], str]:
        _ = (order_by, page_size, page_token)

        def _op() -> list[pb.WorkflowRecord]:
            with self._lock, self._tx() as conn:
                clauses: list[str] = []
                params: list[object] = []
                if namespace:
                    clauses.append("namespace = ?")
                    params.append(namespace)
                if workflow_id:
                    clauses.append("workflow_id = ?")
                    params.append(workflow_id)
                if status != pb.WORKFLOW_STATUS_UNSPECIFIED:
                    clauses.append("status = ?")
                    params.append(int(status))
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                rows = conn.execute(
                    f"SELECT payload FROM workflows {where} "
                    "ORDER BY namespace, workflow_id, run_id",
                    params,
                ).fetchall()
                out: list[pb.WorkflowRecord] = []
                for (blob,) in rows:
                    rec = pb.WorkflowRecord()
                    rec.ParseFromString(bytes(blob))
                    out.append(rec)
                return out

        return await asyncio.to_thread(_op), ""

    async def list_activities_query(
        self,
        namespace: str,
        workflow_id: str,
        run_id: str,
        status: pb.ActivityStatus,
        *,
        order_by: str = "",
        page_size: int = 0,
        page_token: str = "",
    ) -> tuple[list[pb.ActivityRecord], str]:
        _ = (order_by, page_size, page_token)

        def _op() -> list[pb.ActivityRecord]:
            with self._lock, self._tx() as conn:
                clauses: list[str] = []
                params: list[object] = []
                if namespace:
                    clauses.append("namespace = ?")
                    params.append(namespace)
                if workflow_id:
                    clauses.append("workflow_id = ?")
                    params.append(workflow_id)
                if run_id:
                    clauses.append("run_id = ?")
                    params.append(run_id)
                if status != pb.ACTIVITY_STATUS_UNSPECIFIED:
                    clauses.append("status = ?")
                    params.append(int(status))
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                rows = conn.execute(
                    f"SELECT payload FROM activities {where} "
                    "ORDER BY namespace, workflow_id, run_id, activity_id",
                    params,
                ).fetchall()
                out: list[pb.ActivityRecord] = []
                for (blob,) in rows:
                    rec = pb.ActivityRecord()
                    rec.ParseFromString(bytes(blob))
                    out.append(rec)
                return out

        return await asyncio.to_thread(_op), ""

    async def sweep(self, namespace: str, now: datetime, max_age: timedelta) -> int:
        if max_age <= timedelta(0):
            raise ValueError("max_age must be positive")
        now_utc = now.astimezone(UTC) if now.tzinfo is not None else now.replace(tzinfo=UTC)
        cutoff = now_utc - max_age

        def _op() -> int:
            with self._lock, self._tx(immediate=True) as conn:
                if namespace:
                    rows = conn.execute(
                        "SELECT payload FROM workflows WHERE namespace = ? AND status = ?",
                        (namespace, int(pb.WORKFLOW_STATUS_COMPLETED)),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT payload FROM workflows WHERE status = ?",
                        (int(pb.WORKFLOW_STATUS_COMPLETED),),
                    ).fetchall()
                candidates: list[WorkflowKey] = []
                for (blob,) in rows:
                    wf = pb.WorkflowRecord()
                    wf.ParseFromString(bytes(blob))
                    if (
                        not wf.HasField("completed_at")
                        or _timestamp_from_proto(wf.completed_at) > cutoff
                    ):
                        continue
                    wk = workflow_key_from_proto(wf.key)
                    self._check_unprotected_tx(conn, wk)
                    candidates.append(wk)
                for wk in candidates:
                    self._delete_unprotected_run_tx(conn, wk)
                return len(candidates)

        return await asyncio.to_thread(_op)
