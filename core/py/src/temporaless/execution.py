from __future__ import annotations

import hashlib
from typing import Protocol, runtime_checkable

from google.protobuf.message import Message
from protovalidate import ValidationError, validate

from temporaless.storage import RunRecordValidationError
from temporaless.v1 import temporaless_pb2 as pb

FENCED_EXECUTION_UNSUPPORTED = pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED
FENCED_EXECUTION_ATOMIC_RUN_MUTATIONS = pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS
MAX_EXECUTION_GENERATION = 9223372036854775807
DEFAULT_MAX_EXECUTION_BATCH_BYTES = 8 << 20


class FencedExecutionError(RuntimeError):
    """Base error for fenced execution capability and coordination failures."""


class FencedExecutionUnsupportedError(FencedExecutionError):
    """Requested fencing has no qualified implementation; never fall back."""


class ExecutionBusyError(FencedExecutionError):
    """Another live, non-expired holder currently owns the workflow run."""


class ExecutionFenceError(FencedExecutionError):
    """Execution authority was lost, expired, superseded, or violated a fence."""


class StoreIncarnationMismatchError(ExecutionFenceError):
    """Caller store incarnation does not match the backend incarnation."""


class OperationConflictError(ExecutionFenceError):
    """An operation_id was reused with different canonical request contents."""


class FencedRunProtectedError(ExecutionFenceError):
    """A tokenless legacy mutation targeted a fenced-protected run."""


class TerminalImmutableError(ExecutionFenceError):
    """Attempted to overwrite or delete an immutable terminal record."""


class GenerationExhaustedError(ExecutionFenceError):
    """Run generation tombstone reached its maximum bound and cannot wrap."""


class RunRetiredError(ExecutionFenceError):
    """Run has been retired and refuses further acquisitions or mutations."""


def is_fenced_coordination_error(exc: BaseException) -> bool:
    """Return True when exc is a fenced coordination/authority failure."""
    return isinstance(exc, ExecutionFenceError)


def current_fenced_execution_capability(value: int) -> pb.FencedExecutionCapability:
    if value in (
        pb.FENCED_EXECUTION_CAPABILITY_UNSPECIFIED,
        pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED,
    ):
        return pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED
    if value == pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS:
        return pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS
    raise FencedExecutionUnsupportedError(
        f"fenced execution is not implemented: capability {value}"
    )


def validate_fenced_execution_capabilities(
    response: pb.GetStoreCapabilitiesResponse,
) -> tuple[pb.FencedExecutionCapability, str]:
    capability = current_fenced_execution_capability(response.fenced_execution_capability)
    incarnation = response.fenced_execution_store_incarnation
    if capability == pb.FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS:
        encoded = incarnation.encode("utf-8")
        if not (1 <= len(encoded) <= 256):
            raise FencedExecutionUnsupportedError(
                "store advertised ATOMIC_RUN_MUTATIONS without a valid store incarnation"
            )
        return capability, incarnation
    return pb.FENCED_EXECUTION_CAPABILITY_UNSUPPORTED, ""


def execution_request_sha256(message: Message) -> bytes:
    """Compute canonical server-side request digest per temporaless.proto."""
    full_name = message.DESCRIPTOR.full_name.encode("utf-8")
    payload = message.SerializeToString(deterministic=True)
    return hashlib.sha256(full_name + b"\x00" + payload).digest()


def _validate_receipt_envelope(
    response: Message,
    kind: str,
) -> None:
    try:
        validate(response)
    except ValidationError as exc:
        raise RunRecordValidationError(f"invalid {kind} response: {exc}") from exc


def validate_acquire_execution_response(
    request: pb.AcquireExecutionRequest,
    response: pb.AcquireExecutionResponse,
) -> None:
    _validate_receipt_envelope(response, "acquire execution")
    receipt = response.receipt
    if receipt.key != request.key:
        raise RunRecordValidationError("acquire receipt key does not match request")
    if receipt.operation_id != request.operation_id:
        raise RunRecordValidationError("acquire receipt operation_id does not match request")
    if receipt.store_incarnation != request.store_incarnation:
        raise RunRecordValidationError("acquire receipt store_incarnation does not match request")
    token = receipt.acquired.token
    if (
        token.owner_id != request.options.owner_id
        or token.acquisition_id != request.options.acquisition_id
    ):
        raise RunRecordValidationError("acquire receipt token identity does not match request")


def validate_renew_execution_response(
    request: pb.RenewExecutionRequest,
    response: pb.RenewExecutionResponse,
) -> None:
    _validate_receipt_envelope(response, "renew execution")
    receipt = response.receipt
    if receipt.key != request.token.key:
        raise RunRecordValidationError("renew receipt key does not match request")
    if receipt.operation_id != request.operation_id:
        raise RunRecordValidationError("renew receipt operation_id does not match request")
    if receipt.store_incarnation != request.token.store_incarnation:
        raise RunRecordValidationError("renew receipt store_incarnation does not match request")
    if receipt.renewed.token != request.token:
        raise RunRecordValidationError("renew receipt token does not match request token")


def validate_release_execution_response(
    request: pb.ReleaseExecutionRequest,
    response: pb.ReleaseExecutionResponse,
) -> None:
    _validate_receipt_envelope(response, "release execution")
    receipt = response.receipt
    if receipt.key != request.token.key:
        raise RunRecordValidationError("release receipt key does not match request")
    if receipt.operation_id != request.operation_id:
        raise RunRecordValidationError("release receipt operation_id does not match request")
    if receipt.store_incarnation != request.token.store_incarnation:
        raise RunRecordValidationError("release receipt store_incarnation does not match request")
    if receipt.released != request.token:
        raise RunRecordValidationError("release receipt token does not match request token")


def validate_apply_execution_mutations_response(
    request: pb.ApplyExecutionMutationsRequest,
    response: pb.ApplyExecutionMutationsResponse,
) -> None:
    _validate_receipt_envelope(response, "apply execution mutations")
    receipt = response.receipt
    if receipt.key != request.token.key:
        raise RunRecordValidationError("applied receipt key does not match request")
    if receipt.operation_id != request.operation_id:
        raise RunRecordValidationError("applied receipt operation_id does not match request")
    if receipt.store_incarnation != request.token.store_incarnation:
        raise RunRecordValidationError("applied receipt store_incarnation does not match request")
    if len(receipt.applied.results) != len(request.mutations):
        raise RunRecordValidationError(
            "applied receipt result count does not match requested mutation count"
        )


def validate_get_execution_operation_response(
    request: pb.GetExecutionOperationRequest,
    response: pb.GetExecutionOperationResponse,
) -> None:
    _validate_receipt_envelope(response, "get execution operation")
    if not response.found:
        return
    receipt = response.receipt
    if receipt.key != request.key:
        raise RunRecordValidationError("execution operation receipt key does not match request")
    if receipt.operation_id != request.operation_id:
        raise RunRecordValidationError(
            "execution operation receipt operation_id does not match request"
        )
    if receipt.store_incarnation != request.store_incarnation:
        raise RunRecordValidationError(
            "execution operation receipt store_incarnation does not match request"
        )


@runtime_checkable
class FencedExecutionStore(Protocol):
    """Atomic run-ownership boundary enforcing fenced execution leases,
    monotonic generations, idempotent receipts, and protected-run exclusion.
    """

    async def get_store_capabilities(
        self, request: pb.GetStoreCapabilitiesRequest
    ) -> pb.GetStoreCapabilitiesResponse: ...

    async def acquire_execution(
        self, request: pb.AcquireExecutionRequest
    ) -> pb.AcquireExecutionResponse: ...

    async def renew_execution(
        self, request: pb.RenewExecutionRequest
    ) -> pb.RenewExecutionResponse: ...

    async def release_execution(
        self, request: pb.ReleaseExecutionRequest
    ) -> pb.ReleaseExecutionResponse: ...

    async def apply_execution_mutations(
        self, request: pb.ApplyExecutionMutationsRequest
    ) -> pb.ApplyExecutionMutationsResponse: ...

    async def get_execution_operation(
        self, request: pb.GetExecutionOperationRequest
    ) -> pb.GetExecutionOperationResponse: ...
