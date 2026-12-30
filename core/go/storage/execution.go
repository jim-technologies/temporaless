package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"buf.build/go/protovalidate"
	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// FencedExecutionUnsupported capability alias for convenience.
	FencedExecutionUnsupported = temporalessv1.FencedExecutionCapability_FENCED_EXECUTION_CAPABILITY_UNSUPPORTED
	// FencedExecutionAtomicRunMutations advertises full atomic run-ownership fencing.
	FencedExecutionAtomicRunMutations = temporalessv1.FencedExecutionCapability_FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS

	// MaxExecutionGeneration matches temporaless.proto ExecutionToken.generation upper bound.
	MaxExecutionGeneration uint64 = 9223372036854775807
	// DefaultMaxExecutionBatchBytes caps serialized ApplyExecutionMutationsRequest payloads.
	DefaultMaxExecutionBatchBytes = 8 << 20
)

var (
	// ErrFencedExecutionUnsupported refuses requested fencing without falling back
	// to an unfenced write.
	ErrFencedExecutionUnsupported = errors.New("fenced execution is not implemented")
	// ErrExecutionBusy indicates a live, non-expired holder currently owns the run.
	ErrExecutionBusy = errors.New("execution lease is busy")
	// ErrExecutionFence indicates the presented token is expired, superseded,
	// released, or otherwise no longer holds current execution authority.
	ErrExecutionFence = errors.New("execution authority lost or fenced")
	// ErrStoreIncarnationMismatch indicates the caller's expected store incarnation
	// does not match the backend's durable incarnation.
	ErrStoreIncarnationMismatch = errors.New("store incarnation mismatch")
	// ErrOperationConflict indicates an operation_id was reused with different
	// canonical request contents.
	ErrOperationConflict = errors.New("execution operation id conflict")
	// ErrFencedRunProtected indicates a legacy tokenless mutation targeted a run
	// protected by fenced execution.
	ErrFencedRunProtected = errors.New("tokenless mutation refused on fenced-protected run")
	// ErrTerminalImmutable indicates an attempt to overwrite or remove a terminal
	// workflow or activity record.
	ErrTerminalImmutable = errors.New("terminal record is immutable")
	// ErrGenerationExhausted indicates the run's monotonic fencing generation
	// reached MaxExecutionGeneration and cannot wrap.
	ErrGenerationExhausted = errors.New("execution generation exhausted")
	// ErrRunRetired indicates the run has been retired and can no longer execute
	// or accept mutations.
	ErrRunRetired = errors.New("execution run is retired")
)

// IsFencedCoordinationError reports whether err is a fenced-execution authority
// or coordination failure that must abort the stale holder without marking the
// workflow FAILED or releasing a successor's lease.
func IsFencedCoordinationError(err error) bool {
	return errors.Is(err, ErrExecutionFence) ||
		errors.Is(err, ErrStoreIncarnationMismatch) ||
		errors.Is(err, ErrOperationConflict) ||
		errors.Is(err, ErrFencedRunProtected) ||
		errors.Is(err, ErrTerminalImmutable) ||
		errors.Is(err, ErrGenerationExhausted) ||
		errors.Is(err, ErrRunRetired)
}

// FencedExecutionStore is the atomic run-ownership boundary. Qualified
// implementations enforce single-transaction lease validation, monotonic
// generation fencing, idempotent operation receipts, terminal immutability,
// and tokenless legacy mutation refusal on protected runs.
type FencedExecutionStore interface {
	GetStoreCapabilities(context.Context, *temporalessv1.GetStoreCapabilitiesRequest) (*temporalessv1.GetStoreCapabilitiesResponse, error)
	AcquireExecution(context.Context, *temporalessv1.AcquireExecutionRequest) (*temporalessv1.AcquireExecutionResponse, error)
	RenewExecution(context.Context, *temporalessv1.RenewExecutionRequest) (*temporalessv1.RenewExecutionResponse, error)
	ReleaseExecution(context.Context, *temporalessv1.ReleaseExecutionRequest) (*temporalessv1.ReleaseExecutionResponse, error)
	ApplyExecutionMutations(context.Context, *temporalessv1.ApplyExecutionMutationsRequest) (*temporalessv1.ApplyExecutionMutationsResponse, error)
	GetExecutionOperation(context.Context, *temporalessv1.GetExecutionOperationRequest) (*temporalessv1.GetExecutionOperationResponse, error)
}

// CurrentFencedExecutionCapability normalizes known fenced-execution capability
// values and rejects unknown future values fail-closed.
func CurrentFencedExecutionCapability(value temporalessv1.FencedExecutionCapability) (temporalessv1.FencedExecutionCapability, error) {
	switch value {
	case temporalessv1.FencedExecutionCapability_FENCED_EXECUTION_CAPABILITY_UNSPECIFIED,
		FencedExecutionUnsupported:
		return FencedExecutionUnsupported, nil
	case FencedExecutionAtomicRunMutations:
		return FencedExecutionAtomicRunMutations, nil
	default:
		return 0, fmt.Errorf("%w: capability %s", ErrFencedExecutionUnsupported, value)
	}
}

// ValidateFencedExecutionCapabilities validates both capability and incarnation
// consistency on a GetStoreCapabilitiesResponse.
func ValidateFencedExecutionCapabilities(
	resp *temporalessv1.GetStoreCapabilitiesResponse,
) (temporalessv1.FencedExecutionCapability, string, error) {
	if resp == nil {
		return FencedExecutionUnsupported, "", nil
	}
	capability, err := CurrentFencedExecutionCapability(resp.GetFencedExecutionCapability())
	if err != nil {
		return 0, "", err
	}
	incarnation := resp.GetFencedExecutionStoreIncarnation()
	if capability == FencedExecutionAtomicRunMutations {
		if len(incarnation) == 0 || len(incarnation) > 256 {
			return 0, "", fmt.Errorf(
				"%w: store advertised %s without a valid store incarnation",
				ErrFencedExecutionUnsupported,
				capability,
			)
		}
		return capability, incarnation, nil
	}
	return FencedExecutionUnsupported, "", nil
}

// ExecutionRequestSHA256 computes the canonical server-side request digest
// defined by temporaless.proto: SHA-256(full_type_name + "\x00" + deterministic_proto).
func ExecutionRequestSHA256(message proto.Message) ([]byte, error) {
	if message == nil {
		return nil, fmt.Errorf("request message is required")
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
	if err != nil {
		return nil, err
	}
	fullName := string(message.ProtoReflect().Descriptor().FullName())
	hasher := sha256.New()
	hasher.Write([]byte(fullName))
	hasher.Write([]byte{0})
	hasher.Write(payload)
	return hasher.Sum(nil), nil
}

// ValidateAcquireExecutionResponse checks that an AcquireExecution response
// receipt is valid and matches its request identity.
func ValidateAcquireExecutionResponse(
	req *temporalessv1.AcquireExecutionRequest,
	resp *temporalessv1.AcquireExecutionResponse,
) error {
	if resp == nil {
		return corruptRecordf("acquire execution response is required")
	}
	if err := protovalidate.Validate(resp); err != nil {
		return corruptRecordf("invalid acquire execution response: %v", err)
	}
	receipt := resp.GetReceipt()
	if !proto.Equal(receipt.GetKey(), req.GetKey()) {
		return corruptRecordf("acquire receipt key does not match request")
	}
	if receipt.GetOperationId() != req.GetOperationId() {
		return corruptRecordf("acquire receipt operation_id does not match request")
	}
	if receipt.GetStoreIncarnation() != req.GetStoreIncarnation() {
		return corruptRecordf("acquire receipt store_incarnation does not match request")
	}
	token := receipt.GetAcquired().GetToken()
	if token.GetOwnerId() != req.GetOptions().GetOwnerId() ||
		token.GetAcquisitionId() != req.GetOptions().GetAcquisitionId() {
		return corruptRecordf("acquire receipt token identity does not match request")
	}
	return nil
}

// ValidateRenewExecutionResponse checks that a RenewExecution response receipt
// is valid and matches the requested token and operation_id.
func ValidateRenewExecutionResponse(
	req *temporalessv1.RenewExecutionRequest,
	resp *temporalessv1.RenewExecutionResponse,
) error {
	if resp == nil {
		return corruptRecordf("renew execution response is required")
	}
	if err := protovalidate.Validate(resp); err != nil {
		return corruptRecordf("invalid renew execution response: %v", err)
	}
	receipt := resp.GetReceipt()
	if !proto.Equal(receipt.GetKey(), req.GetToken().GetKey()) {
		return corruptRecordf("renew receipt key does not match request")
	}
	if receipt.GetOperationId() != req.GetOperationId() {
		return corruptRecordf("renew receipt operation_id does not match request")
	}
	if receipt.GetStoreIncarnation() != req.GetToken().GetStoreIncarnation() {
		return corruptRecordf("renew receipt store_incarnation does not match request")
	}
	if !proto.Equal(receipt.GetRenewed().GetToken(), req.GetToken()) {
		return corruptRecordf("renew receipt token does not match request token")
	}
	return nil
}

// ValidateReleaseExecutionResponse checks that a ReleaseExecution response
// receipt is valid and matches the requested token and operation_id.
func ValidateReleaseExecutionResponse(
	req *temporalessv1.ReleaseExecutionRequest,
	resp *temporalessv1.ReleaseExecutionResponse,
) error {
	if resp == nil {
		return corruptRecordf("release execution response is required")
	}
	if err := protovalidate.Validate(resp); err != nil {
		return corruptRecordf("invalid release execution response: %v", err)
	}
	receipt := resp.GetReceipt()
	if !proto.Equal(receipt.GetKey(), req.GetToken().GetKey()) {
		return corruptRecordf("release receipt key does not match request")
	}
	if receipt.GetOperationId() != req.GetOperationId() {
		return corruptRecordf("release receipt operation_id does not match request")
	}
	if receipt.GetStoreIncarnation() != req.GetToken().GetStoreIncarnation() {
		return corruptRecordf("release receipt store_incarnation does not match request")
	}
	if !proto.Equal(receipt.GetReleased(), req.GetToken()) {
		return corruptRecordf("release receipt token does not match request token")
	}
	return nil
}

// ValidateApplyExecutionMutationsResponse checks that an ApplyExecutionMutations
// response receipt is valid and matches the requested token, operation_id, and
// mutation batch length.
func ValidateApplyExecutionMutationsResponse(
	req *temporalessv1.ApplyExecutionMutationsRequest,
	resp *temporalessv1.ApplyExecutionMutationsResponse,
) error {
	if resp == nil {
		return corruptRecordf("apply execution mutations response is required")
	}
	if err := protovalidate.Validate(resp); err != nil {
		return corruptRecordf("invalid apply execution mutations response: %v", err)
	}
	receipt := resp.GetReceipt()
	if !proto.Equal(receipt.GetKey(), req.GetToken().GetKey()) {
		return corruptRecordf("applied receipt key does not match request")
	}
	if receipt.GetOperationId() != req.GetOperationId() {
		return corruptRecordf("applied receipt operation_id does not match request")
	}
	if receipt.GetStoreIncarnation() != req.GetToken().GetStoreIncarnation() {
		return corruptRecordf("applied receipt store_incarnation does not match request")
	}
	if len(receipt.GetApplied().GetResults()) != len(req.GetMutations()) {
		return corruptRecordf(
			"applied receipt result count %d does not match mutation count %d",
			len(receipt.GetApplied().GetResults()),
			len(req.GetMutations()),
		)
	}
	return nil
}

// ValidateGetExecutionOperationResponse checks that a GetExecutionOperation
// response is valid and, when found, matches the requested key, incarnation,
// and operation_id.
func ValidateGetExecutionOperationResponse(
	req *temporalessv1.GetExecutionOperationRequest,
	resp *temporalessv1.GetExecutionOperationResponse,
) error {
	if resp == nil {
		return corruptRecordf("get execution operation response is required")
	}
	if err := protovalidate.Validate(resp); err != nil {
		return corruptRecordf("invalid get execution operation response: %v", err)
	}
	if !resp.GetFound() {
		return nil
	}
	receipt := resp.GetReceipt()
	if !proto.Equal(receipt.GetKey(), req.GetKey()) {
		return corruptRecordf("execution operation receipt key does not match request")
	}
	if receipt.GetOperationId() != req.GetOperationId() {
		return corruptRecordf("execution operation receipt operation_id does not match request")
	}
	if receipt.GetStoreIncarnation() != req.GetStoreIncarnation() {
		return corruptRecordf("execution operation receipt store_incarnation does not match request")
	}
	return nil
}
