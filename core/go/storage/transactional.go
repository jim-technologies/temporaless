package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	_ Store                = (*TransactionalStore)(nil)
	_ ClaimStore           = (*TransactionalStore)(nil)
	_ ClaimRunStore        = (*TransactionalStore)(nil)
	_ EventDeliveryStore   = (*TransactionalStore)(nil)
	_ FencedExecutionStore = (*TransactionalStore)(nil)
	_ QueryStore           = (*TransactionalStore)(nil)
)

// TransactionalStoreOption configures a TransactionalStore.
type TransactionalStoreOption func(*TransactionalStore)

// WithStoreIncarnation pins the store incarnation identifier. When omitted, a
// unique incarnation is generated for the store instance.
func WithStoreIncarnation(incarnation string) TransactionalStoreOption {
	return func(store *TransactionalStore) {
		if incarnation != "" {
			store.incarnation = incarnation
		}
	}
}

// WithClock overrides the authoritative store clock used for lease expiry and
// observation timestamps. Defaults to UTC wall-clock time.
func WithClock(clock func() time.Time) TransactionalStoreOption {
	return func(store *TransactionalStore) {
		if clock != nil {
			store.clock = clock
		}
	}
}

// WithMaxBatchBytes overrides the maximum serialized byte size accepted by
// ApplyExecutionMutations.
func WithMaxBatchBytes(limit int) TransactionalStoreOption {
	return func(store *TransactionalStore) {
		if limit > 0 {
			store.maxBatchBytes = limit
		}
	}
}

type latestPointerKey struct {
	namespace  string
	workflowID string
}

type executionOperationKey struct {
	run         WorkflowKey
	operationID string
}

type runFenceState struct {
	protected     bool
	retired       bool
	generation    uint64
	held          bool
	ownerID       string
	acquisitionID string
	observedAt    time.Time
	expiresAt     time.Time
}

type storedExecutionOperation struct {
	requestSHA256 []byte
	receipt       *temporalessv1.ExecutionOperationReceipt
}

// TransactionalStore is an in-memory single-transaction atomic store qualified
// for FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS.
//
// Every ownership transition, mutation batch, derived pointer update,
// operation receipt, and legacy-protection check runs inside one serialized
// atomic commit boundary with copy-on-write staging so a failed batch leaves
// committed state untouched.
type TransactionalStore struct {
	mu            sync.Mutex
	incarnation   string
	clock         func() time.Time
	maxBatchBytes int

	workflows  map[WorkflowKey]*temporalessv1.WorkflowRecord
	activities map[ActivityKey]*temporalessv1.ActivityRecord
	timers     map[TimerKey]*temporalessv1.TimerRecord
	events     map[EventKey]*temporalessv1.EventRecord
	claims     map[ClaimKey]*temporalessv1.ClaimRecord
	latest     map[latestPointerKey]*temporalessv1.LatestWorkflowRunPointer
	fences     map[WorkflowKey]*runFenceState
	operations map[executionOperationKey]*storedExecutionOperation
}

// NewTransactionalStore creates a qualified transactional store advertising
// FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS.
func NewTransactionalStore(opts ...TransactionalStoreOption) *TransactionalStore {
	store := &TransactionalStore{
		incarnation:   "inc_" + uuid.NewString(),
		clock:         func() time.Time { return time.Now().UTC() },
		maxBatchBytes: DefaultMaxExecutionBatchBytes,
		workflows:     make(map[WorkflowKey]*temporalessv1.WorkflowRecord),
		activities:    make(map[ActivityKey]*temporalessv1.ActivityRecord),
		timers:        make(map[TimerKey]*temporalessv1.TimerRecord),
		events:        make(map[EventKey]*temporalessv1.EventRecord),
		claims:        make(map[ClaimKey]*temporalessv1.ClaimRecord),
		latest:        make(map[latestPointerKey]*temporalessv1.LatestWorkflowRunPointer),
		fences:        make(map[WorkflowKey]*runFenceState),
		operations:    make(map[executionOperationKey]*storedExecutionOperation),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(store)
		}
	}
	return store
}

// StoreIncarnation returns the durable incarnation bound to this store.
func (store *TransactionalStore) StoreIncarnation() string {
	return store.incarnation
}

// RetireRun atomically retires an unowned run while preserving its generation
// tombstone. Retired runs refuse subsequent acquisitions, mutations, and
// external event deliveries.
func (store *TransactionalStore) RetireRun(ctx context.Context, key WorkflowKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()

	now := store.now()
	fence := store.fences[key]
	if fence != nil && fence.held && now.Before(fence.expiresAt) {
		return fmt.Errorf("%w: run %s/%s has a live execution lease", ErrExecutionBusy, key.WorkflowID, key.RunID)
	}
	if fence == nil {
		fence = &runFenceState{}
		store.fences[key] = fence
	}
	fence.protected = true
	fence.retired = true
	fence.held = false
	fence.ownerID = ""
	fence.acquisitionID = ""
	fence.observedAt = time.Time{}
	fence.expiresAt = time.Time{}
	return nil
}

// SetGenerationForTesting advances a run's stored generation tombstone inside
// the store lock. Intended for generation-exhaustion qualification tests.
func (store *TransactionalStore) SetGenerationForTesting(key WorkflowKey, generation uint64) error {
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()

	fence := store.fences[key]
	if fence == nil {
		fence = &runFenceState{protected: true}
		store.fences[key] = fence
	}
	fence.protected = true
	fence.generation = generation
	return nil
}

func (store *TransactionalStore) now() time.Time {
	return store.clock().UTC()
}

func (store *TransactionalStore) isProtectedLocked(run WorkflowKey) error {
	fence := store.fences[run.withDefaults()]
	if fence == nil {
		return nil
	}
	if fence.retired {
		return fmt.Errorf("%w: run %s/%s is retired", ErrRunRetired, run.WorkflowID, run.RunID)
	}
	if fence.protected {
		return fmt.Errorf("%w: run %s/%s requires fenced execution authority", ErrFencedRunProtected, run.WorkflowID, run.RunID)
	}
	return nil
}

func (store *TransactionalStore) checkLiveTokenLocked(token *temporalessv1.ExecutionToken, now time.Time) (*runFenceState, WorkflowKey, error) {
	run := WorkflowKeyFromProto(token.GetKey()).withDefaults()
	if token.GetStoreIncarnation() != store.incarnation {
		return nil, WorkflowKey{}, fmt.Errorf(
			"%w: got %q, want %q",
			ErrStoreIncarnationMismatch,
			token.GetStoreIncarnation(),
			store.incarnation,
		)
	}
	fence := store.fences[run]
	if fence == nil {
		return nil, WorkflowKey{}, fmt.Errorf("%w: run %s/%s has no active lease", ErrExecutionFence, run.WorkflowID, run.RunID)
	}
	if fence.retired {
		return nil, WorkflowKey{}, fmt.Errorf("%w: run %s/%s is retired", ErrRunRetired, run.WorkflowID, run.RunID)
	}
	if !fence.held {
		return nil, WorkflowKey{}, fmt.Errorf("%w: execution lease is not held", ErrExecutionFence)
	}
	if fence.generation != token.GetGeneration() ||
		fence.ownerID != token.GetOwnerId() ||
		fence.acquisitionID != token.GetAcquisitionId() {
		return nil, WorkflowKey{}, fmt.Errorf(
			"%w: token generation %d does not match active lease generation %d",
			ErrExecutionFence,
			token.GetGeneration(),
			fence.generation,
		)
	}
	if !now.Before(fence.expiresAt) {
		return nil, WorkflowKey{}, fmt.Errorf("%w: execution lease expired at %s", ErrExecutionFence, fence.expiresAt.Format(time.RFC3339Nano))
	}
	return fence, run, nil
}

func (store *TransactionalStore) lookupOperationLocked(
	run WorkflowKey,
	operationID string,
	digest []byte,
) (*temporalessv1.ExecutionOperationReceipt, bool, error) {
	existing, ok := store.operations[executionOperationKey{run: run.withDefaults(), operationID: operationID}]
	if !ok {
		return nil, false, nil
	}
	if !bytes.Equal(existing.requestSHA256, digest) {
		return nil, false, fmt.Errorf(
			"%w: operation_id %q was already committed with different request contents",
			ErrOperationConflict,
			operationID,
		)
	}
	return cloneReceipt(existing.receipt), true, nil
}

func validateLeaseDuration(d *durationpb.Duration, now time.Time) (time.Time, error) {
	if d == nil {
		return time.Time{}, fmt.Errorf("lease_duration is required")
	}
	if err := d.CheckValid(); err != nil {
		return time.Time{}, fmt.Errorf("invalid lease_duration: %w", err)
	}
	dur := d.AsDuration()
	if dur <= 0 || !proto.Equal(d, durationpb.New(dur)) {
		return time.Time{}, fmt.Errorf("lease_duration must be a positive duration within range")
	}
	expiresAt := now.Add(dur)
	if !expiresAt.After(now) {
		return time.Time{}, fmt.Errorf("lease_duration overflows store time")
	}
	if err := timestamppb.New(expiresAt).CheckValid(); err != nil {
		return time.Time{}, fmt.Errorf("lease expiration is outside protobuf timestamp range: %w", err)
	}
	return expiresAt, nil
}

// ---------------------------------------------------------------------------
// FencedExecutionStore
// ---------------------------------------------------------------------------

func (store *TransactionalStore) GetStoreCapabilities(
	ctx context.Context,
	_ *temporalessv1.GetStoreCapabilitiesRequest,
) (*temporalessv1.GetStoreCapabilitiesResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &temporalessv1.GetStoreCapabilitiesResponse{
		ClaimCapability:                 CreateOnlyClaims,
		EventDeliveryCapability:         CreateOnlyEventDelivery,
		FencedExecutionCapability:       FencedExecutionAtomicRunMutations,
		FencedExecutionStoreIncarnation: store.incarnation,
	}, nil
}

func (store *TransactionalStore) AcquireExecution(
	ctx context.Context,
	req *temporalessv1.AcquireExecutionRequest,
) (*temporalessv1.AcquireExecutionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("acquire execution request is required")
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, err
	}
	digest, err := ExecutionRequestSHA256(req)
	if err != nil {
		return nil, err
	}
	run := WorkflowKeyFromProto(req.GetKey()).withDefaults()

	store.mu.Lock()
	defer store.mu.Unlock()

	if req.GetStoreIncarnation() != store.incarnation {
		return nil, fmt.Errorf(
			"%w: got %q, want %q",
			ErrStoreIncarnationMismatch,
			req.GetStoreIncarnation(),
			store.incarnation,
		)
	}
	if existing, found, opErr := store.lookupOperationLocked(run, req.GetOperationId(), digest); opErr != nil {
		return nil, opErr
	} else if found {
		if existing.GetAcquired() == nil {
			return nil, fmt.Errorf("%w: operation_id %q belongs to another operation kind", ErrOperationConflict, req.GetOperationId())
		}
		return &temporalessv1.AcquireExecutionResponse{Receipt: existing}, nil
	}

	now := store.now()
	expiresAt, err := validateLeaseDuration(req.GetOptions().GetLeaseDuration(), now)
	if err != nil {
		return nil, err
	}

	fence := store.fences[run]
	if fence != nil {
		if fence.retired {
			return nil, fmt.Errorf("%w: run %s/%s is retired", ErrRunRetired, run.WorkflowID, run.RunID)
		}
		if fence.held && now.Before(fence.expiresAt) {
			return nil, fmt.Errorf(
				"%w: run %s/%s held by %q until %s",
				ErrExecutionBusy,
				run.WorkflowID,
				run.RunID,
				fence.ownerID,
				fence.expiresAt.Format(time.RFC3339Nano),
			)
		}
		if fence.generation >= MaxExecutionGeneration {
			return nil, fmt.Errorf("%w: run %s/%s reached maximum generation", ErrGenerationExhausted, run.WorkflowID, run.RunID)
		}
	} else {
		fence = &runFenceState{}
		store.fences[run] = fence
	}

	nextGen := fence.generation + 1
	fence.protected = true
	fence.generation = nextGen
	fence.held = true
	fence.ownerID = req.GetOptions().GetOwnerId()
	fence.acquisitionID = req.GetOptions().GetAcquisitionId()
	fence.observedAt = now
	fence.expiresAt = expiresAt

	token := &temporalessv1.ExecutionToken{
		Key:              run.Proto(),
		StoreIncarnation: store.incarnation,
		OwnerId:          fence.ownerID,
		AcquisitionId:    fence.acquisitionID,
		Generation:       nextGen,
	}
	lease := &temporalessv1.ExecutionLease{
		Token:      token,
		ObservedAt: timestamppb.New(now),
		ExpiresAt:  timestamppb.New(expiresAt),
	}
	receipt := &temporalessv1.ExecutionOperationReceipt{
		Key:              run.Proto(),
		OperationId:      req.GetOperationId(),
		RequestSha256:    digest,
		StoreIncarnation: store.incarnation,
		Result:           &temporalessv1.ExecutionOperationReceipt_Acquired{Acquired: lease},
	}
	store.operations[executionOperationKey{run: run, operationID: req.GetOperationId()}] = &storedExecutionOperation{
		requestSHA256: digest,
		receipt:       cloneReceipt(receipt),
	}
	return &temporalessv1.AcquireExecutionResponse{Receipt: receipt}, nil
}

func (store *TransactionalStore) RenewExecution(
	ctx context.Context,
	req *temporalessv1.RenewExecutionRequest,
) (*temporalessv1.RenewExecutionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("renew execution request is required")
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, err
	}
	digest, err := ExecutionRequestSHA256(req)
	if err != nil {
		return nil, err
	}
	run := WorkflowKeyFromProto(req.GetToken().GetKey()).withDefaults()

	store.mu.Lock()
	defer store.mu.Unlock()

	if req.GetToken().GetStoreIncarnation() != store.incarnation {
		return nil, fmt.Errorf(
			"%w: got %q, want %q",
			ErrStoreIncarnationMismatch,
			req.GetToken().GetStoreIncarnation(),
			store.incarnation,
		)
	}
	if existing, found, opErr := store.lookupOperationLocked(run, req.GetOperationId(), digest); opErr != nil {
		return nil, opErr
	} else if found {
		if existing.GetRenewed() == nil {
			return nil, fmt.Errorf("%w: operation_id %q belongs to another operation kind", ErrOperationConflict, req.GetOperationId())
		}
		return &temporalessv1.RenewExecutionResponse{Receipt: existing}, nil
	}

	now := store.now()
	expiresAt, err := validateLeaseDuration(req.GetLeaseDuration(), now)
	if err != nil {
		return nil, err
	}
	fence, _, err := store.checkLiveTokenLocked(req.GetToken(), now)
	if err != nil {
		return nil, err
	}

	fence.observedAt = now
	fence.expiresAt = expiresAt

	token := proto.Clone(req.GetToken()).(*temporalessv1.ExecutionToken)
	token.Key = run.Proto()
	lease := &temporalessv1.ExecutionLease{
		Token:      token,
		ObservedAt: timestamppb.New(now),
		ExpiresAt:  timestamppb.New(expiresAt),
	}
	receipt := &temporalessv1.ExecutionOperationReceipt{
		Key:              run.Proto(),
		OperationId:      req.GetOperationId(),
		RequestSha256:    digest,
		StoreIncarnation: store.incarnation,
		Result:           &temporalessv1.ExecutionOperationReceipt_Renewed{Renewed: lease},
	}
	store.operations[executionOperationKey{run: run, operationID: req.GetOperationId()}] = &storedExecutionOperation{
		requestSHA256: digest,
		receipt:       cloneReceipt(receipt),
	}
	return &temporalessv1.RenewExecutionResponse{Receipt: receipt}, nil
}

func (store *TransactionalStore) ReleaseExecution(
	ctx context.Context,
	req *temporalessv1.ReleaseExecutionRequest,
) (*temporalessv1.ReleaseExecutionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("release execution request is required")
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, err
	}
	digest, err := ExecutionRequestSHA256(req)
	if err != nil {
		return nil, err
	}
	run := WorkflowKeyFromProto(req.GetToken().GetKey()).withDefaults()

	store.mu.Lock()
	defer store.mu.Unlock()

	if req.GetToken().GetStoreIncarnation() != store.incarnation {
		return nil, fmt.Errorf(
			"%w: got %q, want %q",
			ErrStoreIncarnationMismatch,
			req.GetToken().GetStoreIncarnation(),
			store.incarnation,
		)
	}
	if existing, found, opErr := store.lookupOperationLocked(run, req.GetOperationId(), digest); opErr != nil {
		return nil, opErr
	} else if found {
		if existing.GetReleased() == nil {
			return nil, fmt.Errorf("%w: operation_id %q belongs to another operation kind", ErrOperationConflict, req.GetOperationId())
		}
		return &temporalessv1.ReleaseExecutionResponse{Receipt: existing}, nil
	}

	now := store.now()
	fence, _, err := store.checkLiveTokenLocked(req.GetToken(), now)
	if err != nil {
		return nil, err
	}

	// Conditional release clears active ownership while permanently retaining
	// both protected status and the monotonic generation tombstone.
	fence.held = false
	fence.ownerID = ""
	fence.acquisitionID = ""
	fence.observedAt = time.Time{}
	fence.expiresAt = time.Time{}

	token := proto.Clone(req.GetToken()).(*temporalessv1.ExecutionToken)
	token.Key = run.Proto()
	receipt := &temporalessv1.ExecutionOperationReceipt{
		Key:              run.Proto(),
		OperationId:      req.GetOperationId(),
		RequestSha256:    digest,
		StoreIncarnation: store.incarnation,
		Result:           &temporalessv1.ExecutionOperationReceipt_Released{Released: token},
	}
	store.operations[executionOperationKey{run: run, operationID: req.GetOperationId()}] = &storedExecutionOperation{
		requestSHA256: digest,
		receipt:       cloneReceipt(receipt),
	}
	return &temporalessv1.ReleaseExecutionResponse{Receipt: receipt}, nil
}

func (store *TransactionalStore) ApplyExecutionMutations(
	ctx context.Context,
	req *temporalessv1.ApplyExecutionMutationsRequest,
) (*temporalessv1.ApplyExecutionMutationsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("apply execution mutations request is required")
	}
	if proto.Size(req) > store.maxBatchBytes {
		return nil, fmt.Errorf("apply execution mutations request exceeds %d bytes", store.maxBatchBytes)
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, err
	}
	run := WorkflowKeyFromProto(req.GetToken().GetKey()).withDefaults()

	// Validate every record payload before entering the commit lock.
	for i, mutation := range req.GetMutations() {
		if err := validateExecutionMutationPayload(mutation, run); err != nil {
			return nil, fmt.Errorf("mutation[%d]: %w", i, err)
		}
	}

	digest, err := ExecutionRequestSHA256(req)
	if err != nil {
		return nil, err
	}

	store.mu.Lock()
	defer store.mu.Unlock()

	if req.GetToken().GetStoreIncarnation() != store.incarnation {
		return nil, fmt.Errorf(
			"%w: got %q, want %q",
			ErrStoreIncarnationMismatch,
			req.GetToken().GetStoreIncarnation(),
			store.incarnation,
		)
	}
	if existing, found, opErr := store.lookupOperationLocked(run, req.GetOperationId(), digest); opErr != nil {
		return nil, opErr
	} else if found {
		if existing.GetApplied() == nil {
			return nil, fmt.Errorf("%w: operation_id %q belongs to another operation kind", ErrOperationConflict, req.GetOperationId())
		}
		return &temporalessv1.ApplyExecutionMutationsResponse{Receipt: existing}, nil
	}

	now := store.now()
	if _, _, err := store.checkLiveTokenLocked(req.GetToken(), now); err != nil {
		return nil, err
	}

	// Stage all mutations so any validation or immutability error aborts the
	// entire batch atomically without mutating committed maps.
	stagedWorkflows := make(map[WorkflowKey]*temporalessv1.WorkflowRecord)
	stagedActivities := make(map[ActivityKey]*temporalessv1.ActivityRecord)
	stagedTimers := make(map[TimerKey]*temporalessv1.TimerRecord)
	stagedEvents := make(map[EventKey]*temporalessv1.EventRecord)
	stagedLatest := make(map[latestPointerKey]*temporalessv1.LatestWorkflowRunPointer)

	getWorkflowStaged := func(key WorkflowKey) (*temporalessv1.WorkflowRecord, bool) {
		if rec, ok := stagedWorkflows[key]; ok {
			return rec, rec != nil
		}
		rec, ok := store.workflows[key]
		return rec, ok
	}
	getActivityStaged := func(key ActivityKey) (*temporalessv1.ActivityRecord, bool) {
		if rec, ok := stagedActivities[key]; ok {
			return rec, rec != nil
		}
		rec, ok := store.activities[key]
		return rec, ok
	}
	getTimerStaged := func(key TimerKey) (*temporalessv1.TimerRecord, bool) {
		if rec, ok := stagedTimers[key]; ok {
			return rec, rec != nil
		}
		rec, ok := store.timers[key]
		return rec, ok
	}
	getEventStaged := func(key EventKey) (*temporalessv1.EventRecord, bool) {
		if rec, ok := stagedEvents[key]; ok {
			return rec, rec != nil
		}
		rec, ok := store.events[key]
		return rec, ok
	}
	getLatestStaged := func(key latestPointerKey) (*temporalessv1.LatestWorkflowRunPointer, bool) {
		if ptr, ok := stagedLatest[key]; ok {
			return ptr, ptr != nil
		}
		ptr, ok := store.latest[key]
		return ptr, ok
	}

	results := make([]*temporalessv1.ExecutionMutationResult, 0, len(req.GetMutations()))
	for i, mutation := range req.GetMutations() {
		switch m := mutation.GetMutation().(type) {
		case *temporalessv1.ExecutionMutation_PutWorkflow:
			rec := proto.Clone(m.PutWorkflow).(*temporalessv1.WorkflowRecord)
			key := WorkflowKeyFromProto(rec.GetKey()).withDefaults()
			rec.Key = key.Proto()
			existing, existed := getWorkflowStaged(key)
			if existed && isTerminalWorkflowStatus(existing.GetStatus()) {
				return nil, fmt.Errorf("mutation[%d]: %w: workflow %s/%s is already terminal (%s)", i, ErrTerminalImmutable, key.WorkflowID, key.RunID, existing.GetStatus())
			}
			stagedWorkflows[key] = rec
			if workflowStatusHasLatestPointer(rec.GetStatus()) {
				ptr, err := computeLatestPointerUpdate(getLatestStaged, rec, now)
				if err != nil {
					return nil, fmt.Errorf("mutation[%d]: %w", i, err)
				}
				if ptr != nil {
					stagedLatest[latestPointerKey{namespace: key.Namespace, workflowID: key.WorkflowID}] = ptr
				}
			}
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_PutActivity:
			rec := proto.Clone(m.PutActivity).(*temporalessv1.ActivityRecord)
			key := ActivityKeyFromProto(rec.GetKey()).withDefaults()
			rec.Key = key.Proto()
			existing, existed := getActivityStaged(key)
			if existed && isTerminalActivityStatus(existing.GetStatus()) {
				return nil, fmt.Errorf("mutation[%d]: %w: activity %s is already terminal (%s)", i, ErrTerminalImmutable, key.ActivityID, existing.GetStatus())
			}
			stagedActivities[key] = rec
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_PutTimer:
			rec := proto.Clone(m.PutTimer).(*temporalessv1.TimerRecord)
			key := TimerKeyFromProto(rec.GetKey()).withDefaults()
			rec.Key = key.Proto()
			_, existed := getTimerStaged(key)
			stagedTimers[key] = rec
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_PutEvent:
			rec := proto.Clone(m.PutEvent).(*temporalessv1.EventRecord)
			key := EventKeyFromProto(rec.GetKey()).withDefaults()
			rec.Key = key.Proto()
			_, existed := getEventStaged(key)
			stagedEvents[key] = rec
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_DeleteWorkflow:
			key := WorkflowKeyFromProto(m.DeleteWorkflow).withDefaults()
			existing, existed := getWorkflowStaged(key)
			if existed && isTerminalWorkflowStatus(existing.GetStatus()) {
				return nil, fmt.Errorf("mutation[%d]: %w: cannot delete terminal workflow %s/%s", i, ErrTerminalImmutable, key.WorkflowID, key.RunID)
			}
			stagedWorkflows[key] = nil
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_DeleteActivity:
			key := ActivityKeyFromProto(m.DeleteActivity).withDefaults()
			existing, existed := getActivityStaged(key)
			if existed && isTerminalActivityStatus(existing.GetStatus()) {
				return nil, fmt.Errorf("mutation[%d]: %w: cannot delete terminal activity %s", i, ErrTerminalImmutable, key.ActivityID)
			}
			stagedActivities[key] = nil
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_DeleteTimer:
			key := TimerKeyFromProto(m.DeleteTimer).withDefaults()
			_, existed := getTimerStaged(key)
			stagedTimers[key] = nil
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		case *temporalessv1.ExecutionMutation_DeleteEvent:
			key := EventKeyFromProto(m.DeleteEvent).withDefaults()
			_, existed := getEventStaged(key)
			stagedEvents[key] = nil
			results = append(results, &temporalessv1.ExecutionMutationResult{Existed: existed})

		default:
			return nil, fmt.Errorf("mutation[%d]: unsupported mutation variant", i)
		}
	}

	// Single atomic commit: apply all staged writes, deletes, pointers, and receipt.
	for key, rec := range stagedWorkflows {
		if rec == nil {
			delete(store.workflows, key)
		} else {
			store.workflows[key] = rec
		}
	}
	for key, rec := range stagedActivities {
		if rec == nil {
			delete(store.activities, key)
		} else {
			store.activities[key] = rec
		}
	}
	for key, rec := range stagedTimers {
		if rec == nil {
			delete(store.timers, key)
		} else {
			store.timers[key] = rec
		}
	}
	for key, rec := range stagedEvents {
		if rec == nil {
			delete(store.events, key)
		} else {
			store.events[key] = rec
		}
	}
	for key, ptr := range stagedLatest {
		store.latest[key] = ptr
	}

	receipt := &temporalessv1.ExecutionOperationReceipt{
		Key:              run.Proto(),
		OperationId:      req.GetOperationId(),
		RequestSha256:    digest,
		StoreIncarnation: store.incarnation,
		Result: &temporalessv1.ExecutionOperationReceipt_Applied{
			Applied: &temporalessv1.ExecutionMutationResults{Results: results},
		},
	}
	store.operations[executionOperationKey{run: run, operationID: req.GetOperationId()}] = &storedExecutionOperation{
		requestSHA256: digest,
		receipt:       cloneReceipt(receipt),
	}
	return &temporalessv1.ApplyExecutionMutationsResponse{Receipt: receipt}, nil
}

func (store *TransactionalStore) GetExecutionOperation(
	ctx context.Context,
	req *temporalessv1.GetExecutionOperationRequest,
) (*temporalessv1.GetExecutionOperationResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("get execution operation request is required")
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, err
	}
	run := WorkflowKeyFromProto(req.GetKey()).withDefaults()

	store.mu.Lock()
	defer store.mu.Unlock()

	if req.GetStoreIncarnation() != store.incarnation {
		return nil, fmt.Errorf(
			"%w: got %q, want %q",
			ErrStoreIncarnationMismatch,
			req.GetStoreIncarnation(),
			store.incarnation,
		)
	}
	existing, ok := store.operations[executionOperationKey{run: run, operationID: req.GetOperationId()}]
	if !ok {
		return &temporalessv1.GetExecutionOperationResponse{Found: false}, nil
	}
	return &temporalessv1.GetExecutionOperationResponse{
		Found:   true,
		Receipt: cloneReceipt(existing.receipt),
	}, nil
}

// ---------------------------------------------------------------------------
// Store (reads + legacy mutations guarded against fenced-protected runs)
// ---------------------------------------------------------------------------

func (store *TransactionalStore) GetWorkflow(ctx context.Context, key WorkflowKey) (*temporalessv1.WorkflowRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	rec, ok := store.workflows[key]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(rec).(*temporalessv1.WorkflowRecord), true, nil
}

func (store *TransactionalStore) PutWorkflow(ctx context.Context, record *temporalessv1.WorkflowRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := WorkflowKeyFromProto(record.GetKey()).withDefaults()
	if err := ValidateWorkflowRecord(record, key); err != nil {
		return err
	}
	cloned := proto.Clone(record).(*temporalessv1.WorkflowRecord)
	cloned.Key = key.Proto()

	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(key); err != nil {
		return err
	}
	store.workflows[key] = cloned
	if workflowStatusHasLatestPointer(cloned.GetStatus()) {
		ptr, err := computeLatestPointerUpdate(func(k latestPointerKey) (*temporalessv1.LatestWorkflowRunPointer, bool) {
			p, ok := store.latest[k]
			return p, ok
		}, cloned, store.now())
		if err != nil {
			return err
		}
		if ptr != nil {
			store.latest[latestPointerKey{namespace: key.Namespace, workflowID: key.WorkflowID}] = ptr
		}
	}
	return nil
}

func (store *TransactionalStore) GetLatestWorkflowRun(
	ctx context.Context,
	namespace string,
	workflowID string,
) (*temporalessv1.LatestWorkflowRunPointer, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	probe := WorkflowKey{Namespace: namespace, WorkflowID: workflowID, RunID: "placeholder"}.withDefaults()
	if err := probe.Validate(); err != nil {
		return nil, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	ptr, ok := store.latest[latestPointerKey{namespace: probe.Namespace, workflowID: probe.WorkflowID}]
	if !ok {
		return nil, false, nil
	}
	refKey := WorkflowKeyFromProto(ptr.GetKey()).withDefaults()
	ref, refFound := store.workflows[refKey]
	if !refFound {
		return nil, false, nil
	}
	if err := ValidateLatestWorkflowRunReference(ptr, ref); err != nil {
		if errors.Is(err, ErrStaleLatestPointer) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return proto.Clone(ptr).(*temporalessv1.LatestWorkflowRunPointer), true, nil
}

func (store *TransactionalStore) DeleteWorkflow(ctx context.Context, key WorkflowKey) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(key); err != nil {
		return false, err
	}
	_, ok := store.workflows[key]
	delete(store.workflows, key)
	return ok, nil
}

func (store *TransactionalStore) GetActivity(ctx context.Context, key ActivityKey) (*temporalessv1.ActivityRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	rec, ok := store.activities[key]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(rec).(*temporalessv1.ActivityRecord), true, nil
}

func (store *TransactionalStore) PutActivity(ctx context.Context, record *temporalessv1.ActivityRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := ActivityKeyFromProto(record.GetKey()).withDefaults()
	if err := ValidateActivityRecord(record, key); err != nil {
		return err
	}
	cloned := proto.Clone(record).(*temporalessv1.ActivityRecord)
	cloned.Key = key.Proto()
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}

	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(run); err != nil {
		return err
	}
	store.activities[key] = cloned
	return nil
}

func (store *TransactionalStore) ListActivities(ctx context.Context, key WorkflowKey) ([]*temporalessv1.ActivityRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var out []*temporalessv1.ActivityRecord
	for k, rec := range store.activities {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			out = append(out, proto.Clone(rec).(*temporalessv1.ActivityRecord))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].GetKey().GetActivityId() < out[j].GetKey().GetActivityId()
	})
	return out, nil
}

func (store *TransactionalStore) DeleteActivity(ctx context.Context, key ActivityKey) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return false, err
	}
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(run); err != nil {
		return false, err
	}
	_, ok := store.activities[key]
	delete(store.activities, key)
	return ok, nil
}

func (store *TransactionalStore) GetTimer(ctx context.Context, key TimerKey) (*temporalessv1.TimerRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	rec, ok := store.timers[key]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(rec).(*temporalessv1.TimerRecord), true, nil
}

func (store *TransactionalStore) PutTimer(ctx context.Context, record *temporalessv1.TimerRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := TimerKeyFromProto(record.GetKey()).withDefaults()
	if err := ValidateTimerRecord(record, key); err != nil {
		return err
	}
	cloned := proto.Clone(record).(*temporalessv1.TimerRecord)
	cloned.Key = key.Proto()
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}

	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(run); err != nil {
		return err
	}
	store.timers[key] = cloned
	return nil
}

func (store *TransactionalStore) ListTimers(ctx context.Context, key WorkflowKey, status temporalessv1.TimerStatus) ([]*temporalessv1.TimerRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var out []*temporalessv1.TimerRecord
	for k, rec := range store.timers {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			if status != temporalessv1.TimerStatus_TIMER_STATUS_UNSPECIFIED && rec.GetStatus() != status {
				continue
			}
			out = append(out, proto.Clone(rec).(*temporalessv1.TimerRecord))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].GetKey().GetTimerId() < out[j].GetKey().GetTimerId()
	})
	return out, nil
}

func (store *TransactionalStore) DeleteTimer(ctx context.Context, key TimerKey) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return false, err
	}
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(run); err != nil {
		return false, err
	}
	_, ok := store.timers[key]
	delete(store.timers, key)
	return ok, nil
}

func (store *TransactionalStore) GetEvent(ctx context.Context, key EventKey) (*temporalessv1.EventRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	rec, ok := store.events[key]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(rec).(*temporalessv1.EventRecord), true, nil
}

func (store *TransactionalStore) PutEvent(ctx context.Context, record *temporalessv1.EventRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := EventKeyFromProto(record.GetKey()).withDefaults()
	if err := ValidateEventRecord(record, key); err != nil {
		return err
	}
	cloned := proto.Clone(record).(*temporalessv1.EventRecord)
	cloned.Key = key.Proto()
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}

	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(run); err != nil {
		return err
	}
	store.events[key] = cloned
	return nil
}

func (store *TransactionalStore) EventDeliveryCapability(ctx context.Context) (EventDeliveryCapability, error) {
	if err := ctx.Err(); err != nil {
		return NoAtomicEventDelivery, err
	}
	return CreateOnlyEventDelivery, nil
}

// DeliverEvent is a distinct external producer operation serialized against
// the run fence. Protected active runs accept immutable create-once events,
// while retired runs refuse delivery.
func (store *TransactionalStore) DeliverEvent(
	ctx context.Context,
	record *temporalessv1.EventRecord,
) (EventDeliveryDisposition, error) {
	if err := ctx.Err(); err != nil {
		return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_UNSPECIFIED, err
	}
	key := EventKeyFromProto(record.GetKey()).withDefaults()
	if err := ValidateEventDeliveryRecord(record, key); err != nil {
		return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_UNSPECIFIED, err
	}
	cloned := proto.Clone(record).(*temporalessv1.EventRecord)
	cloned.Key = key.Proto()
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}

	store.mu.Lock()
	defer store.mu.Unlock()
	if fence := store.fences[run]; fence != nil && fence.retired {
		return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_UNSPECIFIED,
			fmt.Errorf("%w: run %s/%s is retired", ErrRunRetired, run.WorkflowID, run.RunID)
	}
	if existing, ok := store.events[key]; ok {
		if err := ValidateEventDeliveryRecord(existing, key); err != nil {
			return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_UNSPECIFIED, err
		}
		if SameEventPayload(existing, cloned) {
			return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_IDEMPOTENT, nil
		}
		return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_UNSPECIFIED,
			&EventDeliveryConflictError{Key: key}
	}
	store.events[key] = cloned
	return temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_CREATED, nil
}

func (store *TransactionalStore) ListEvents(ctx context.Context, key WorkflowKey) ([]*temporalessv1.EventRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var out []*temporalessv1.EventRecord
	for k, rec := range store.events {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			out = append(out, proto.Clone(rec).(*temporalessv1.EventRecord))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].GetKey().GetEventId() < out[j].GetKey().GetEventId()
	})
	return out, nil
}

func (store *TransactionalStore) DeleteEvent(ctx context.Context, key EventKey) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return false, err
	}
	run := WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(run); err != nil {
		return false, err
	}
	_, ok := store.events[key]
	delete(store.events, key)
	return ok, nil
}

// ---------------------------------------------------------------------------
// ClaimRunStore (for non-fenced runs; refused on fenced-protected runs)
// ---------------------------------------------------------------------------

func (store *TransactionalStore) ClaimCapability(ctx context.Context) (ClaimCapability, error) {
	if err := ctx.Err(); err != nil {
		return NoClaims, err
	}
	return CreateOnlyClaims, nil
}

func (store *TransactionalStore) GetClaim(ctx context.Context, key ClaimKey) (*temporalessv1.ClaimRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	rec, ok := store.claims[key]
	if !ok {
		return nil, false, nil
	}
	return proto.Clone(rec).(*temporalessv1.ClaimRecord), true, nil
}

func (store *TransactionalStore) TryCreateClaim(ctx context.Context, record *temporalessv1.ClaimRecord) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key := ClaimKeyFromProto(record.GetKey()).withDefaults()
	if err := ValidateClaimRecord(record, key); err != nil {
		return false, err
	}
	cloned := proto.Clone(record).(*temporalessv1.ClaimRecord)
	cloned.Key = key.Proto()

	store.mu.Lock()
	defer store.mu.Unlock()
	if key.WorkflowID != temporalessv1.Default_ReservedNames_ConcurrencyWorkflowId {
		if err := store.isProtectedLocked(WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}); err != nil {
			return false, err
		}
	}
	if _, exists := store.claims[key]; exists {
		return false, nil
	}
	store.claims[key] = cloned
	return true, nil
}

func (store *TransactionalStore) DeleteClaim(ctx context.Context, key ClaimKey) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if key.WorkflowID != temporalessv1.Default_ReservedNames_ConcurrencyWorkflowId {
		if err := store.isProtectedLocked(WorkflowKey{Namespace: key.Namespace, WorkflowID: key.WorkflowID, RunID: key.RunID}); err != nil {
			return false, err
		}
	}
	_, ok := store.claims[key]
	delete(store.claims, key)
	return ok, nil
}

func (store *TransactionalStore) ListClaims(ctx context.Context, key WorkflowKey) ([]*temporalessv1.ClaimRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return nil, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var out []*temporalessv1.ClaimRecord
	for k, rec := range store.claims {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			out = append(out, proto.Clone(rec).(*temporalessv1.ClaimRecord))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].GetKey().GetClaimId() < out[j].GetKey().GetClaimId()
	})
	return out, nil
}

// DeleteRun removes all records for an unprotected run atomically; protected
// fenced runs are refused before any mutation.
func (store *TransactionalStore) DeleteRun(ctx context.Context, key WorkflowKey) (uint32, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	key = key.withDefaults()
	if err := key.Validate(); err != nil {
		return 0, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.isProtectedLocked(key); err != nil {
		return 0, err
	}
	return store.deleteUnprotectedRunLocked(key), nil
}

func (store *TransactionalStore) deleteUnprotectedRunLocked(key WorkflowKey) uint32 {
	var deleted uint32
	for k := range store.claims {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			delete(store.claims, k)
			deleted++
		}
	}
	for k := range store.activities {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			delete(store.activities, k)
			deleted++
		}
	}
	for k := range store.timers {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			delete(store.timers, k)
			deleted++
		}
	}
	for k := range store.events {
		if k.Namespace == key.Namespace && k.WorkflowID == key.WorkflowID && k.RunID == key.RunID {
			delete(store.events, k)
			deleted++
		}
	}
	if _, ok := store.workflows[key]; ok {
		delete(store.workflows, key)
		deleted++
	}
	return deleted
}

// DueTimers queries committed scheduled timers whose fire_at <= now and whose
// owning workflow is IN_PROGRESS. It is strictly read-only.
func (store *TransactionalStore) DueTimers(ctx context.Context, namespace string, now time.Time) ([]DueTimer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if namespace != "" {
		probe := WorkflowKey{Namespace: namespace, WorkflowID: "placeholder", RunID: "placeholder"}
		if err := probe.Validate(); err != nil {
			return nil, err
		}
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var due []DueTimer
	for k, timer := range store.timers {
		if namespace != "" && k.Namespace != namespace {
			continue
		}
		if timer.GetStatus() != temporalessv1.TimerStatus_TIMER_STATUS_SCHEDULED {
			continue
		}
		if timer.GetFireAt() == nil || timer.GetFireAt().AsTime().After(now) {
			continue
		}
		wfKey := WorkflowKey{Namespace: k.Namespace, WorkflowID: k.WorkflowID, RunID: k.RunID}
		wf, ok := store.workflows[wfKey]
		if !ok || wf.GetStatus() != temporalessv1.WorkflowStatus_WORKFLOW_STATUS_IN_PROGRESS {
			continue
		}
		due = append(due, DueTimer{
			Key:      k,
			Record:   proto.Clone(timer).(*temporalessv1.TimerRecord),
			Workflow: proto.Clone(wf).(*temporalessv1.WorkflowRecord),
		})
	}
	sort.Slice(due, func(i, j int) bool {
		ti, tj := due[i].Record.GetFireAt().AsTime(), due[j].Record.GetFireAt().AsTime()
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		if due[i].Key.Namespace != due[j].Key.Namespace {
			return due[i].Key.Namespace < due[j].Key.Namespace
		}
		if due[i].Key.WorkflowID != due[j].Key.WorkflowID {
			return due[i].Key.WorkflowID < due[j].Key.WorkflowID
		}
		if due[i].Key.RunID != due[j].Key.RunID {
			return due[i].Key.RunID < due[j].Key.RunID
		}
		return due[i].Key.TimerID < due[j].Key.TimerID
	})
	return due, nil
}

// ---------------------------------------------------------------------------
// QueryStore (Sweep refuses fenced-protected runs)
// ---------------------------------------------------------------------------

func (store *TransactionalStore) ListWorkflows(
	ctx context.Context,
	req *temporalessv1.ListWorkflowsRequest,
) (*temporalessv1.ListWorkflowsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var records []*temporalessv1.WorkflowRecord
	for k, rec := range store.workflows {
		if req.GetNamespace() != "" && k.Namespace != req.GetNamespace() {
			continue
		}
		if req.GetWorkflowId() != "" && k.WorkflowID != req.GetWorkflowId() {
			continue
		}
		if req.GetStatus() != temporalessv1.WorkflowStatus_WORKFLOW_STATUS_UNSPECIFIED && rec.GetStatus() != req.GetStatus() {
			continue
		}
		records = append(records, proto.Clone(rec).(*temporalessv1.WorkflowRecord))
	}
	sort.Slice(records, func(i, j int) bool {
		ki, kj := records[i].GetKey(), records[j].GetKey()
		if ki.GetNamespace() != kj.GetNamespace() {
			return ki.GetNamespace() < kj.GetNamespace()
		}
		if ki.GetWorkflowId() != kj.GetWorkflowId() {
			return ki.GetWorkflowId() < kj.GetWorkflowId()
		}
		return ki.GetRunId() < kj.GetRunId()
	})
	return &temporalessv1.ListWorkflowsResponse{Records: records}, nil
}

func (store *TransactionalStore) ListActivitiesQuery(
	ctx context.Context,
	req *temporalessv1.RecordQueryServiceListActivitiesRequest,
) (*temporalessv1.RecordQueryServiceListActivitiesResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	var records []*temporalessv1.ActivityRecord
	for k, rec := range store.activities {
		if req.GetNamespace() != "" && k.Namespace != req.GetNamespace() {
			continue
		}
		if req.GetWorkflowId() != "" && k.WorkflowID != req.GetWorkflowId() {
			continue
		}
		if req.GetRunId() != "" && k.RunID != req.GetRunId() {
			continue
		}
		if req.GetStatus() != temporalessv1.ActivityStatus_ACTIVITY_STATUS_UNSPECIFIED && rec.GetStatus() != req.GetStatus() {
			continue
		}
		records = append(records, proto.Clone(rec).(*temporalessv1.ActivityRecord))
	}
	return &temporalessv1.RecordQueryServiceListActivitiesResponse{Records: records}, nil
}

func (store *TransactionalStore) Sweep(
	ctx context.Context,
	req *temporalessv1.SweepRequest,
) (*temporalessv1.SweepResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("%w: sweep request is required", ErrInvalidQuery)
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	cutoff := req.GetNow().AsTime().Add(-req.GetMaxAge().AsDuration())

	store.mu.Lock()
	defer store.mu.Unlock()
	var candidates []WorkflowKey
	for k, wf := range store.workflows {
		if req.GetNamespace() != "" && k.Namespace != req.GetNamespace() {
			continue
		}
		if wf.GetStatus() != temporalessv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED {
			continue
		}
		if wf.GetCompletedAt() == nil || wf.GetCompletedAt().AsTime().After(cutoff) {
			continue
		}
		if err := store.isProtectedLocked(k); err != nil {
			return nil, err
		}
		candidates = append(candidates, k)
	}
	var deleted uint32
	for _, key := range candidates {
		store.deleteUnprotectedRunLocked(key)
		deleted++
	}
	return &temporalessv1.SweepResponse{Deleted: deleted}, nil
}

func (store *TransactionalStore) DueTimersQuery(
	ctx context.Context,
	req *temporalessv1.RecordQueryServiceDueTimersRequest,
) (*temporalessv1.RecordQueryServiceDueTimersResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("%w: due timers request is required", ErrInvalidQuery)
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	due, err := store.DueTimers(ctx, req.GetNamespace(), req.GetNow().AsTime())
	if err != nil {
		return nil, err
	}
	out := make([]*temporalessv1.DueTimer, 0, len(due))
	for _, item := range due {
		out = append(out, &temporalessv1.DueTimer{
			Key:      item.Key.Proto(),
			Record:   item.Record,
			Workflow: item.Workflow,
		})
	}
	return &temporalessv1.RecordQueryServiceDueTimersResponse{Due: out}, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func validateExecutionMutationPayload(mutation *temporalessv1.ExecutionMutation, run WorkflowKey) error {
	if mutation == nil {
		return fmt.Errorf("mutation is required")
	}
	switch m := mutation.GetMutation().(type) {
	case *temporalessv1.ExecutionMutation_PutWorkflow:
		key := WorkflowKeyFromProto(m.PutWorkflow.GetKey()).withDefaults()
		if key != run {
			return fmt.Errorf("put_workflow key crosses execution token run")
		}
		return ValidateWorkflowRecord(m.PutWorkflow, key)
	case *temporalessv1.ExecutionMutation_PutActivity:
		key := ActivityKeyFromProto(m.PutActivity.GetKey()).withDefaults()
		if key.Namespace != run.Namespace || key.WorkflowID != run.WorkflowID || key.RunID != run.RunID {
			return fmt.Errorf("put_activity key crosses execution token run")
		}
		return ValidateActivityRecord(m.PutActivity, key)
	case *temporalessv1.ExecutionMutation_PutTimer:
		key := TimerKeyFromProto(m.PutTimer.GetKey()).withDefaults()
		if key.Namespace != run.Namespace || key.WorkflowID != run.WorkflowID || key.RunID != run.RunID {
			return fmt.Errorf("put_timer key crosses execution token run")
		}
		return ValidateTimerRecord(m.PutTimer, key)
	case *temporalessv1.ExecutionMutation_PutEvent:
		key := EventKeyFromProto(m.PutEvent.GetKey()).withDefaults()
		if key.Namespace != run.Namespace || key.WorkflowID != run.WorkflowID || key.RunID != run.RunID {
			return fmt.Errorf("put_event key crosses execution token run")
		}
		return ValidateEventRecord(m.PutEvent, key)
	case *temporalessv1.ExecutionMutation_DeleteWorkflow:
		key := WorkflowKeyFromProto(m.DeleteWorkflow).withDefaults()
		if err := key.Validate(); err != nil {
			return err
		}
		if key != run {
			return fmt.Errorf("delete_workflow key crosses execution token run")
		}
		return nil
	case *temporalessv1.ExecutionMutation_DeleteActivity:
		key := ActivityKeyFromProto(m.DeleteActivity).withDefaults()
		if err := key.Validate(); err != nil {
			return err
		}
		if key.Namespace != run.Namespace || key.WorkflowID != run.WorkflowID || key.RunID != run.RunID {
			return fmt.Errorf("delete_activity key crosses execution token run")
		}
		return nil
	case *temporalessv1.ExecutionMutation_DeleteTimer:
		key := TimerKeyFromProto(m.DeleteTimer).withDefaults()
		if err := key.Validate(); err != nil {
			return err
		}
		if key.Namespace != run.Namespace || key.WorkflowID != run.WorkflowID || key.RunID != run.RunID {
			return fmt.Errorf("delete_timer key crosses execution token run")
		}
		return nil
	case *temporalessv1.ExecutionMutation_DeleteEvent:
		key := EventKeyFromProto(m.DeleteEvent).withDefaults()
		if err := key.Validate(); err != nil {
			return err
		}
		if key.Namespace != run.Namespace || key.WorkflowID != run.WorkflowID || key.RunID != run.RunID {
			return fmt.Errorf("delete_event key crosses execution token run")
		}
		return nil
	default:
		return fmt.Errorf("mutation variant is required")
	}
}

func isTerminalWorkflowStatus(status temporalessv1.WorkflowStatus) bool {
	return status == temporalessv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED ||
		status == temporalessv1.WorkflowStatus_WORKFLOW_STATUS_FAILED
}

func isTerminalActivityStatus(status temporalessv1.ActivityStatus) bool {
	return status == temporalessv1.ActivityStatus_ACTIVITY_STATUS_COMPLETED ||
		status == temporalessv1.ActivityStatus_ACTIVITY_STATUS_FAILED
}

func computeLatestPointerUpdate(
	lookup func(latestPointerKey) (*temporalessv1.LatestWorkflowRunPointer, bool),
	record *temporalessv1.WorkflowRecord,
	now time.Time,
) (*temporalessv1.LatestWorkflowRunPointer, error) {
	recordTime, err := workflowLatestPointerRecordTime(record)
	if err != nil {
		return nil, err
	}
	runOrderTime := recordTime
	if record.GetRunOrderTime() != nil {
		if err := record.GetRunOrderTime().CheckValid(); err != nil {
			return nil, err
		}
		runOrderTime = record.GetRunOrderTime().AsTime()
	}
	key := WorkflowKeyFromProto(record.GetKey()).withDefaults()
	ptrKey := latestPointerKey{namespace: key.Namespace, workflowID: key.WorkflowID}
	if existing, found := lookup(ptrKey); found {
		replace, err := shouldReplaceLatestWorkflowRun(existing, runOrderTime, recordTime)
		if err != nil {
			return nil, err
		}
		if !replace {
			return nil, nil
		}
	}
	return &temporalessv1.LatestWorkflowRunPointer{
		Key:          key.Proto(),
		Status:       record.GetStatus(),
		RecordTime:   timestamppb.New(recordTime),
		UpdatedAt:    timestamppb.New(now),
		RunOrderTime: timestamppb.New(runOrderTime),
	}, nil
}

func cloneReceipt(receipt *temporalessv1.ExecutionOperationReceipt) *temporalessv1.ExecutionOperationReceipt {
	return proto.Clone(receipt).(*temporalessv1.ExecutionOperationReceipt)
}
