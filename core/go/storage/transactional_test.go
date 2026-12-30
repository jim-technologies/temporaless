package storage

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func mustPackString(t *testing.T, s string) *anypb.Any {
	t.Helper()
	packed, err := anypb.New(wrapperspb.String(s))
	if err != nil {
		t.Fatal(err)
	}
	return packed
}

func TestTransactionalStoreAcquireTakeoverAndSplitBrainExclusion(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock(time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC))
	store := NewTransactionalStore(
		WithStoreIncarnation("inc-primary"),
		WithClock(clock.Now),
	)

	caps, err := store.GetStoreCapabilities(ctx, &temporalessv1.GetStoreCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if caps.GetFencedExecutionCapability() != FencedExecutionAtomicRunMutations {
		t.Fatalf("capability = %s, want ATOMIC_RUN_MUTATIONS", caps.GetFencedExecutionCapability())
	}
	if caps.GetFencedExecutionStoreIncarnation() != "inc-primary" {
		t.Fatalf("incarnation = %q, want inc-primary", caps.GetFencedExecutionStoreIncarnation())
	}

	runKey := NewWorkflowKey("orders", "run-1")

	// 1. Store incarnation mismatch fails closed.
	_, err = store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-wrong-inc",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-wrong-inc",
		StoreIncarnation: "inc-stale",
	})
	if !errors.Is(err, ErrStoreIncarnationMismatch) {
		t.Fatalf("wrong incarnation err = %v, want ErrStoreIncarnationMismatch", err)
	}

	// 2. First holder A acquires generation 1.
	acqA, err := store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-a",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq-a",
		StoreIncarnation: "inc-primary",
	})
	if err != nil {
		t.Fatalf("acquire A: %v", err)
	}
	tokenA := acqA.GetReceipt().GetAcquired().GetToken()
	if tokenA.GetGeneration() != 1 {
		t.Fatalf("genA = %d, want 1", tokenA.GetGeneration())
	}

	// 3. Live holder blocks concurrent challenger (even with identical owner_id!).
	for _, owner := range []string{"worker-b", "worker-a"} {
		_, err = store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
			Key: runKey.Proto(),
			Options: &temporalessv1.FencedExecutionOptions{
				OwnerId:       owner,
				AcquisitionId: "acq-challenger-" + owner,
				LeaseDuration: durationpb.New(30 * time.Second),
			},
			OperationId:      "op-challenger-" + owner,
			StoreIncarnation: "inc-primary",
		})
		if !errors.Is(err, ErrExecutionBusy) {
			t.Fatalf("live challenger (%s) err = %v, want ErrExecutionBusy", owner, err)
		}
	}

	// 4. Advance clock past A's lease expiry -> automatic fenced takeover by B!
	clock.Advance(30 * time.Second)
	acqB, err := store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-b",
			AcquisitionId: "acq-b",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq-b",
		StoreIncarnation: "inc-primary",
	})
	if err != nil {
		t.Fatalf("takeover B: %v", err)
	}
	tokenB := acqB.GetReceipt().GetAcquired().GetToken()
	if tokenB.GetGeneration() != 2 {
		t.Fatalf("genB = %d, want 2", tokenB.GetGeneration())
	}

	// 5. Resumed stale holder A is rejected on Renew, Release, and ApplyExecutionMutations.
	_, err = store.RenewExecution(ctx, &temporalessv1.RenewExecutionRequest{
		Token:         tokenA,
		LeaseDuration: durationpb.New(30 * time.Second),
		OperationId:   "op-stale-renew",
	})
	if !errors.Is(err, ErrExecutionFence) {
		t.Fatalf("stale renew err = %v, want ErrExecutionFence", err)
	}

	_, err = store.ReleaseExecution(ctx, &temporalessv1.ReleaseExecutionRequest{
		Token:       tokenA,
		OperationId: "op-stale-release",
	})
	if !errors.Is(err, ErrExecutionFence) {
		t.Fatalf("stale release err = %v, want ErrExecutionFence", err)
	}

	staleWf := &temporalessv1.WorkflowRecord{
		SchemaVersion: WorkflowRecordSchemaVersion,
		Key:           runKey.Proto(),
		WorkflowType:  "workflow:test",
		Status:        temporalessv1.WorkflowStatus_WORKFLOW_STATUS_FAILED,
		CreatedAt:     timestamppb.New(clock.Now()),
		CompletedAt:   timestamppb.New(clock.Now()),
	}
	_, err = store.ApplyExecutionMutations(ctx, &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       tokenA,
		OperationId: "op-stale-mutate",
		Mutations: []*temporalessv1.ExecutionMutation{
			{Mutation: &temporalessv1.ExecutionMutation_PutWorkflow{PutWorkflow: staleWf}},
		},
	})
	if !errors.Is(err, ErrExecutionFence) {
		t.Fatalf("stale mutate err = %v, want ErrExecutionFence", err)
	}

	// 6. Successor B's lease and writes remain 100% intact.
	goodWf := &temporalessv1.WorkflowRecord{
		SchemaVersion: WorkflowRecordSchemaVersion,
		Key:           runKey.Proto(),
		WorkflowType:  "workflow:test",
		Status:        temporalessv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED,
		Result:        mustPackString(t, "winner-b"),
		CreatedAt:     timestamppb.New(clock.Now()),
		CompletedAt:   timestamppb.New(clock.Now()),
	}
	_, err = store.ApplyExecutionMutations(ctx, &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       tokenB,
		OperationId: "op-b-complete",
		Mutations: []*temporalessv1.ExecutionMutation{
			{Mutation: &temporalessv1.ExecutionMutation_PutWorkflow{PutWorkflow: goodWf}},
		},
	})
	if err != nil {
		t.Fatalf("successor B mutate: %v", err)
	}

	got, found, err := store.GetWorkflow(ctx, runKey)
	if err != nil || !found {
		t.Fatalf("get workflow: found=%v err=%v", found, err)
	}
	if got.GetStatus() != temporalessv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED {
		t.Fatalf("workflow status = %s, want COMPLETED", got.GetStatus())
	}

	// 7. Successor B can renew and release cleanly, retaining generation tombstone.
	_, err = store.RenewExecution(ctx, &temporalessv1.RenewExecutionRequest{
		Token:         tokenB,
		LeaseDuration: durationpb.New(45 * time.Second),
		OperationId:   "op-b-renew",
	})
	if err != nil {
		t.Fatalf("renew B: %v", err)
	}
	_, err = store.ReleaseExecution(ctx, &temporalessv1.ReleaseExecutionRequest{
		Token:       tokenB,
		OperationId: "op-b-release",
	})
	if err != nil {
		t.Fatalf("release B: %v", err)
	}

	// Next acquire increments to generation 3 (tombstone never resets).
	acqC, err := store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-c",
			AcquisitionId: "acq-c",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq-c",
		StoreIncarnation: "inc-primary",
	})
	if err != nil {
		t.Fatalf("acquire C: %v", err)
	}
	if acqC.GetReceipt().GetAcquired().GetToken().GetGeneration() != 3 {
		t.Fatalf("genC = %d, want 3", acqC.GetReceipt().GetAcquired().GetToken().GetGeneration())
	}
}

func TestTransactionalStoreIdempotencyReceiptsAndReadOnlyLookup(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock(time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC))
	store := NewTransactionalStore(WithStoreIncarnation("inc-1"), WithClock(clock.Now))
	runKey := NewWorkflowKey("orders", "run-idem")

	// Missing receipt lookup returns found=false and grants no authority.
	missing, err := store.GetExecutionOperation(ctx, &temporalessv1.GetExecutionOperationRequest{
		Key:              runKey.Proto(),
		StoreIncarnation: "inc-1",
		OperationId:      "op-acq",
	})
	if err != nil || missing.GetFound() {
		t.Fatalf("missing receipt: found=%v err=%v", missing.GetFound(), err)
	}

	// Acquire once.
	acqReq := &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-1",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq",
		StoreIncarnation: "inc-1",
	}
	first, err := store.AcquireExecution(ctx, acqReq)
	if err != nil {
		t.Fatal(err)
	}

	// Replaying identical request returns identical receipt (even after time advances!).
	clock.Advance(10 * time.Second)
	replay, err := store.AcquireExecution(ctx, acqReq)
	if err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if !bytes.Equal(first.GetReceipt().GetRequestSha256(), replay.GetReceipt().GetRequestSha256()) {
		t.Fatalf("receipt digest changed across replay")
	}
	if !first.GetReceipt().GetAcquired().GetExpiresAt().AsTime().Equal(replay.GetReceipt().GetAcquired().GetExpiresAt().AsTime()) {
		t.Fatalf("idempotent replay re-executed instead of returning persisted receipt")
	}

	// Reusing operation_id with different request contents fails with ErrOperationConflict.
	conflictReq := &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-different",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq",
		StoreIncarnation: "inc-1",
	}
	if _, err := store.AcquireExecution(ctx, conflictReq); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("conflict err = %v, want ErrOperationConflict", err)
	}

	// Reusing operation_id across a DIFFERENT RPC kind also fails with ErrOperationConflict.
	token := first.GetReceipt().GetAcquired().GetToken()
	if _, err := store.ReleaseExecution(ctx, &temporalessv1.ReleaseExecutionRequest{
		Token:       token,
		OperationId: "op-acq",
	}); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("cross-RPC op conflict err = %v, want ErrOperationConflict", err)
	}

	// Expire lease; GetExecutionOperation still returns the historical receipt
	// without re-granting authority.
	clock.Advance(60 * time.Second)
	fetched, err := store.GetExecutionOperation(ctx, &temporalessv1.GetExecutionOperationRequest{
		Key:              runKey.Proto(),
		StoreIncarnation: "inc-1",
		OperationId:      "op-acq",
	})
	if err != nil || !fetched.GetFound() {
		t.Fatalf("get receipt: found=%v err=%v", fetched.GetFound(), err)
	}
	if fetched.GetReceipt().GetAcquired().GetToken().GetGeneration() != 1 {
		t.Fatalf("fetched gen = %d, want 1", fetched.GetReceipt().GetAcquired().GetToken().GetGeneration())
	}
	// Using that recovered expired token still fails atomically!
	if _, err := store.RenewExecution(ctx, &temporalessv1.RenewExecutionRequest{
		Token:         fetched.GetReceipt().GetAcquired().GetToken(),
		LeaseDuration: durationpb.New(30 * time.Second),
		OperationId:   "op-renew-after-recover",
	}); !errors.Is(err, ErrExecutionFence) {
		t.Fatalf("renew expired recovered token err = %v, want ErrExecutionFence", err)
	}

	// Wrong store_incarnation on GetExecutionOperation fails closed.
	if _, err := store.GetExecutionOperation(ctx, &temporalessv1.GetExecutionOperationRequest{
		Key:              runKey.Proto(),
		StoreIncarnation: "inc-other",
		OperationId:      "op-acq",
	}); !errors.Is(err, ErrStoreIncarnationMismatch) {
		t.Fatalf("wrong incarnation receipt lookup err = %v, want ErrStoreIncarnationMismatch", err)
	}
}

func TestTransactionalStoreLegacyExclusionTerminalImmutabilityAndDeliverEvent(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock(time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC))
	store := NewTransactionalStore(WithStoreIncarnation("inc-1"), WithClock(clock.Now))
	runKey := NewWorkflowKey("orders", "run-protected")

	acq, err := store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-1",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq",
		StoreIncarnation: "inc-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	token := acq.GetReceipt().GetAcquired().GetToken()

	// Seed IN_PROGRESS workflow + COMPLETED activity via fenced mutation.
	actKey := NewActivityKey("orders", "run-protected", "charge")
	wfInProgress := &temporalessv1.WorkflowRecord{
		SchemaVersion: WorkflowRecordSchemaVersion,
		Key:           runKey.Proto(),
		WorkflowType:  "workflow:test",
		Status:        temporalessv1.WorkflowStatus_WORKFLOW_STATUS_IN_PROGRESS,
		CreatedAt:     timestamppb.New(clock.Now()),
	}
	actDone := &temporalessv1.ActivityRecord{
		SchemaVersion: ActivityRecordSchemaVersion,
		Key:           actKey.Proto(),
		ActivityType:  "activity:test",
		Status:        temporalessv1.ActivityStatus_ACTIVITY_STATUS_COMPLETED,
		Result:        mustPackString(t, "ok"),
		CreatedAt:     timestamppb.New(clock.Now()),
		CompletedAt:   timestamppb.New(clock.Now()),
	}
	if _, err := store.ApplyExecutionMutations(ctx, &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       token,
		OperationId: "op-seed",
		Mutations: []*temporalessv1.ExecutionMutation{
			{Mutation: &temporalessv1.ExecutionMutation_PutWorkflow{PutWorkflow: wfInProgress}},
			{Mutation: &temporalessv1.ExecutionMutation_PutActivity{PutActivity: actDone}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Tokenless legacy mutations MUST be refused on fenced-protected runs.
	if err := store.PutWorkflow(ctx, wfInProgress); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy PutWorkflow err = %v, want ErrFencedRunProtected", err)
	}
	if _, err := store.DeleteWorkflow(ctx, runKey); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy DeleteWorkflow err = %v, want ErrFencedRunProtected", err)
	}
	if err := store.PutActivity(ctx, actDone); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy PutActivity err = %v, want ErrFencedRunProtected", err)
	}
	if _, err := store.DeleteActivity(ctx, actKey); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy DeleteActivity err = %v, want ErrFencedRunProtected", err)
	}
	timerKey := NewTimerKey("orders", "run-protected", "t1")
	if err := store.PutTimer(ctx, &temporalessv1.TimerRecord{
		SchemaVersion: TimerRecordSchemaVersion,
		Key:           timerKey.Proto(),
		TimerKind:     SleepTimerKind,
		Status:        temporalessv1.TimerStatus_TIMER_STATUS_SCHEDULED,
		FireAt:        timestamppb.New(clock.Now().Add(time.Minute)),
		CreatedAt:     timestamppb.New(clock.Now()),
	}); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy PutTimer err = %v, want ErrFencedRunProtected", err)
	}
	if _, err := store.DeleteTimer(ctx, timerKey); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy DeleteTimer err = %v, want ErrFencedRunProtected", err)
	}
	evKey := NewEventKey("orders", "run-protected", "approval")
	if err := store.PutEvent(ctx, &temporalessv1.EventRecord{
		SchemaVersion: EventRecordSchemaVersion,
		Key:           evKey.Proto(),
		Payload:       mustPackString(t, "yes"),
		ReceivedAt:    timestamppb.New(clock.Now()),
	}); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy PutEvent err = %v, want ErrFencedRunProtected", err)
	}
	if _, err := store.DeleteEvent(ctx, evKey); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy DeleteEvent err = %v, want ErrFencedRunProtected", err)
	}
	if _, err := store.DeleteRun(ctx, runKey); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("legacy DeleteRun err = %v, want ErrFencedRunProtected", err)
	}

	// External DeliverEvent STILL succeeds cleanly (immutable create / idempotent / conflict)!
	disp, err := DeliverEvent(ctx, store, evKey, wrapperspb.String("approved"))
	if err != nil || disp != temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_CREATED {
		t.Fatalf("DeliverEvent created: disp=%v err=%v", disp, err)
	}
	disp2, err := DeliverEvent(ctx, store, evKey, wrapperspb.String("approved"))
	if err != nil || disp2 != temporalessv1.EventDeliveryDisposition_EVENT_DELIVERY_DISPOSITION_IDEMPOTENT {
		t.Fatalf("DeliverEvent idempotent: disp=%v err=%v", disp2, err)
	}
	if _, err := DeliverEvent(ctx, store, evKey, wrapperspb.String("denied")); !errors.Is(err, ErrEventDeliveryConflict) {
		t.Fatalf("DeliverEvent conflict err = %v, want ErrEventDeliveryConflict", err)
	}

	// Atomic batch rollback on terminal immutability violation:
	// Mutation 0 writes a new timer; Mutation 1 attempts to overwrite terminal actDone.
	// BOTH must roll back atomically!
	_, err = store.ApplyExecutionMutations(ctx, &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       token,
		OperationId: "op-atomic-rollback",
		Mutations: []*temporalessv1.ExecutionMutation{
			{Mutation: &temporalessv1.ExecutionMutation_PutTimer{PutTimer: &temporalessv1.TimerRecord{
				SchemaVersion: TimerRecordSchemaVersion,
				Key:           timerKey.Proto(),
				TimerKind:     SleepTimerKind,
				Status:        temporalessv1.TimerStatus_TIMER_STATUS_SCHEDULED,
				FireAt:        timestamppb.New(clock.Now().Add(time.Minute)),
				CreatedAt:     timestamppb.New(clock.Now()),
			}}},
			{Mutation: &temporalessv1.ExecutionMutation_PutActivity{PutActivity: actDone}},
		},
	})
	if !errors.Is(err, ErrTerminalImmutable) {
		t.Fatalf("terminal overwrite err = %v, want ErrTerminalImmutable", err)
	}
	if _, found, err := store.GetTimer(ctx, timerKey); err != nil || found {
		t.Fatalf("failed batch leaked timer mutation: found=%v err=%v", found, err)
	}

	// Complete workflow and verify Sweep refuses fenced-protected runs.
	wfDone := &temporalessv1.WorkflowRecord{
		SchemaVersion: WorkflowRecordSchemaVersion,
		Key:           runKey.Proto(),
		WorkflowType:  "workflow:test",
		Status:        temporalessv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED,
		Result:        mustPackString(t, "done"),
		CreatedAt:     timestamppb.New(clock.Now()),
		CompletedAt:   timestamppb.New(clock.Now()),
	}
	if _, err := store.ApplyExecutionMutations(ctx, &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       token,
		OperationId: "op-complete",
		Mutations: []*temporalessv1.ExecutionMutation{
			{Mutation: &temporalessv1.ExecutionMutation_PutWorkflow{PutWorkflow: wfDone}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReleaseExecution(ctx, &temporalessv1.ReleaseExecutionRequest{
		Token:       token,
		OperationId: "op-rel",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Sweep(ctx, &temporalessv1.SweepRequest{
		Namespace: DefaultNamespace,
		Now:       timestamppb.New(clock.Now().Add(2 * time.Hour)),
		MaxAge:    durationpb.New(time.Hour),
	}); !errors.Is(err, ErrFencedRunProtected) {
		t.Fatalf("Sweep on fenced run err = %v, want ErrFencedRunProtected", err)
	}

	// RetireRun blocks future AcquireExecution and DeliverEvent.
	if err := store.RetireRun(ctx, runKey); err != nil {
		t.Fatalf("RetireRun: %v", err)
	}
	if _, err := store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-x",
			AcquisitionId: "acq-x",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-retired-acq",
		StoreIncarnation: "inc-1",
	}); !errors.Is(err, ErrRunRetired) {
		t.Fatalf("AcquireExecution retired err = %v, want ErrRunRetired", err)
	}
	if _, err := DeliverEvent(ctx, store, NewEventKey("orders", "run-protected", "late"), wrapperspb.String("late")); !errors.Is(err, ErrRunRetired) {
		t.Fatalf("DeliverEvent retired err = %v, want ErrRunRetired", err)
	}

	// Generation exhaustion fails closed instead of wrapping.
	exhaustKey := NewWorkflowKey("orders", "run-exhaust")
	if err := store.SetGenerationForTesting(exhaustKey, MaxExecutionGeneration); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: exhaustKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-z",
			AcquisitionId: "acq-z",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-exhaust",
		StoreIncarnation: "inc-1",
	}); !errors.Is(err, ErrGenerationExhausted) {
		t.Fatalf("generation exhaustion err = %v, want ErrGenerationExhausted", err)
	}
}
