package workflow

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/opendal-go-services/fs"
	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	"github.com/jim-technologies/temporaless/core/go/storage"
	opendal "github.com/jim-technologies/temporaless/third_party/opendal-go"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestRunRefusesFencingBeforeStoreOrBody(t *testing.T) {
	tests := []struct {
		name       string
		claimOwner string
	}{
		{name: "unclaimed"},
		{name: "legacy claims", claimOwner: "worker"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Every store method would panic if called through this nil interface.
			store := struct{ storage.Store }{}
			_, err := Run(context.Background(), store, &Options{
				WorkflowId: "workflow", RunId: "run", ClaimOwnerId: test.claimOwner,
				FencedExecution: &temporalessv1.FencedExecutionOptions{
					OwnerId: "worker", AcquisitionId: "invocation", LeaseDuration: durationpb.New(30 * time.Second),
				},
			}, nil, wrapperspb.String("request"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
				func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
					t.Fatal("unsupported fencing entered workflow body")
					return nil, nil
				})
			if !errors.Is(err, storage.ErrFencedExecutionUnsupported) {
				t.Fatalf("error=%v, want unsupported", err)
			}
		})
	}
}

func TestOpenDALStoreStillRefusesFencedExecutionFailClosed(t *testing.T) {
	operator, err := opendal.NewOperator(fs.Scheme, opendal.OperatorOptions{"root": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operator.Close)
	store := storage.NewOpenDALStore(operator)

	_, err = Run(context.Background(), store, &Options{
		WorkflowId: "wf-raw",
		RunId:      "run-raw",
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-raw",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
	}, nil, wrapperspb.String("in"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			t.Fatal("OpenDALStore must not enter fenced workflow body")
			return nil, nil
		})
	if !errors.Is(err, storage.ErrFencedExecutionUnsupported) {
		t.Fatalf("err = %v, want ErrFencedExecutionUnsupported", err)
	}
}

// controlledClock provides deterministic store time for qualification tests.
type controlledClock struct {
	mu  sync.Mutex
	now time.Time
}

func newControlledClock() *controlledClock {
	return &controlledClock{now: time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *controlledClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *controlledClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// pauseRenewStore wraps a TransactionalStore and pauses RenewExecution calls
// for a chosen owner to simulate a GC pause / network partition on holder A.
type pauseRenewStore struct {
	*storage.TransactionalStore
	mu          sync.Mutex
	pausedOwner string
	pauseCh     chan struct{}
}

func (s *pauseRenewStore) RenewExecution(
	ctx context.Context,
	req *temporalessv1.RenewExecutionRequest,
) (*temporalessv1.RenewExecutionResponse, error) {
	s.mu.Lock()
	paused := s.pausedOwner != "" && req.GetToken().GetOwnerId() == s.pausedOwner
	ch := s.pauseCh
	s.mu.Unlock()
	if paused && ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.TransactionalStore.RenewExecution(ctx, req)
}

func TestFencedExecutionQualificationTakeoverAndSplitBrain(t *testing.T) {
	clock := newControlledClock()
	base := storage.NewTransactionalStore(
		storage.WithStoreIncarnation("inc-qual"),
		storage.WithClock(clock.Now),
	)
	unpauseA := make(chan struct{})
	store := &pauseRenewStore{
		TransactionalStore: base,
		pausedOwner:        "worker-a",
		pauseCh:            unpauseA,
	}

	ctx := context.Background()
	runKey := storage.NewWorkflowKey("qual-wf", "run-1")
	aStarted := make(chan struct{})
	aResume := make(chan struct{})
	var aResultErr error
	var aDone sync.WaitGroup
	var step1Executions atomic.Int32

	// Launch holder A: runs step-1, commits it under gen 1, then pauses before step-2.
	aDone.Add(1)
	go func() {
		defer aDone.Done()
		_, aResultErr = Run(ctx, store, &Options{
			WorkflowId: runKey.WorkflowID,
			RunId:      runKey.RunID,
			FencedExecution: &temporalessv1.FencedExecutionOptions{
				OwnerId:       "worker-a",
				AcquisitionId: "acq-a",
				LeaseDuration: durationpb.New(30 * time.Second),
			},
		}, nil, wrapperspb.String("payload"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
			func(wfCtx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				step1, err := ExecuteActivity(wfCtx, &ActivityOptions{ActivityId: "step-1"}, req,
					func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
					func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						step1Executions.Add(1)
						return wrapperspb.String("step1:" + in.GetValue()), nil
					})
				if err != nil {
					return nil, err
				}
				close(aStarted)
				<-aResume
				// Attempt a stale write after A was paused and superseded by B.
				_, err = ExecuteActivity(wfCtx, &ActivityOptions{ActivityId: "step-2"}, step1,
					func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
					func(_ context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						return wrapperspb.String("stale-from-a"), nil
					})
				if err != nil {
					return nil, err
				}
				return wrapperspb.String("stale-terminal-a"), nil
			})
	}()

	<-aStarted

	// 1. Live holder A blocks concurrent challenger C with busy error.
	_, busyErr := Run(ctx, store, &Options{
		WorkflowId: runKey.WorkflowID,
		RunId:      runKey.RunID,
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-c",
			AcquisitionId: "acq-c",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
	}, nil, wrapperspb.String("payload"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			t.Fatal("challenger entered body while holder A was live")
			return nil, nil
		})
	if !errors.Is(busyErr, storage.ErrExecutionBusy) || !errors.Is(busyErr, ErrClaimBusy) {
		t.Fatalf("live challenger err = %v, want ErrExecutionBusy / ErrClaimBusy", busyErr)
	}

	// 2. Advance store clock past A's lease expiry -> automatic fenced takeover by B!
	clock.Advance(35 * time.Second)
	bStep2Started := make(chan struct{})
	bAllowFinish := make(chan struct{})
	var bResult *wrapperspb.StringValue
	var bErr error
	var bDone sync.WaitGroup
	bDone.Add(1)
	go func() {
		defer bDone.Done()
		bResult, bErr = Run(ctx, store, &Options{
			WorkflowId: runKey.WorkflowID,
			RunId:      runKey.RunID,
			FencedExecution: &temporalessv1.FencedExecutionOptions{
				OwnerId:       "worker-b",
				AcquisitionId: "acq-b",
				LeaseDuration: durationpb.New(30 * time.Second),
			},
		}, nil, wrapperspb.String("payload"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
			func(wfCtx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				// step-1 replays from A's committed checkpoint without re-executing!
				step1, err := ExecuteActivity(wfCtx, &ActivityOptions{ActivityId: "step-1"}, req,
					func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
					func(_ context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						step1Executions.Add(1)
						return wrapperspb.String("unexpected-rerun"), nil
					})
				if err != nil {
					return nil, err
				}
				close(bStep2Started)
				<-bAllowFinish
				step2, err := ExecuteActivity(wfCtx, &ActivityOptions{ActivityId: "step-2"}, step1,
					func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
					func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						return wrapperspb.String("winner-b:" + in.GetValue()), nil
					})
				if err != nil {
					return nil, err
				}
				return step2, nil
			})
	}()

	<-bStep2Started

	// 3. Resume paused stale holder A while B is still actively holding gen 2!
	close(unpauseA)
	close(aResume)
	aDone.Wait()

	// A MUST fail with a fenced coordination error (NOT mark workflow FAILED, NOT release B's lease!).
	if !storage.IsFencedCoordinationError(aResultErr) {
		t.Fatalf("stale holder A err = %v, want fenced coordination error", aResultErr)
	}

	// Verify workflow is STILL IN_PROGRESS (NOT FAILED!) and B's lease is STILL HELD!
	wfMid, found, err := base.GetWorkflow(ctx, runKey)
	if err != nil || !found {
		t.Fatalf("workflow mid-takeover: found=%v err=%v", found, err)
	}
	if wfMid.GetStatus() != temporalessv1.WorkflowStatus_WORKFLOW_STATUS_IN_PROGRESS {
		t.Fatalf("stale holder A corrupted workflow status to %s, want IN_PROGRESS", wfMid.GetStatus())
	}

	// Verify B's lease was NOT released by A: another challenger D is still blocked!
	_, busyD := Run(ctx, store, &Options{
		WorkflowId: runKey.WorkflowID,
		RunId:      runKey.RunID,
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-d",
			AcquisitionId: "acq-d",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
	}, nil, wrapperspb.String("payload"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			t.Fatal("stale holder A must not release successor B's lease")
			return nil, nil
		})
	if !errors.Is(busyD, storage.ErrExecutionBusy) {
		t.Fatalf("challenger D err = %v, want ErrExecutionBusy (B still holds lease)", busyD)
	}

	// 4. Allow B to complete cleanly.
	close(bAllowFinish)
	bDone.Wait()
	if bErr != nil {
		t.Fatalf("successor B failed: %v", bErr)
	}
	if bResult.GetValue() != "winner-b:step1:payload" {
		t.Fatalf("B result = %q, want winner-b:step1:payload", bResult.GetValue())
	}
	if step1Executions.Load() != 1 {
		t.Fatalf("step-1 executions = %d, want 1 (replayed cleanly)", step1Executions.Load())
	}

	// 5. Subsequent call replays COMPLETED terminal result read-only!
	replayed, err := Run(ctx, store, &Options{
		WorkflowId: runKey.WorkflowID,
		RunId:      runKey.RunID,
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-replay",
			AcquisitionId: "acq-replay",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
	}, nil, wrapperspb.String("payload"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			t.Fatal("terminal replay must not execute body")
			return nil, nil
		})
	if err != nil {
		t.Fatalf("terminal replay err: %v", err)
	}
	if replayed.GetValue() != "winner-b:step1:payload" {
		t.Fatalf("replayed = %q, want winner-b:step1:payload", replayed.GetValue())
	}
}

func TestFencedExecutionBackgroundHeartbeatRenewalKeepsLongRunAlive(t *testing.T) {
	// Real wall-clock store with a short 90ms lease; body sleeps 260ms (~3x lease)
	// while background RenewExecution heartbeats keep ownership alive and block challengers!
	store := storage.NewTransactionalStore()
	ctx := context.Background()
	runKey := storage.NewWorkflowKey("heartbeat-wf", "run-hb")

	started := make(chan struct{})
	done := make(chan error, 1)
	var out *wrapperspb.StringValue

	go func() {
		var err error
		out, err = Run(ctx, store, &Options{
			WorkflowId: runKey.WorkflowID,
			RunId:      runKey.RunID,
			FencedExecution: &temporalessv1.FencedExecutionOptions{
				OwnerId:       "worker-hb",
				AcquisitionId: "acq-hb",
				LeaseDuration: durationpb.New(90 * time.Millisecond),
			},
		}, nil, wrapperspb.String("long"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
			func(wfCtx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				close(started)
				select {
				case <-time.After(260 * time.Millisecond):
				case <-wfCtx.Done():
					return nil, wfCtx.Err()
				}
				return wrapperspb.String("alive:" + req.GetValue()), nil
			})
		done <- err
	}()

	<-started
	// Sleep past the initial 90ms lease; background renewal must still hold the lease!
	time.Sleep(150 * time.Millisecond)
	_, challengerErr := Run(ctx, store, &Options{
		WorkflowId: runKey.WorkflowID,
		RunId:      runKey.RunID,
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-challenger",
			AcquisitionId: "acq-challenger",
			LeaseDuration: durationpb.New(90 * time.Millisecond),
		},
	}, nil, wrapperspb.String("long"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			t.Fatal("challenger entered body despite active heartbeat renewal")
			return nil, nil
		})
	if !errors.Is(challengerErr, storage.ErrExecutionBusy) {
		t.Fatalf("challenger err = %v, want ErrExecutionBusy", challengerErr)
	}

	if err := <-done; err != nil {
		t.Fatalf("heartbeat workflow failed: %v", err)
	}
	if out.GetValue() != "alive:long" {
		t.Fatalf("out = %q, want alive:long", out.GetValue())
	}
}

func TestFencedExecutionSleepEventAndDurableRetry(t *testing.T) {
	store := storage.NewTransactionalStore()
	ctx := context.Background()
	runKey := storage.NewWorkflowKey("fenced-primitives", "run-1")
	evKey := storage.NewEventKey(runKey.WorkflowID, runKey.RunID, "approval")

	var attempts atomic.Int32
	invoke := func(acqID string) (*wrapperspb.StringValue, error) {
		return Run(ctx, store, &Options{
			WorkflowId: runKey.WorkflowID,
			RunId:      runKey.RunID,
			FencedExecution: &temporalessv1.FencedExecutionOptions{
				OwnerId:       "worker-1",
				AcquisitionId: acqID,
				LeaseDuration: durationpb.New(30 * time.Second),
			},
		}, nil, wrapperspb.String("go"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
			func(wfCtx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				if err := Sleep(wfCtx, "nap", 20*time.Millisecond); err != nil {
					return nil, err
				}
				ev, err := WaitEvent(wfCtx, "approval", func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} }, nil)
				if err != nil {
					return nil, err
				}
				actRes, err := ExecuteActivity(wfCtx, &ActivityOptions{
					ActivityId:   "flaky",
					RetryTimerId: "retry-flaky",
					RetryPolicy: &RetryPolicy{
						MaximumAttempts:         2,
						InitialInterval:         durationpb.New(20 * time.Millisecond),
						BackoffCoefficient:      1.0,
						DurableBackoffThreshold: durationpb.New(10 * time.Millisecond),
					},
				}, ev, func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
					func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						if attempts.Add(1) == 1 {
							return nil, NewActivityError("transient", "try again", nil)
						}
						return wrapperspb.String("done:" + in.GetValue()), nil
					})
				if err != nil {
					return nil, err
				}
				return actRes, nil
			})
	}

	// 1. Sleep pending (and lease cleanly released).
	_, err := invoke("acq-1")
	if !errors.Is(err, ErrTimerPending) {
		t.Fatalf("invocation 1 err = %v, want ErrTimerPending", err)
	}
	time.Sleep(30 * time.Millisecond)

	// 2. Event pending (and external DeliverEvent succeeds on the fenced-protected run).
	_, err = invoke("acq-2")
	if !errors.Is(err, ErrEventPending) {
		t.Fatalf("invocation 2 err = %v, want ErrEventPending", err)
	}
	if _, err := storage.DeliverEvent(ctx, store, evKey, wrapperspb.String("ok")); err != nil {
		t.Fatalf("DeliverEvent on fenced run: %v", err)
	}

	// 3. Durable activity retry pending (timer + RETRYING committed atomically).
	_, err = invoke("acq-3")
	if !errors.Is(err, ErrTimerPending) {
		t.Fatalf("invocation 3 err = %v, want ErrTimerPending (durable retry)", err)
	}
	time.Sleep(30 * time.Millisecond)

	// 4. Final invocation completes cleanly.
	res, err := invoke("acq-4")
	if err != nil {
		t.Fatalf("invocation 4 err = %v", err)
	}
	if res.GetValue() != "done:ok" {
		t.Fatalf("result = %q, want done:ok", res.GetValue())
	}
}
