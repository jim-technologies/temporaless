package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	"github.com/jim-technologies/temporaless/core/go/storage"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// ExecutionBusyError reports that a fenced workflow run is currently held by
// another live (non-expired) execution lease.
type ExecutionBusyError struct {
	WorkflowID string
	RunID      string
	Cause      error
}

func (err *ExecutionBusyError) Error() string {
	if err.Cause != nil {
		return fmt.Sprintf("fenced execution for %q/%q is busy: %v", err.WorkflowID, err.RunID, err.Cause)
	}
	return fmt.Sprintf("fenced execution for %q/%q is busy", err.WorkflowID, err.RunID)
}

func (err *ExecutionBusyError) Unwrap() []error {
	if err.Cause != nil {
		return []error{storage.ErrExecutionBusy, ErrClaimBusy, err.Cause}
	}
	return []error{storage.ErrExecutionBusy, ErrClaimBusy}
}

type fencedSession struct {
	rawStore      storage.Store
	fencedStore   storage.FencedExecutionStore
	run           storage.WorkflowKey
	token         *temporalessv1.ExecutionToken
	leaseDuration time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	opSeq atomic.Uint64

	mu       sync.Mutex
	lost     error
	leaseExp time.Time
	stopped  bool

	stopCh chan struct{}
	wg     sync.WaitGroup
}

func fencedOperationID(prefix string, acquisitionID string, generation uint64, seq uint64) string {
	var raw string
	if generation == 0 {
		raw = fmt.Sprintf("%s:%s", prefix, acquisitionID)
	} else if seq == 0 {
		raw = fmt.Sprintf("%s:%s:g%d", prefix, acquisitionID, generation)
	} else {
		raw = fmt.Sprintf("%s:%s:g%d:%d", prefix, acquisitionID, generation, seq)
	}
	if len(raw) <= 256 {
		return raw
	}
	sum := sha256.Sum256([]byte(acquisitionID))
	shortID := hex.EncodeToString(sum[:16])
	if generation == 0 {
		return fmt.Sprintf("%s:%s", prefix, shortID)
	}
	if seq == 0 {
		return fmt.Sprintf("%s:%s:g%d", prefix, shortID, generation)
	}
	return fmt.Sprintf("%s:%s:g%d:%d", prefix, shortID, generation, seq)
}

func heartbeatInterval(leaseDuration time.Duration) time.Duration {
	interval := leaseDuration / 3
	if interval < time.Millisecond {
		interval = leaseDuration / 2
	}
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	return interval
}

func newFencedSession(
	parent context.Context,
	rawStore storage.Store,
	fencedStore storage.FencedExecutionStore,
	run storage.WorkflowKey,
	lease *temporalessv1.ExecutionLease,
	leaseDuration time.Duration,
) *fencedSession {
	sessionCtx, sessionCancel := context.WithCancel(parent)
	session := &fencedSession{
		rawStore:      rawStore,
		fencedStore:   fencedStore,
		run:           run,
		token:         proto.Clone(lease.GetToken()).(*temporalessv1.ExecutionToken),
		leaseDuration: leaseDuration,
		ctx:           sessionCtx,
		cancel:        sessionCancel,
		leaseExp:      lease.GetExpiresAt().AsTime(),
		stopCh:        make(chan struct{}),
	}
	session.wg.Add(1)
	go session.renewLoop(parent)
	return session
}

func (s *fencedSession) nextOpID(prefix string) string {
	seq := s.opSeq.Add(1)
	return fencedOperationID(prefix, s.token.GetAcquisitionId(), s.token.GetGeneration(), seq)
}

func (s *fencedSession) markLost(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.lost == nil {
		s.lost = err
	}
	s.mu.Unlock()
	s.cancel()
}

func (s *fencedSession) lostErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lost
}

func (s *fencedSession) renewLoop(parent context.Context) {
	defer s.wg.Done()
	interval := heartbeatInterval(s.leaseDuration)
	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-parent.Done():
			return
		case <-s.ctx.Done():
			return
		case <-timer.C:
			req := &temporalessv1.RenewExecutionRequest{
				Token:         proto.Clone(s.token).(*temporalessv1.ExecutionToken),
				LeaseDuration: durationpb.New(s.leaseDuration),
				OperationId:   s.nextOpID("ren"),
			}
			renewCtx, renewCancel := context.WithTimeout(s.ctx, max(s.leaseDuration, 5*time.Second))
			resp, err := s.fencedStore.RenewExecution(renewCtx, req)
			renewCancel()
			if err != nil {
				if storage.IsFencedCoordinationError(err) {
					s.markLost(err)
					return
				}
				if s.ctx.Err() != nil {
					return
				}
				timer.Reset(max(interval/2, time.Millisecond))
				continue
			}
			if valErr := storage.ValidateRenewExecutionResponse(req, resp); valErr != nil {
				s.markLost(valErr)
				return
			}
			s.mu.Lock()
			s.leaseExp = resp.GetReceipt().GetRenewed().GetExpiresAt().AsTime()
			s.mu.Unlock()
			timer.Reset(interval)
		}
	}
}

func (s *fencedSession) stopRenewal() {
	s.mu.Lock()
	alreadyStopped := s.stopped
	s.stopped = true
	s.mu.Unlock()
	if !alreadyStopped {
		close(s.stopCh)
	}
	s.wg.Wait()
	s.cancel()
}

func (s *fencedSession) release(parent context.Context) error {
	s.stopRenewal()
	if s.lostErr() != nil {
		// Authority was already lost; do not attempt to release a lease we no
		// longer hold.
		return nil
	}
	req := &temporalessv1.ReleaseExecutionRequest{
		Token:       proto.Clone(s.token).(*temporalessv1.ExecutionToken),
		OperationId: fencedOperationID("rel", s.token.GetAcquisitionId(), s.token.GetGeneration(), 0),
	}
	releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
	defer releaseCancel()
	resp, err := s.fencedStore.ReleaseExecution(releaseCtx, req)
	if err != nil {
		if storage.IsFencedCoordinationError(err) {
			s.markLost(err)
		}
		return err
	}
	return storage.ValidateReleaseExecutionResponse(req, resp)
}

func (s *fencedSession) applyMutations(
	ctx context.Context,
	mutations []*temporalessv1.ExecutionMutation,
) (*temporalessv1.ExecutionMutationResults, error) {
	if lost := s.lostErr(); lost != nil {
		return nil, lost
	}
	req := &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       proto.Clone(s.token).(*temporalessv1.ExecutionToken),
		OperationId: s.nextOpID("mut"),
		Mutations:   mutations,
	}
	resp, err := s.fencedStore.ApplyExecutionMutations(ctx, req)
	if err != nil {
		if storage.IsFencedCoordinationError(err) {
			s.markLost(err)
		}
		return nil, err
	}
	if err := storage.ValidateApplyExecutionMutationsResponse(req, resp); err != nil {
		return nil, err
	}
	return resp.GetReceipt().GetApplied(), nil
}

func (s *fencedSession) store() *fencedSessionStore {
	return &fencedSessionStore{session: s}
}

// fencedSessionStore adapts a fencedSession into storage.Store so every run
// write and delete flows exclusively through ApplyExecutionMutations with no
// fallback to legacy tokenless writes.
type fencedSessionStore struct {
	session *fencedSession
}

var _ storage.Store = (*fencedSessionStore)(nil)

func (s *fencedSessionStore) ensureInScope(namespace, workflowID, runID string) error {
	if namespace == "" {
		namespace = storage.DefaultNamespace
	}
	run := s.session.run
	if run.Namespace == "" {
		run.Namespace = storage.DefaultNamespace
	}
	if namespace != run.Namespace || workflowID != run.WorkflowID || runID != run.RunID {
		return fmt.Errorf(
			"%w: fenced session for %s/%s/%s cannot mutate %s/%s/%s",
			storage.ErrExecutionFence,
			run.Namespace, run.WorkflowID, run.RunID,
			namespace, workflowID, runID,
		)
	}
	return nil
}

func (s *fencedSessionStore) GetWorkflow(ctx context.Context, key storage.WorkflowKey) (*temporalessv1.WorkflowRecord, bool, error) {
	return s.session.rawStore.GetWorkflow(ctx, key)
}

func (s *fencedSessionStore) PutWorkflow(ctx context.Context, record *temporalessv1.WorkflowRecord) error {
	key := storage.WorkflowKeyFromProto(record.GetKey())
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return err
	}
	_, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_PutWorkflow{PutWorkflow: record}},
	})
	return err
}

func (s *fencedSessionStore) GetLatestWorkflowRun(ctx context.Context, namespace string, workflowID string) (*temporalessv1.LatestWorkflowRunPointer, bool, error) {
	return s.session.rawStore.GetLatestWorkflowRun(ctx, namespace, workflowID)
}

func (s *fencedSessionStore) DeleteWorkflow(ctx context.Context, key storage.WorkflowKey) (bool, error) {
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return false, err
	}
	applied, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_DeleteWorkflow{DeleteWorkflow: key.Proto()}},
	})
	if err != nil {
		return false, err
	}
	return applied.GetResults()[0].GetExisted(), nil
}

func (s *fencedSessionStore) GetActivity(ctx context.Context, key storage.ActivityKey) (*temporalessv1.ActivityRecord, bool, error) {
	return s.session.rawStore.GetActivity(ctx, key)
}

func (s *fencedSessionStore) PutActivity(ctx context.Context, record *temporalessv1.ActivityRecord) error {
	key := storage.ActivityKeyFromProto(record.GetKey())
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return err
	}
	_, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_PutActivity{PutActivity: record}},
	})
	return err
}

func (s *fencedSessionStore) ListActivities(ctx context.Context, key storage.WorkflowKey) ([]*temporalessv1.ActivityRecord, error) {
	return s.session.rawStore.ListActivities(ctx, key)
}

func (s *fencedSessionStore) DeleteActivity(ctx context.Context, key storage.ActivityKey) (bool, error) {
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return false, err
	}
	applied, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_DeleteActivity{DeleteActivity: key.Proto()}},
	})
	if err != nil {
		return false, err
	}
	return applied.GetResults()[0].GetExisted(), nil
}

func (s *fencedSessionStore) GetTimer(ctx context.Context, key storage.TimerKey) (*temporalessv1.TimerRecord, bool, error) {
	return s.session.rawStore.GetTimer(ctx, key)
}

func (s *fencedSessionStore) PutTimer(ctx context.Context, record *temporalessv1.TimerRecord) error {
	key := storage.TimerKeyFromProto(record.GetKey())
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return err
	}
	_, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_PutTimer{PutTimer: record}},
	})
	return err
}

func (s *fencedSessionStore) ListTimers(ctx context.Context, key storage.WorkflowKey, status temporalessv1.TimerStatus) ([]*temporalessv1.TimerRecord, error) {
	return s.session.rawStore.ListTimers(ctx, key, status)
}

func (s *fencedSessionStore) DeleteTimer(ctx context.Context, key storage.TimerKey) (bool, error) {
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return false, err
	}
	applied, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_DeleteTimer{DeleteTimer: key.Proto()}},
	})
	if err != nil {
		return false, err
	}
	return applied.GetResults()[0].GetExisted(), nil
}

func (s *fencedSessionStore) GetEvent(ctx context.Context, key storage.EventKey) (*temporalessv1.EventRecord, bool, error) {
	return s.session.rawStore.GetEvent(ctx, key)
}

func (s *fencedSessionStore) PutEvent(ctx context.Context, record *temporalessv1.EventRecord) error {
	key := storage.EventKeyFromProto(record.GetKey())
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return err
	}
	_, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_PutEvent{PutEvent: record}},
	})
	return err
}

func (s *fencedSessionStore) ListEvents(ctx context.Context, key storage.WorkflowKey) ([]*temporalessv1.EventRecord, error) {
	return s.session.rawStore.ListEvents(ctx, key)
}

func (s *fencedSessionStore) DeleteEvent(ctx context.Context, key storage.EventKey) (bool, error) {
	if err := s.ensureInScope(key.Namespace, key.WorkflowID, key.RunID); err != nil {
		return false, err
	}
	applied, err := s.session.applyMutations(ctx, []*temporalessv1.ExecutionMutation{
		{Mutation: &temporalessv1.ExecutionMutation_DeleteEvent{DeleteEvent: key.Proto()}},
	})
	if err != nil {
		return false, err
	}
	return applied.GetResults()[0].GetExisted(), nil
}

func (s *fencedSessionStore) DueTimers(ctx context.Context, namespace string, now time.Time) ([]storage.DueTimer, error) {
	return s.session.rawStore.DueTimers(ctx, namespace, now)
}

// isFencedSessionError reports whether err is a fenced coordination or busy
// error that must bypass retry/failure recording and abort cleanly.
func isFencedSessionError(err error) bool {
	return storage.IsFencedCoordinationError(err) || errors.Is(err, storage.ErrExecutionBusy)
}
