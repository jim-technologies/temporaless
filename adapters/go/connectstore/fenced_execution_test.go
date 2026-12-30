package connectstore

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/apache/opendal-go-services/fs"
	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	"github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1/temporalessv1connect"
	"github.com/jim-technologies/temporaless/core/go/storage"
	"github.com/jim-technologies/temporaless/core/go/workflow"
	opendal "github.com/jim-technologies/temporaless/third_party/opendal-go"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestReservedFencingRPCsRefuseOverHTTP(t *testing.T) {
	// A nil embedded store panics on any legacy point operation. Unsupported
	// operations must stop at the transport boundary without touching it.
	handler := NewHandler(struct{ storage.Store }{})
	_, service := temporalessv1connect.NewRecordStoreServiceHandler(handler)
	server := httptest.NewServer(service)
	defer server.Close()
	client := temporalessv1connect.NewRecordStoreServiceClient(server.Client(), server.URL)
	ctx := context.Background()
	response, err := client.GetStoreCapabilities(ctx, connect.NewRequest(&temporalessv1.GetStoreCapabilitiesRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if response.Msg.GetFencedExecutionCapability() != temporalessv1.FencedExecutionCapability_FENCED_EXECUTION_CAPABILITY_UNSUPPORTED || response.Msg.GetFencedExecutionStoreIncarnation() != "" {
		t.Fatalf("unexpected advertised fencing: %v", response.Msg)
	}
	tests := []struct {
		name string
		call func() error
	}{
		{"acquire", func() error {
			_, err := client.AcquireExecution(ctx, connect.NewRequest(&temporalessv1.AcquireExecutionRequest{}))
			return err
		}},
		{"renew", func() error {
			_, err := client.RenewExecution(ctx, connect.NewRequest(&temporalessv1.RenewExecutionRequest{}))
			return err
		}},
		{"release", func() error {
			_, err := client.ReleaseExecution(ctx, connect.NewRequest(&temporalessv1.ReleaseExecutionRequest{}))
			return err
		}},
		{"mutations", func() error {
			_, err := client.ApplyExecutionMutations(ctx, connect.NewRequest(&temporalessv1.ApplyExecutionMutationsRequest{}))
			return err
		}},
		{"receipt", func() error {
			_, err := client.GetExecutionOperation(ctx, connect.NewRequest(&temporalessv1.GetExecutionOperationRequest{}))
			return err
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.call(); connect.CodeOf(err) != connect.CodeUnimplemented {
				t.Fatalf("error=%v, want UNIMPLEMENTED", err)
			}
		})
	}
}

type fencingCapabilityClient struct {
	temporalessv1connect.RecordStoreServiceClient
	capability  temporalessv1.FencedExecutionCapability
	incarnation string
}

func (client fencingCapabilityClient) GetStoreCapabilities(context.Context, *connect.Request[temporalessv1.GetStoreCapabilitiesRequest]) (*connect.Response[temporalessv1.GetStoreCapabilitiesResponse], error) {
	return connect.NewResponse(&temporalessv1.GetStoreCapabilitiesResponse{
		FencedExecutionCapability:       client.capability,
		FencedExecutionStoreIncarnation: client.incarnation,
	}), nil
}

func TestClientFencingCapabilityValidation(t *testing.T) {
	tests := []struct {
		name        string
		value       temporalessv1.FencedExecutionCapability
		incarnation string
		want        temporalessv1.FencedExecutionCapability
		rejected    bool
	}{
		{"old server omitted capability", 0, "", storage.FencedExecutionUnsupported, false},
		{"unsupported", 1, "", storage.FencedExecutionUnsupported, false},
		{"atomic without incarnation fails closed", 2, "", 0, true},
		{"atomic with incarnation accepted", 2, "inc-1", storage.FencedExecutionAtomicRunMutations, false},
		{"unknown support", 99, "inc-1", 0, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := NewClientStore(fencingCapabilityClient{
				capability:  test.value,
				incarnation: test.incarnation,
			})
			capability, err := client.FencedExecutionCapability(context.Background())
			if test.rejected {
				if !errors.Is(err, storage.ErrFencedExecutionUnsupported) {
					t.Fatalf("error=%v, want unsupported", err)
				}
			} else if err != nil || capability != test.want {
				t.Fatalf("capability=%v error=%v, want %v", capability, err, test.want)
			}
		})
	}
}

func TestOpenDALStoreOverHTTPRefusesFencedExecution(t *testing.T) {
	operator, err := opendal.NewOperator(fs.Scheme, opendal.OperatorOptions{"root": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operator.Close)
	rawStore := storage.NewOpenDALStore(operator)

	_, httpHandler := NewHTTPHandler(rawStore)
	server := httptest.NewServer(httpHandler)
	defer server.Close()

	client := NewHTTPClientStore(server.Client(), server.URL)
	_, err = workflow.Run(context.Background(), client, &workflow.Options{
		WorkflowId: "wf-http-raw",
		RunId:      "r1",
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "worker-a",
			AcquisitionId: "acq-1",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
	}, nil, wrapperspb.String("in"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			t.Fatal("OpenDAL-backed HTTP server must not run fenced workflow body")
			return nil, nil
		})
	if !errors.Is(err, storage.ErrFencedExecutionUnsupported) {
		t.Fatalf("err = %v, want ErrFencedExecutionUnsupported", err)
	}
}

func TestConnectHTTPFencedTakeoverAndLegacyProtectionEndToEnd(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}

	backend := storage.NewTransactionalStore(
		storage.WithStoreIncarnation("inc-http-e2e"),
		storage.WithClock(clock),
	)
	_, httpHandler := NewHTTPHandlerWithLocalQuery(backend, backend)
	server := httptest.NewServer(httpHandler)
	defer server.Close()

	clientA := NewHTTPClientStore(server.Client(), server.URL)
	clientB := NewHTTPClientStore(server.Client(), server.URL)
	ctx := context.Background()

	capA, err := clientA.FencedExecutionCapability(ctx)
	if err != nil || capA != storage.FencedExecutionAtomicRunMutations {
		t.Fatalf("clientA cap=%v err=%v", capA, err)
	}

	runKey := storage.NewWorkflowKey("http-fenced", "run-1")

	// Client A acquires generation 1 directly over HTTP.
	acqA, err := clientA.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "node-a",
			AcquisitionId: "acq-a",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq-a",
		StoreIncarnation: "inc-http-e2e",
	})
	if err != nil {
		t.Fatalf("HTTP acquire A: %v", err)
	}
	tokenA := acqA.GetReceipt().GetAcquired().GetToken()
	if tokenA.GetGeneration() != 1 {
		t.Fatalf("genA = %d, want 1", tokenA.GetGeneration())
	}

	// Client B is blocked while A is live.
	_, err = clientB.AcquireExecution(ctx, &temporalessv1.AcquireExecutionRequest{
		Key: runKey.Proto(),
		Options: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "node-b",
			AcquisitionId: "acq-b",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
		OperationId:      "op-acq-b-live",
		StoreIncarnation: "inc-http-e2e",
	})
	if !errors.Is(err, storage.ErrExecutionBusy) {
		t.Fatalf("HTTP live challenger err = %v, want ErrExecutionBusy", err)
	}

	// Tokenless legacy mutations over HTTP are refused with ErrFencedRunProtected!
	if err := clientA.PutWorkflow(ctx, &temporalessv1.WorkflowRecord{
		SchemaVersion: storage.WorkflowRecordSchemaVersion,
		Key:           runKey.Proto(),
		WorkflowType:  "workflow:test",
		Status:        temporalessv1.WorkflowStatus_WORKFLOW_STATUS_IN_PROGRESS,
		CreatedAt:     timestamppb.New(clock()),
	}); !errors.Is(err, storage.ErrFencedRunProtected) {
		t.Fatalf("HTTP legacy PutWorkflow err = %v, want ErrFencedRunProtected", err)
	}
	if _, err := clientA.DeleteRun(ctx, runKey); !errors.Is(err, storage.ErrFencedRunProtected) {
		t.Fatalf("HTTP legacy DeleteRun err = %v, want ErrFencedRunProtected", err)
	}

	// Expire A's lease -> Client B runs a full fenced workflow.Run over HTTP and takes over!
	advance(35 * time.Second)
	res, err := workflow.Run(ctx, clientB, &workflow.Options{
		WorkflowId: runKey.WorkflowID,
		RunId:      runKey.RunID,
		FencedExecution: &temporalessv1.FencedExecutionOptions{
			OwnerId:       "node-b",
			AcquisitionId: "acq-b-takeover",
			LeaseDuration: durationpb.New(30 * time.Second),
		},
	}, nil, wrapperspb.String("hello"), func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
		func(wfCtx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			return workflow.ExecuteActivity(wfCtx, &workflow.ActivityOptions{ActivityId: "work"}, req,
				func() *wrapperspb.StringValue { return &wrapperspb.StringValue{} },
				func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
					return wrapperspb.String("http-fenced:" + in.GetValue()), nil
				})
		})
	if err != nil {
		t.Fatalf("HTTP fenced workflow.Run by B: %v", err)
	}
	if res.GetValue() != "http-fenced:hello" {
		t.Fatalf("result = %q, want http-fenced:hello", res.GetValue())
	}

	// Stale token A cannot mutate, renew, or release over HTTP.
	if _, err := clientA.RenewExecution(ctx, &temporalessv1.RenewExecutionRequest{
		Token:         tokenA,
		LeaseDuration: durationpb.New(30 * time.Second),
		OperationId:   "op-a-stale-renew",
	}); !errors.Is(err, storage.ErrExecutionFence) {
		t.Fatalf("HTTP stale renew err = %v, want ErrExecutionFence", err)
	}
	if _, err := clientA.ReleaseExecution(ctx, &temporalessv1.ReleaseExecutionRequest{
		Token:       tokenA,
		OperationId: "op-a-stale-release",
	}); !errors.Is(err, storage.ErrExecutionFence) {
		t.Fatalf("HTTP stale release err = %v, want ErrExecutionFence", err)
	}
	if _, err := clientA.ApplyExecutionMutations(ctx, &temporalessv1.ApplyExecutionMutationsRequest{
		Token:       tokenA,
		OperationId: "op-a-stale-mut",
		Mutations: []*temporalessv1.ExecutionMutation{
			{Mutation: &temporalessv1.ExecutionMutation_DeleteWorkflow{DeleteWorkflow: runKey.Proto()}},
		},
	}); !errors.Is(err, storage.ErrExecutionFence) {
		t.Fatalf("HTTP stale mutate err = %v, want ErrExecutionFence", err)
	}

	// Read-only receipt lookup over HTTP returns A's original committed acquire receipt.
	receiptResp, err := clientA.GetExecutionOperation(ctx, &temporalessv1.GetExecutionOperationRequest{
		Key:              runKey.Proto(),
		StoreIncarnation: "inc-http-e2e",
		OperationId:      "op-acq-a",
	})
	if err != nil || !receiptResp.GetFound() {
		t.Fatalf("HTTP GetExecutionOperation: found=%v err=%v", receiptResp.GetFound(), err)
	}
	if receiptResp.GetReceipt().GetAcquired().GetToken().GetGeneration() != 1 {
		t.Fatalf("receipt gen = %d, want 1", receiptResp.GetReceipt().GetAcquired().GetToken().GetGeneration())
	}

	// Sweep over HTTP refuses the fenced-protected completed run.
	if _, err := clientB.Sweep(ctx, &temporalessv1.SweepRequest{
		Namespace: storage.DefaultNamespace,
		Now:       timestamppb.New(time.Now().UTC().Add(2 * time.Hour)),
		MaxAge:    durationpb.New(time.Hour),
	}); !errors.Is(err, storage.ErrFencedRunProtected) {
		t.Fatalf("HTTP Sweep on fenced run err = %v, want ErrFencedRunProtected", err)
	}
}
