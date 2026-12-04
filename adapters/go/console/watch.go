package console

import (
	"context"
	"time"

	"github.com/jim-technologies/temporaless/adapters/go/console/internal/terminalv1"
	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	inspectionv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1/inspectionv1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxRunWatches    = 8
	runWatchInterval = 3 * time.Second
	runWatchLifetime = 15 * time.Second
)

// Stream observes a selected run through the same authorized inspection path
// as Get. It sends the current summary promptly and ends at a terminal state
// or the observation deadline. Clients can start a new observation for a
// still-running workflow.
func (service *TerminalService) Stream(request *terminalv1.DataRequest, stream terminalv1.TerminalService_StreamServer) error {
	if request.GetSourceId() != SourceRunSummary {
		return status.Error(codes.InvalidArgument, "select the streamable run summary source")
	}
	params := request.GetParams()
	if unselected(params, "store", "namespace", "workflow_id", "run_id") {
		return status.Error(codes.InvalidArgument, "select a store, namespace, workflow ID, and run ID")
	}
	zone, err := service.zone(params["tz"])
	if err != nil {
		return err
	}
	select {
	case service.watches <- struct{}{}:
		defer func() { <-service.watches }()
	default:
		return status.Error(codes.ResourceExhausted, "run observation capacity reached")
	}

	parent := stream.Context()
	ctx, cancel := context.WithTimeout(parent, runWatchLifetime)
	defer cancel()
	ticker := time.NewTicker(runWatchInterval)
	defer ticker.Stop()
	descriptionRequest := describeRequest(params)
	sent := false
	for ctx.Err() == nil {
		description, err := service.inspection.DescribeRun(ctx, descriptionRequest)
		// Some storage backends can finish a read after cancellation.
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			return err
		}
		if err := stream.Send(runSummary(params, description, zone)); err != nil {
			return err
		}
		sent = true
		if description.GetWorkflow().GetStatus() != temporalessv1.WorkflowStatus_WORKFLOW_STATUS_IN_PROGRESS {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	if sent && parent.Err() == nil {
		return nil
	}
	return status.FromContextError(ctx.Err()).Err()
}

func describeRequest(params map[string]string) *inspectionv1.DescribeRunRequest {
	return &inspectionv1.DescribeRunRequest{
		Store: params["store"],
		Key: &temporalessv1.WorkflowKey{
			Namespace:  params["namespace"],
			WorkflowId: params["workflow_id"],
			RunId:      params["run_id"],
		},
	}
}

func runSummary(params map[string]string, description *inspectionv1.DescribeRunResponse, zone displayZone) *terminalv1.DataResponse {
	return &terminalv1.DataResponse{Payload: &terminalv1.DataResponse_Object{Object: runSummaryObject(params, description, zone)}}
}
