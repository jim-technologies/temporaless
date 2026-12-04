package console

import (
	"testing"
	"time"

	temporalessv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1"
	inspectionv1 "github.com/jim-technologies/temporaless/core/go/gen/temporaless/v1/inspectionv1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestConsoleLabelsIncompletePendingEvidence(t *testing.T) {
	const expected = "pending state unavailable because run records exceeded the inspection limit"
	description := &inspectionv1.DescribeRunResponse{
		Workflow:   &temporalessv1.WorkflowRecord{Status: temporalessv1.WorkflowStatus_WORKFLOW_STATUS_IN_PROGRESS},
		Truncated:  true,
		ObservedAt: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
	}
	var hint, status string
	for _, field := range runSummaryObject(nil, description, displayZone{location: time.UTC}).GetProperties() {
		switch field.GetKey() {
		case "pending":
			hint = field.GetValue().GetStringValue()
		case "status":
			status = field.GetValue().GetStringValue()
		}
	}
	if hint != expected || status != "Running" {
		t.Fatalf("summary status %q, waiting on %q", status, hint)
	}
	rows := pendingTable(description, displayZone{location: time.UTC}).GetRows()
	if len(rows) != 1 || rows[0].GetFields()["detail"].GetStringValue() != expected {
		t.Fatalf("pending rows %v", rows)
	}
}
