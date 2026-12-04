package console_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jim-technologies/temporaless/adapters/go/console/internal/terminalv1"
)

func TestRunSummaryMCPOverSSE(t *testing.T) {
	h := newHarness(t, true)
	token := h.signer.token(t, "ES256", claims(nil))
	tool := strings.Replace(strings.TrimPrefix(terminalv1.TerminalService_Stream_FullMethodName, "/"), "/", ".", 1)
	tests := []struct {
		name, version, workflowID, runID string
		completed                        bool
	}{
		{"negotiated protocol", "2025-11-25", "pull:odds", "20260925T075000", true},
		{"stateless protocol", "2026-07-28", "pull:odds", "20260925T075000", true},
		{"progress before a live observation ends", "2026-07-28", "pull:weather", "20260925T080000", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metadata := map[string]any{"progressToken": "run-watch"}
			if test.version == "2026-07-28" {
				metadata["io.modelcontextprotocol/protocolVersion"] = test.version
				metadata["io.modelcontextprotocol/clientCapabilities"] = map[string]any{}
			}
			body, err := json.Marshal(map[string]any{
				"jsonrpc": "2.0", "id": "watch", "method": "tools/call",
				"params": map[string]any{
					"name": tool, "_meta": metadata,
					"arguments": map[string]any{
						"sourceId": "temporaless.run.summary",
						"params": map[string]string{
							"store": "engine", "namespace": "default", "workflow_id": test.workflowID, "run_id": test.runID,
						},
					},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, h.server.URL+"/mcp", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Authorization", "Bearer "+token)
			request.Header.Set("Accept", "application/json, text/event-stream")
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("MCP-Protocol-Version", test.version)
			if test.version == "2026-07-28" {
				request.Header.Set("Mcp-Method", "tools/call")
				request.Header.Set("Mcp-Name", tool)
			}
			response, err := h.server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
				t.Fatalf("expected SSE, got HTTP %d %s", response.StatusCode, response.Header.Get("Content-Type"))
			}
			scanner := bufio.NewScanner(response.Body)
			sawProgress := false
			for scanner.Scan() {
				data, ok := strings.CutPrefix(scanner.Text(), "data: ")
				if !ok {
					continue
				}
				var event struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Result json.RawMessage `json:"result"`
					Params struct {
						ProgressToken string `json:"progressToken"`
					} `json:"params"`
				}
				if err := json.Unmarshal([]byte(data), &event); err != nil {
					t.Fatal(err)
				}
				if event.Method == "notifications/progress" && event.Params.ProgressToken == "run-watch" {
					if !test.completed {
						return
					}
					sawProgress = true
					continue
				}
				if !sawProgress || event.ID != "watch" || !bytes.Contains(event.Result, []byte("Completed")) {
					t.Fatalf("unexpected event: %s", data)
				}
				return
			}
			t.Fatalf("missing SSE response: %v", scanner.Err())
		})
	}
}
