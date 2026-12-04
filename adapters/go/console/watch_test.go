package console_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jim-technologies/temporaless/adapters/go/console"
	"github.com/jim-technologies/temporaless/adapters/go/console/internal/terminalv1"
)

func TestRunSummaryConnectStream(t *testing.T) {
	h := newHarness(t, true)
	token := h.signer.token(t, "ES256", claims(nil))
	tests := []struct {
		name       string
		token      string
		workflowID string
		runID      string
		status     int
		initial    []byte
	}{
		{"requires bearer", "", "pull:odds", "20260925T075000", http.StatusUnauthorized, nil},
		{"completed run", token, "pull:odds", "20260925T075000", http.StatusOK, []byte("Completed")},
		{"flushes before a live observation ends", token, "pull:weather", "20260925T080000", http.StatusOK, []byte("Running · retrying")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			payload := []byte(`{"sourceId":"temporaless.run.summary","params":{"store":"engine","namespace":"default","workflow_id":"` + test.workflowID + `","run_id":"` + test.runID + `"}}`)
			envelope := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(payload)))
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodPost,
				h.server.URL+terminalv1.TerminalService_Stream_FullMethodName, bytes.NewReader(append(envelope, payload...)))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/connect+json")
			if test.token != "" {
				request.Header.Set("Authorization", "Bearer "+test.token)
			}
			response, err := h.server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != test.status {
				t.Fatalf("HTTP status %d, want %d", response.StatusCode, test.status)
			}
			if test.initial == nil {
				return
			}
			var header [5]byte
			if _, err := io.ReadFull(response.Body, header[:]); err != nil {
				t.Fatal(err)
			}
			size := binary.BigEndian.Uint32(header[1:])
			if header[0] != 0 || size > 64<<10 {
				t.Fatalf("unexpected first envelope: %v", header)
			}
			message := make([]byte, size)
			if _, err := io.ReadFull(response.Body, message); err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(message, test.initial) {
				t.Fatalf("summary did not show %q: %s", test.initial, message)
			}
			if test.workflowID == "pull:odds" {
				if _, err := io.ReadFull(response.Body, header[:]); err != nil || header[0] != 2 {
					t.Fatalf("completed stream did not end: %v, %v", header, err)
				}
			}
		})
	}
}

func TestLoopbackProjectionRejectsRemoteBrowserOrigins(t *testing.T) {
	handler, err := console.Handler(console.HandlerOptions{
		API: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, ok := console.PrincipalFrom(r.Context()); !ok {
				t.Error("projection missed the loopback principal")
			}
			w.WriteHeader(http.StatusNoContent)
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, host, origin string
		want               int
	}{
		{"command line", "127.0.0.1:8080", "", http.StatusNoContent},
		{"local browser", "localhost:8080", "http://localhost:8080", http.StatusNoContent},
		{"IPv6 browser", "[::1]:8080", "http://[::1]:8080", http.StatusNoContent},
		{"external host", "example.com:8080", "http://example.com:8080", http.StatusForbidden},
		{"external origin", "localhost:8080", "https://example.com", http.StatusForbidden},
		{"unknown origin", "localhost:8080", "null", http.StatusForbidden},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/temporaless.v1.RunInspectionService/DescribeRun", nil)
			request.Host = test.host
			if test.origin != "" {
				request.Header.Set("Origin", test.origin)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.want {
				t.Fatalf("HTTP status = %d, want %d", response.Code, test.want)
			}
		})
	}
}

func TestMCPTransportPathDoesNotServeTheConsoleShell(t *testing.T) {
	h := newHarness(t, true)
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			request, err := http.NewRequest(method, h.server.URL+"/mcp", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Authorization", "Bearer "+h.signer.token(t, "ES256", claims(nil)))
			response, err := h.server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusMethodNotAllowed || response.Header.Get("Cache-Control") != "no-store" {
				t.Fatalf("status = %d, headers = %v", response.StatusCode, response.Header)
			}
		})
	}
}
