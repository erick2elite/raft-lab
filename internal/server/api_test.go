package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"raft-lab/internal/cluster"
	"raft-lab/internal/server"
)

func newTestServer(t *testing.T) (*server.Server, *cluster.Cluster) {
	t.Helper()
	c, err := cluster.New(cluster.Config{
		NodeCount:          3,
		DataDir:            t.TempDir(),
		TickInterval:       2 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 45 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("cluster.New: %v", err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("cluster.Start: %v", err)
	}
	t.Cleanup(c.Close)

	srv := server.New(c, nil)
	return srv, c
}

func doJSON(t *testing.T, h http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode request: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHTTPControlAndStateEndpoints(t *testing.T) {
	srv, _ := newTestServer(t)

	// Wait for initial leader via GET /api/state.
	var state cluster.ClusterState
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec := doJSON(t, srv, http.MethodGet, "/api/state", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/state status = %d, want 200", rec.Code)
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &state); err != nil {
			t.Fatalf("decode state: %v", err)
		}
		if state.Leader >= 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state.Leader < 0 {
		t.Fatalf("no leader elected within timeout")
	}

	// POST /api/command
	rec := doJSON(t, srv, http.MethodPost, "/api/command", map[string]string{"command": "SET x 42"})
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/command status = %d body=%s", rec.Code, rec.Body.String())
	}
	var cmdResp struct {
		Index  uint64 `json:"index"`
		Term   uint64 `json:"term"`
		Leader int    `json:"leader"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &cmdResp); err != nil {
		t.Fatalf("decode command response: %v", err)
	}
	if cmdResp.Index != 1 {
		t.Fatalf("command index = %d, want 1", cmdResp.Index)
	}

	// Targeting a follower returns 409 not_leader with leader hint.
	follower := (state.Leader + 1) % 3
	if rec := doJSON(t, srv, http.MethodPost, "/api/command", map[string]any{"command": "SET y 1", "node": follower}); rec.Code != http.StatusConflict {
		t.Fatalf("follower POST /api/command status = %d, want 409 body=%s", rec.Code, rec.Body.String())
	}

	// POST /api/kill -> /api/restart -> /api/pause -> /api/partition
	victim := (state.Leader + 1) % 3
	if rec := doJSON(t, srv, http.MethodPost, "/api/kill", map[string]int{"node": victim}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/kill status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := doJSON(t, srv, http.MethodPost, "/api/restart", map[string]int{"node": victim}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/restart status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := doJSON(t, srv, http.MethodPost, "/api/pause", map[string]any{"node": victim, "paused": true}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/pause status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := doJSON(t, srv, http.MethodPost, "/api/pause", map[string]any{"node": victim, "paused": false}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/pause(false) status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := doJSON(t, srv, http.MethodPost, "/api/partition", map[string]any{"groups": [][]int{{0}, {1, 2}}}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/partition status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := doJSON(t, srv, http.MethodPost, "/api/partition", map[string]any{"groups": [][]int{{0, 1, 2}}}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/partition heal status = %d body=%s", rec.Code, rec.Body.String())
	}

	// Invalid partition returns JSON 400.
	if rec := doJSON(t, srv, http.MethodPost, "/api/partition", map[string]any{"groups": [][]int{{0}}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid partition status = %d, want 400", rec.Code)
	}
	// Wrong HTTP method returns JSON 405.
	if rec := doJSON(t, srv, http.MethodGet, "/api/command", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/command status = %d, want 405", rec.Code)
	}
}
