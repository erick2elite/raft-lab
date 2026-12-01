package server

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"raft-lab/internal/cluster"
	"raft-lab/internal/raft"
)

// Server exposes the cluster HTTP control API, WebSocket event stream, and embedded UI.
type Server struct {
	cluster *cluster.Cluster
	mux     *http.ServeMux
}

// New constructs an HTTP handler wired to c and optional embedded web assets.
func New(c *cluster.Cluster, webFS fs.FS) *Server {
	s := &Server{
		cluster: c,
		mux:     http.NewServeMux(),
	}
	s.mux.HandleFunc("/api/command", s.handleCommand)
	s.mux.HandleFunc("/api/kill", s.handleKill)
	s.mux.HandleFunc("/api/restart", s.handleRestart)
	s.mux.HandleFunc("/api/pause", s.handlePause)
	s.mux.HandleFunc("/api/partition", s.handlePartition)
	s.mux.HandleFunc("/api/state", s.handleState)
	s.mux.HandleFunc("/ws", s.handleWS)

	if webFS != nil {
		s.mux.Handle("/", http.FileServer(http.FS(webFS)))
	}
	return s
}

// ServeHTTP delegates to the underlying HTTP mux.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleCommand(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req struct {
		Command string `json:"command"`
		Node    *int   `json:"node,omitempty"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.Command) == "" {
		writeError(w, http.StatusBadRequest, "command is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	var (
		res raft.SubmitResult
		err error
	)
	if req.Node != nil {
		res, err = s.cluster.SubmitTo(ctx, *req.Node, req.Command)
	} else {
		res, err = s.cluster.Submit(ctx, req.Command)
	}
	if err != nil {
		var nle *raft.NotLeaderError
		if errors.As(err, &nle) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":  "not_leader",
				"leader": nle.Leader,
			})
			return
		}
		if errors.Is(err, cluster.ErrUnknownNode) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if errors.Is(err, cluster.ErrNoLiveNodes) {
			writeError(w, http.StatusServiceUnavailable, "no_live_nodes")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleKill(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req struct {
		Node int `json:"node"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := s.cluster.Kill(req.Node); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleRestart(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req struct {
		Node int `json:"node"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := s.cluster.Restart(req.Node); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handlePause(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req struct {
		Node   int  `json:"node"`
		Paused bool `json:"paused"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := s.cluster.Pause(req.Node, req.Paused); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handlePartition(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req struct {
		Groups [][]int `json:"groups"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := s.cluster.Partition(req.Groups); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	writeJSON(w, http.StatusOK, s.cluster.State(ctx))
}

func requireMethod(w http.ResponseWriter, r *http.Request, want string) bool {
	if r.Method != want {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return false
	}
	return true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json: "+err.Error())
		return false
	}
	return true
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
