// Package api exposes the sandbox manager over HTTP. Command output is
// streamed as server-sent events.
package api

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/kokinedo/burrow/internal/proto"
	"github.com/kokinedo/burrow/internal/sandbox"
)

// Server is the HTTP front end.
type Server struct {
	M *sandbox.Manager
	// Token, when set, is required as "Authorization: Bearer <token>".
	Token string
}

// Handler returns the route table.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]bool{"ok": true}) })
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.M.Stats()) })
	mux.HandleFunc("POST /v1/sandboxes", s.create)
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.M.List()) })
	mux.HandleFunc("GET /v1/sandboxes/{id}", s.get)
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", s.destroy)
	mux.HandleFunc("GET /v1/sandboxes/{id}/stats", s.machineStats)
	mux.HandleFunc("POST /v1/sandboxes/{id}/exec", s.exec)
	mux.HandleFunc("POST /v1/sandboxes/{id}/run", s.run)
	mux.HandleFunc("PUT /v1/sandboxes/{id}/files", s.putFile)
	mux.HandleFunc("GET /v1/sandboxes/{id}/files", s.getFile)
	mux.HandleFunc("POST /v1/sandboxes/{id}/snapshot", s.snapshot)
	mux.HandleFunc("POST /v1/sandboxes/{id}/fork", s.fork)
	mux.HandleFunc("GET /v1/snapshots", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.M.Snapshots()) })
	mux.HandleFunc("DELETE /v1/snapshots/{id}", s.deleteSnapshot)
	return s.auth(mux)
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Token != "" && r.URL.Path != "/healthz" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) != 1 {
				writeErr(w, http.StatusUnauthorized, errors.New("missing or invalid bearer token"))
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func status(err error) int {
	switch {
	case errors.Is(err, sandbox.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, sandbox.ErrCapacity):
		return http.StatusTooManyRequests
	case errors.Is(err, sandbox.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, sandbox.ErrNotReady):
		return http.StatusConflict
	case errors.Is(err, sandbox.ErrClosed):
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

func fail(w http.ResponseWriter, err error) { writeErr(w, status(err), err) }

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("bad request body: %w", err))
		return false
	}
	return true
}

// CreateRequest is the body of POST /v1/sandboxes.
type CreateRequest struct {
	Snapshot string `json:"snapshot,omitempty"`
	Cold     bool   `json:"cold,omitempty"`
	VCPUs    int    `json:"vcpus,omitempty"`
	MemMiB   int    `json:"mem_mib,omitempty"`
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var req CreateRequest
	if !decode(w, r, &req) {
		return
	}
	info, err := s.M.Create(r.Context(), sandbox.CreateOptions{Snapshot: req.Snapshot, Cold: req.Cold, VCPUs: req.VCPUs, MemMiB: req.MemMiB})
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, info)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	info, err := s.M.Get(r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, info)
}

func (s *Server) destroy(w http.ResponseWriter, r *http.Request) {
	if err := s.M.Destroy(r.PathValue("id")); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) machineStats(w http.ResponseWriter, r *http.Request) {
	st, err := s.M.MachineStats(r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, st)
}

// ExecRequest is the body of POST /v1/sandboxes/{id}/exec.
type ExecRequest struct {
	Argv      []string `json:"argv"`
	Env       []string `json:"env,omitempty"`
	Cwd       string   `json:"cwd,omitempty"`
	Stdin     string   `json:"stdin,omitempty"`
	TimeoutMs int64    `json:"timeout_ms,omitempty"`
}

// RunRequest is the body of POST /v1/sandboxes/{id}/run.
type RunRequest struct {
	Code      string `json:"code"`
	TimeoutMs int64  `json:"timeout_ms,omitempty"`
}

// OutputEvent is the data of a stdout or stderr event. Text carries valid
// UTF-8; anything else is sent base64-encoded in B64.
type OutputEvent struct {
	Text string `json:"text,omitempty"`
	B64  string `json:"b64,omitempty"`
}

// sse writes server-sent events and flushes after each one.
type sse struct {
	mu sync.Mutex
	w  http.ResponseWriter
	f  http.Flusher
}

func newSSE(w http.ResponseWriter) *sse {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(200)
	f, _ := w.(http.Flusher)
	if f != nil {
		f.Flush()
	}
	return &sse{w: w, f: f}
}

func (s *sse) send(event string, v any) {
	b, _ := json.Marshal(v)
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", event, b)
	if s.f != nil {
		s.f.Flush()
	}
}

func (s *sse) sink() sandbox.Sink {
	return func(stream string, data []byte) {
		if utf8.Valid(data) {
			s.send(stream, OutputEvent{Text: string(data)})
		} else {
			s.send(stream, OutputEvent{B64: base64.StdEncoding.EncodeToString(data)})
		}
	}
}

func (s *sse) finish(st proto.ExitStatus, err error) {
	if err != nil {
		s.send("error", map[string]string{"error": err.Error()})
		return
	}
	s.send("exit", st)
}

func (s *Server) exec(w http.ResponseWriter, r *http.Request) {
	var req ExecRequest
	if !decode(w, r, &req) {
		return
	}
	id := r.PathValue("id")
	if _, err := s.M.Get(id); err != nil {
		fail(w, err)
		return
	}
	if len(req.Argv) == 0 {
		writeErr(w, http.StatusBadRequest, errors.New("argv is required"))
		return
	}
	// From here on the status line is sent; failures travel as events.
	// The request context is cancelled when the client disconnects, which
	// cancels the exec and kills the process tree in the guest.
	stream := newSSE(w)
	st, err := s.M.Exec(r.Context(), id, sandbox.ExecOptions{
		Argv: req.Argv, Env: req.Env, Cwd: req.Cwd, Stdin: []byte(req.Stdin),
		Timeout: time.Duration(req.TimeoutMs) * time.Millisecond,
	}, stream.sink())
	stream.finish(st, err)
}

func (s *Server) run(w http.ResponseWriter, r *http.Request) {
	var req RunRequest
	if !decode(w, r, &req) {
		return
	}
	id := r.PathValue("id")
	if _, err := s.M.Get(id); err != nil {
		fail(w, err)
		return
	}
	stream := newSSE(w)
	st, err := s.M.Run(r.Context(), id, req.Code, time.Duration(req.TimeoutMs)*time.Millisecond, stream.sink())
	stream.finish(st, err)
}

func (s *Server) putFile(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		writeErr(w, http.StatusRequestEntityTooLarge, err)
		return
	}
	if err := s.M.WriteFile(r.Context(), r.PathValue("id"), r.URL.Query().Get("path"), data, 0o644); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, map[string]int{"size": len(data)})
}

func (s *Server) getFile(w http.ResponseWriter, r *http.Request) {
	data, err := s.M.ReadFile(r.Context(), r.PathValue("id"), r.URL.Query().Get("path"), 64<<20)
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(data)
}

func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	info, err := s.M.Snapshot(r.Context(), r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, info)
}

// ForkRequest is the body of POST /v1/sandboxes/{id}/fork.
type ForkRequest struct {
	Count int `json:"count"`
}

func (s *Server) fork(w http.ResponseWriter, r *http.Request) {
	req := ForkRequest{Count: 1}
	if !decode(w, r, &req) {
		return
	}
	res, err := s.M.Fork(r.Context(), r.PathValue("id"), req.Count)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) deleteSnapshot(w http.ResponseWriter, r *http.Request) {
	if err := s.M.DeleteSnapshot(r.PathValue("id")); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
