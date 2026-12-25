// Package api implements the Retcon coordinator HTTP JSON server.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
)

// ContainmentService is the containment subset of coordinator operations used
// by HTTP handlers and tests.
type ContainmentService interface {
	FlagAndContain(ctx context.Context, req contain.FlagRequest) (*contain.Incident, error)
	ContainIncident(ctx context.Context, incidentID string) (*contain.Incident, error)
	GetIncident(ctx context.Context, incidentID string) (*contain.Incident, error)
	ResumeAll(ctx context.Context, resolveFn func(ctx context.Context, incidentID string) error) (*contain.ResumeResult, error)
}

// ResumeResolverFunc resumes an incident in the RESOLVING phase.
type ResumeResolverFunc func(ctx context.Context, incidentID string) error

// ServerExtension attaches additional routes or hooks to a Server.
type ServerExtension func(s *Server)

var (
	extMu      sync.RWMutex
	extensions []ServerExtension
)

// registerExtension is called by init() in sibling files (resolve.go, replay.go)
// so their routes and ResumeResolver hook wire automatically into NewServer
// without editing server.go or cmd/coordinator/main.go.
func registerExtension(ext ServerExtension) {
	extMu.Lock()
	defer extMu.Unlock()
	extensions = append(extensions, ext)
}

// ServerOption configures a Server.
type ServerOption func(*Server)

// WithContainment overrides the ContainmentService (primarily for unit tests).
func WithContainment(svc ContainmentService) ServerOption {
	return func(s *Server) {
		s.containment = svc
	}
}

// WithResumeResolver sets the callback used by Resume for incidents in RESOLVING.
func WithResumeResolver(fn ResumeResolverFunc) ServerOption {
	return func(s *Server) {
		s.resumeResolver = fn
	}
}

// Server serves the Retcon coordinator HTTP JSON API.
type Server struct {
	mux            *http.ServeMux
	containment    ContainmentService
	resumeResolver ResumeResolverFunc
}

func newBaseServer(opts ...ServerOption) *Server {
	s := &Server{
		mux: http.NewServeMux(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.registerCoreRoutes()
	return s
}

func (s *Server) applyExtensions() {
	extMu.RLock()
	exts := append([]ServerExtension(nil), extensions...)
	extMu.RUnlock()
	for _, ext := range exts {
		ext(s)
	}
}

func (s *Server) registerCoreRoutes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /v1/incidents", s.handleCreateIncident)
	s.mux.HandleFunc("GET /v1/incidents/{id}", s.handleGetIncident)
	s.mux.HandleFunc("POST /v1/resume", s.handleResume)
}

// Mux returns the underlying ServeMux for sibling route registration.
func (s *Server) Mux() *http.ServeMux {
	return s.mux
}

// Containment returns the configured ContainmentService.
func (s *Server) Containment() ContainmentService {
	return s.containment
}

// SetResumeResolver registers the handler for resuming RESOLVING incidents.
func (s *Server) SetResumeResolver(fn ResumeResolverFunc) {
	s.resumeResolver = fn
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Resume resumes every incident in FLAGGED, CONTAINING, or RESOLVING.
func (s *Server) Resume(ctx context.Context) (*contain.ResumeResult, error) {
	if s.containment == nil {
		return nil, errors.New("api: containment service not configured")
	}
	return s.containment.ResumeAll(ctx, s.resumeResolver)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func decodeJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return errors.New("empty request body")
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return nil
}
