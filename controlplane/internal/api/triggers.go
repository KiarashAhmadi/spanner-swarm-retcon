package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/guard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
)

// TriggerService handles POST /v1/triggers requests (M7.4).
type TriggerService interface {
	Trigger(ctx context.Context, req guard.TriggerRequest) (*guard.TriggerResponse, error)
}

var _ TriggerService = (*guard.TriggerService)(nil)

func init() {
	registerExtension(func(s *Server) {
		if triggerRoutesRegistered(s.Mux()) {
			return
		}
		if s.Client() == nil {
			return
		}
		var opts []guard.TriggerOption
		if notifier, err := guard.NewNotifierFromEnv(os.Getenv); err == nil && notifier != nil {
			opts = append(opts, guard.WithTriggerNotifier(notifier))
		}
		svc := guard.NewTriggerService(s.Client(), s.Containment(), opts...)
		registerTriggerRoutes(s.Mux(), svc)
	})
}

// WithTriggerService attaches a custom TriggerService (primarily for offline
// unit tests with a nil Spanner client). When supplied to NewServer, the
// extension skips registering the default Spanner-backed service.
func WithTriggerService(svc TriggerService) ServerOption {
	return func(s *Server) {
		if svc == nil || triggerRoutesRegistered(s.Mux()) {
			return
		}
		registerTriggerRoutes(s.Mux(), svc)
	}
}

func triggerRoutesRegistered(mux *http.ServeMux) bool {
	req := &http.Request{
		Method: http.MethodPost,
		URL:    &url.URL{Path: "/v1/triggers"},
	}
	_, pattern := mux.Handler(req)
	return pattern == "POST /v1/triggers"
}

func registerTriggerRoutes(mux *http.ServeMux, svc TriggerService) {
	h := &triggerHandler{svc: svc}
	mux.HandleFunc("POST /v1/triggers", h.handleTrigger)
}

type triggerHandler struct {
	svc TriggerService
}

func (h *triggerHandler) handleTrigger(w http.ResponseWriter, r *http.Request) {
	var req guard.TriggerRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp, err := h.svc.Trigger(r.Context(), req)
	if err != nil {
		writeTriggerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeTriggerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, guard.ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, guard.ErrStepNotFound), errors.Is(err, contain.ErrStepNotFound), errors.Is(err, lineage.ErrStepNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
