package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/escrow"
)

// ActionsService exposes listing and approval-gating operations on
// retcon.Actions for coordinator HTTP handlers and offline tests.
type ActionsService interface {
	ListActions(ctx context.Context, filter escrow.ActionFilter) (*escrow.ActionList, error)
	DecideApproval(ctx context.Context, actionID string, req escrow.ApprovalDecisionRequest) (*escrow.ActionRecord, error)
}

var _ ActionsService = (*escrow.ApprovalService)(nil)

func init() {
	registerExtension(func(s *Server) {
		if actionsRoutesRegistered(s.Mux()) {
			return
		}
		if s.Client() == nil {
			return
		}
		registerActionsRoutes(s.Mux(), escrow.NewApprovalService(s.Client()))
	})
}

// WithActions attaches a custom ActionsService (primarily for offline unit
// tests with a nil Spanner client).
func WithActions(svc ActionsService) ServerOption {
	return func(s *Server) {
		if svc == nil || actionsRoutesRegistered(s.Mux()) {
			return
		}
		registerActionsRoutes(s.Mux(), svc)
	}
}

func actionsRoutesRegistered(mux *http.ServeMux) bool {
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/v1/actions"},
	}
	_, pattern := mux.Handler(req)
	return pattern == "GET /v1/actions"
}

func registerActionsRoutes(mux *http.ServeMux, svc ActionsService) {
	h := &actionsHandler{svc: svc}
	mux.HandleFunc("GET /v1/actions", h.handleListActions)
	mux.HandleFunc("POST /v1/actions/{id}/approval", h.handleActionApproval)
}

type actionsHandler struct {
	svc ActionsService
}

func (h *actionsHandler) handleListActions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := escrow.ActionFilter{
		ApprovalStatus: strings.TrimSpace(q.Get("approval_status")),
		Status:         strings.TrimSpace(q.Get("status")),
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid limit %q: must be a positive integer", raw))
			return
		}
		filter.Limit = n
	}
	if raw := strings.TrimSpace(q.Get("offset")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid offset %q: must be a non-negative integer", raw))
			return
		}
		filter.Offset = n
	}
	if _, err := escrow.ValidateActionFilter(filter); err != nil {
		writeActionsError(w, err)
		return
	}

	res, err := h.svc.ListActions(r.Context(), filter)
	if err != nil {
		writeActionsError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *actionsHandler) handleActionApproval(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "action id is required")
		return
	}
	var req escrow.ApprovalDecisionRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	res, err := h.svc.DecideApproval(r.Context(), id, req)
	if err != nil {
		writeActionsError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func writeActionsError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, escrow.ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, escrow.ErrActionNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, escrow.ErrActionConflict):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
