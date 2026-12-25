package api

import (
	"errors"
	"net/http"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
)

type createIncidentRequest struct {
	StepID    string `json:"step_id"`
	Reason    string `json:"reason"`
	FlaggedBy string `json:"flagged_by"`
}

func (s *Server) handleCreateIncident(w http.ResponseWriter, r *http.Request) {
	if s.containment == nil {
		writeError(w, http.StatusServiceUnavailable, "containment service not configured")
		return
	}

	var req createIncidentRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.StepID == "" {
		writeError(w, http.StatusBadRequest, "step_id is required")
		return
	}
	if req.FlaggedBy == "" {
		writeError(w, http.StatusBadRequest, "flagged_by is required")
		return
	}

	inc, err := s.containment.FlagAndContain(r.Context(), contain.FlagRequest{
		StepID:    req.StepID,
		Reason:    req.Reason,
		FlaggedBy: req.FlaggedBy,
	})
	if err != nil {
		if errors.Is(err, contain.ErrStepNotFound) || errors.Is(err, lineage.ErrStepNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, inc)
}

func (s *Server) handleGetIncident(w http.ResponseWriter, r *http.Request) {
	if s.containment == nil {
		writeError(w, http.StatusServiceUnavailable, "containment service not configured")
		return
	}

	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "incident id is required")
		return
	}

	inc, err := s.containment.GetIncident(r.Context(), id)
	if err != nil {
		if errors.Is(err, contain.ErrIncidentNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, inc)
}
