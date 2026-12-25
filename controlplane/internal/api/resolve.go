package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
)

func init() {
	registerExtension(func(s *Server) {
		if s.Client() == nil {
			return
		}
		s.Mux().HandleFunc("POST /v1/preview", s.handlePreview)
		s.Mux().HandleFunc("POST /v1/incidents/{id}/resolve", s.handleResolve)
		s.Mux().HandleFunc("GET /v1/incidents/{id}/reviews", s.handleListReviews)
		s.Mux().HandleFunc("POST /v1/incidents/{id}/reviews", s.handleResolveReview)
		if s.resumeResolver == nil {
			s.SetResumeResolver(func(ctx context.Context, incidentID string) error {
				_, err := resolve.Resolve(ctx, s.Client(), incidentID)
				return err
			})
		}
	})
}

type previewRequest struct {
	StepID string `json:"step_id"`
}

func (s *Server) handlePreview(w http.ResponseWriter, r *http.Request) {
	var req previewRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.StepID == "" {
		writeError(w, http.StatusBadRequest, "step_id is required")
		return
	}

	res, err := resolve.Preview(r.Context(), s.Client(), req.StepID)
	if err != nil {
		writeResolveError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleResolve(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "incident id is required")
		return
	}

	res, err := resolve.Resolve(r.Context(), s.Client(), id)
	if err != nil {
		writeResolveError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListReviews(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "incident id is required")
		return
	}

	items, err := resolve.ListReviews(r.Context(), s.Client(), id)
	if err != nil {
		writeResolveError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"incident_id": id,
		"reviews":     items,
	})
}

func (s *Server) handleResolveReview(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "incident id is required")
		return
	}

	var req resolve.ResolveReviewRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	res, err := resolve.ResolveReview(r.Context(), s.Client(), id, req)
	if err != nil {
		writeResolveError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func writeResolveError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, resolve.ErrInvalidInput), errors.Is(err, resolve.ErrInvalidChoice):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, resolve.ErrNotFound), errors.Is(err, lineage.ErrStepNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, resolve.ErrNotContained), errors.Is(err, resolve.ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
