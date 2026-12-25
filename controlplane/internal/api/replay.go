package api

import (
	"errors"
	"io"
	"net/http"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/replay"
)

func init() {
	registerExtension(func(s *Server) {
		if s.Client() == nil {
			return
		}
		s.Mux().HandleFunc("POST /v1/incidents/{id}/replay", s.handleReplay)
	})
}

type replayRequest struct {
	IncludeRoot bool `json:"include_root"`
}

func (s *Server) handleReplay(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "incident id is required")
		return
	}

	var req replayRequest
	if r.Body != nil {
		if err := decodeJSON(r, &req); err != nil && !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	res, err := replay.Replay(r.Context(), s.Client(), id, req.IncludeRoot)
	if err != nil {
		switch {
		case errors.Is(err, replay.ErrInvalidInput):
			writeError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, replay.ErrNotFound):
			writeError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, replay.ErrNotResolved):
			writeError(w, http.StatusConflict, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, res)
}
