package api

import "net/http"

func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	res, err := s.Resume(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if len(res.Errors) > 0 {
		writeJSON(w, http.StatusInternalServerError, res)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
