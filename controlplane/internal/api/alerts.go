package api

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
)

// AlertsService lists alerts from retcon.Alerts (GET /v1/alerts).
type AlertsService interface {
	ListAlerts(ctx context.Context, filter dashboard.AlertFilter) (*dashboard.AlertList, error)
}

var _ AlertsService = (*dashboard.Service)(nil)

func init() {
	registerExtension(func(s *Server) {
		if alertsRouteRegistered(s.Mux()) {
			return
		}
		if s.Client() == nil {
			return
		}
		registerAlertsRoute(s.Mux(), dashboard.NewService(s.Client()))
	})
}

// WithAlerts attaches a custom AlertsService (primarily for offline unit tests).
func WithAlerts(svc AlertsService) ServerOption {
	return func(s *Server) {
		if svc == nil || alertsRouteRegistered(s.Mux()) {
			return
		}
		registerAlertsRoute(s.Mux(), svc)
	}
}

func alertsRouteRegistered(mux *http.ServeMux) bool {
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/v1/alerts"},
	}
	_, pattern := mux.Handler(req)
	return pattern == "GET /v1/alerts"
}

func registerAlertsRoute(mux *http.ServeMux, svc AlertsService) {
	h := &alertsHandler{svc: svc}
	mux.HandleFunc("GET /v1/alerts", h.handleListAlerts)
}

type alertsHandler struct {
	svc AlertsService
}

func (h *alertsHandler) handleListAlerts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, err := parsePageQuery(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	kind := strings.TrimSpace(q.Get("kind"))
	if err := dashboard.ValidateAlertKind(kind); err != nil {
		writeDashboardError(w, err)
		return
	}
	res, err := h.svc.ListAlerts(r.Context(), dashboard.AlertFilter{
		Kind: kind,
		Page: page,
	})
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
