package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
)

// DashboardService is the read-only dashboard query subset of coordinator
// operations used by HTTP handlers and offline unit tests.
type DashboardService interface {
	GetOverview(ctx context.Context) (*dashboard.Overview, error)
	ListIncidents(ctx context.Context, filter dashboard.IncidentFilter) (*dashboard.IncidentList, error)
	ListSteps(ctx context.Context, filter dashboard.StepFilter) (*dashboard.StepList, error)
	GetStep(ctx context.Context, stepID string) (*dashboard.StepDetail, error)
	GetLineage(ctx context.Context, stepID string, opts dashboard.LineageOptions) (*dashboard.LineageGraph, error)
	ListTables(ctx context.Context) (*dashboard.TableList, error)
	ListTableRows(ctx context.Context, tableName string, filter dashboard.TableRowFilter) (*dashboard.TableRowList, error)
	GetTableRowHistory(ctx context.Context, tableName, rowKey string) (*dashboard.RowHistory, error)
	GetTableRowDiff(ctx context.Context, tableName, rowKey string, commitTs time.Time) (*dashboard.RowDiff, error)
}

var _ DashboardService = (*dashboard.Service)(nil)

func init() {
	registerExtension(func(s *Server) {
		if dashboardRoutesRegistered(s.Mux()) {
			return
		}
		if s.Client() == nil {
			return
		}
		registerDashboardRoutes(s.Mux(), dashboard.NewService(s.Client()))
	})
}

// WithDashboard attaches a custom read-only DashboardService (primarily for
// offline unit tests with a nil Spanner client). When supplied to NewServer,
// the extension skips registering the default Spanner-backed service.
func WithDashboard(svc DashboardService) ServerOption {
	return func(s *Server) {
		if svc == nil || dashboardRoutesRegistered(s.Mux()) {
			return
		}
		registerDashboardRoutes(s.Mux(), svc)
	}
}

func dashboardRoutesRegistered(mux *http.ServeMux) bool {
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/v1/overview"},
	}
	_, pattern := mux.Handler(req)
	return pattern == "GET /v1/overview"
}

func registerDashboardRoutes(mux *http.ServeMux, svc DashboardService) {
	h := &dashboardHandler{svc: svc}
	mux.HandleFunc("GET /v1/overview", h.handleOverview)
	mux.HandleFunc("GET /v1/incidents", h.handleListIncidents)
	mux.HandleFunc("GET /v1/steps", h.handleListSteps)
	mux.HandleFunc("GET /v1/steps/{id}", h.handleGetStep)
	mux.HandleFunc("GET /v1/lineage/{step_id}", h.handleGetLineage)
	mux.HandleFunc("GET /v1/tables", h.handleListTables)
	mux.HandleFunc("GET /v1/tables/{table}/rows", h.handleListTableRows)
	mux.HandleFunc("GET /v1/tables/{table}/history", h.handleGetTableRowHistory)
	mux.HandleFunc("GET /v1/tables/{table}/diff", h.handleGetTableRowDiff)
}

type dashboardHandler struct {
	svc DashboardService
}

func (h *dashboardHandler) handleOverview(w http.ResponseWriter, r *http.Request) {
	res, err := h.svc.GetOverview(r.Context())
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleListIncidents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, err := parsePageQuery(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	phase := strings.TrimSpace(q.Get("phase"))
	if err := dashboard.ValidateIncidentPhase(phase); err != nil {
		writeDashboardError(w, err)
		return
	}
	res, err := h.svc.ListIncidents(r.Context(), dashboard.IncidentFilter{
		Phase: phase,
		Page:  page,
	})
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleListSteps(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, err := parsePageQuery(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	filter := dashboard.StepFilter{
		AgentID:    strings.TrimSpace(q.Get("agent_id")),
		RunID:      strings.TrimSpace(q.Get("run_id")),
		Kind:       strings.TrimSpace(q.Get("kind")),
		Status:     strings.TrimSpace(q.Get("status")),
		IncidentID: strings.TrimSpace(q.Get("incident_id")),
		Page:       page,
	}
	if err := dashboard.ValidateStepFilter(filter); err != nil {
		writeDashboardError(w, err)
		return
	}
	res, err := h.svc.ListSteps(r.Context(), filter)
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleGetStep(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "step id is required")
		return
	}
	res, err := h.svc.GetStep(r.Context(), id)
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleGetLineage(w http.ResponseWriter, r *http.Request) {
	stepID := r.PathValue("step_id")
	if stepID == "" {
		writeError(w, http.StatusBadRequest, "step_id is required")
		return
	}
	q := r.URL.Query()
	rawOpts := dashboard.LineageOptions{
		Direction: q.Get("direction"),
	}
	if raw := strings.TrimSpace(q.Get("max_depth")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid max_depth %q: must be an integer", raw))
			return
		}
		rawOpts.MaxDepth = n
		rawOpts.HasMaxDepth = true
	}
	if raw := strings.TrimSpace(q.Get("max_nodes")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid max_nodes %q: must be a positive integer", raw))
			return
		}
		rawOpts.MaxNodes = n
	}
	opts, err := dashboard.NormalizeLineageOptions(rawOpts)
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	res, err := h.svc.GetLineage(r.Context(), stepID, opts)
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleListTables(w http.ResponseWriter, r *http.Request) {
	res, err := h.svc.ListTables(r.Context())
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleListTableRows(w http.ResponseWriter, r *http.Request) {
	tableName := r.PathValue("table")
	if tableName == "" {
		writeError(w, http.StatusBadRequest, "table is required")
		return
	}
	q := r.URL.Query()
	page, err := parsePageQuery(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var quarantined *bool
	if raw := strings.TrimSpace(q.Get("quarantined")); raw != "" {
		b, err := parseBoolQuery(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid quarantined %q: must be true or false", raw))
			return
		}
		quarantined = &b
	}
	res, err := h.svc.ListTableRows(r.Context(), tableName, dashboard.TableRowFilter{
		PK:          q.Get("pk"),
		StepID:      strings.TrimSpace(q.Get("step_id")),
		Quarantined: quarantined,
		Page:        page,
	})
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleGetTableRowHistory(w http.ResponseWriter, r *http.Request) {
	tableName := r.PathValue("table")
	if tableName == "" {
		writeError(w, http.StatusBadRequest, "table is required")
		return
	}
	rowKey := r.URL.Query().Get("row_key")
	if rowKey == "" {
		writeError(w, http.StatusBadRequest, "row_key is required")
		return
	}
	res, err := h.svc.GetTableRowHistory(r.Context(), tableName, rowKey)
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *dashboardHandler) handleGetTableRowDiff(w http.ResponseWriter, r *http.Request) {
	tableName := r.PathValue("table")
	if tableName == "" {
		writeError(w, http.StatusBadRequest, "table is required")
		return
	}
	q := r.URL.Query()
	rowKey := q.Get("row_key")
	if rowKey == "" {
		writeError(w, http.StatusBadRequest, "row_key is required")
		return
	}
	commitTs, err := dashboard.ParseCommitTimestamp(q.Get("commit_ts"))
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	res, err := h.svc.GetTableRowDiff(r.Context(), tableName, rowKey, commitTs)
	if err != nil {
		writeDashboardError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func parsePageQuery(q url.Values) (dashboard.Page, error) {
	var p dashboard.Page
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return dashboard.Page{}, fmt.Errorf("invalid limit %q: must be a positive integer", raw)
		}
		p.Limit = n
	}
	if raw := strings.TrimSpace(q.Get("offset")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return dashboard.Page{}, fmt.Errorf("invalid offset %q: must be a non-negative integer", raw)
		}
		p.Offset = n
	}
	return dashboard.NormalizePage(p)
}

func parseBoolQuery(raw string) (bool, error) {
	switch strings.ToLower(raw) {
	case "true", "1":
		return true, nil
	case "false", "0":
		return false, nil
	default:
		return false, fmt.Errorf("invalid bool %q", raw)
	}
}

func writeDashboardError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, dashboard.ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, dashboard.ErrStepNotFound), errors.Is(err, dashboard.ErrTableNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
