package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

func TestLoadConfigSupportMode(t *testing.T) {
	noDirs := func(string) bool { return false }
	hasSupportLocal := func(p string) bool { return p == "./web/dist-support" }

	t.Run("requires controller url not coordinator url", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":        "support",
			"RETCON_COORDINATOR_URL": "http://localhost:8080",
			"RETCON_IAP_DISABLED":    "true",
		}), noDirs)
		if err == nil {
			t.Fatal("expected error when RETCON_CONTROLLER_URL is missing in support mode")
		}
	})

	t.Run("invalid app mode fails", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":        "admin",
			"RETCON_COORDINATOR_URL": "http://localhost:8080",
			"RETCON_IAP_DISABLED":    "true",
		}), noDirs)
		if err == nil {
			t.Fatal("expected error for invalid RETCON_APP_MODE")
		}
	})

	t.Run("defaults fail closed to staff and support-portal db", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":       "SUPPORT",
			"RETCON_CONTROLLER_URL": "https://ctrl.run.app///",
			"RETCON_IAP_AUDIENCE":   "/projects/1/locations/us/services/portal",
		}), noDirs)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.AppMode != AppModeSupport {
			t.Errorf("AppMode = %q, want support", cfg.AppMode)
		}
		if cfg.ControllerURL.String() != "https://ctrl.run.app" {
			t.Errorf("ControllerURL = %q, want https://ctrl.run.app", cfg.ControllerURL)
		}
		if cfg.CoordinatorURL != nil {
			t.Errorf("CoordinatorURL = %v, want nil in support mode", cfg.CoordinatorURL)
		}
		if cfg.CoordinatorAuth != CoordinatorAuthOIDC {
			t.Errorf("CoordinatorAuth = %q, want oidc for https controller", cfg.CoordinatorAuth)
		}
		if cfg.DevRole != "staff" {
			t.Errorf("DevRole = %q, want staff", cfg.DevRole)
		}
		if cfg.DatabaseID != "support-portal" {
			t.Errorf("DatabaseID = %q, want support-portal", cfg.DatabaseID)
		}
		if len(cfg.SupervisorUsers) != 0 {
			t.Errorf("SupervisorUsers = %v, want empty", cfg.SupervisorUsers)
		}
		if cfg.DashboardURL != nil {
			t.Errorf("DashboardURL = %v, want nil", cfg.DashboardURL)
		}
	})

	t.Run("parses supervisors, dashboard url, database id, and local support static dir", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":         "support",
			"RETCON_CONTROLLER_URL":   "http://localhost:8090",
			"RETCON_IAP_DISABLED":     "true",
			"RETCON_DEV_ROLE":         "supervisor",
			"RETCON_SUPERVISOR_USERS": " Lead@Example.TEST , , ops@example.test ",
			"RETCON_DASHBOARD_URL":    "https://dash.example.test/",
			"RETCON_DATABASE_ID":      "custom-portal",
		}), hasSupportLocal)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.StaticDir != "./web/dist-support" {
			t.Errorf("StaticDir = %q, want ./web/dist-support", cfg.StaticDir)
		}
		if cfg.DevRole != "supervisor" {
			t.Errorf("DevRole = %q, want supervisor", cfg.DevRole)
		}
		if cfg.DashboardURL == nil || cfg.DashboardURL.String() != "https://dash.example.test" {
			t.Errorf("DashboardURL = %v, want https://dash.example.test", cfg.DashboardURL)
		}
		if cfg.DatabaseID != "custom-portal" {
			t.Errorf("DatabaseID = %q, want custom-portal", cfg.DatabaseID)
		}
		if _, ok := cfg.SupervisorUsers["lead@example.test"]; !ok {
			t.Errorf("missing normalized lead@example.test in %v", cfg.SupervisorUsers)
		}
		if _, ok := cfg.SupervisorUsers["ops@example.test"]; !ok {
			t.Errorf("missing normalized ops@example.test in %v", cfg.SupervisorUsers)
		}
		if len(cfg.SupervisorUsers) != 2 {
			t.Errorf("len(SupervisorUsers) = %d, want 2", len(cfg.SupervisorUsers))
		}
	})

	t.Run("dev role supervisor rejected in IAP mode", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":       "support",
			"RETCON_CONTROLLER_URL": "https://ctrl.run.app",
			"RETCON_IAP_AUDIENCE":   "/projects/1/locations/us/services/portal",
			"RETCON_DEV_ROLE":       "supervisor",
		}), noDirs)
		if err == nil {
			t.Fatal("expected error when RETCON_DEV_ROLE=supervisor in IAP mode")
		}
	})

	t.Run("invalid dev role rejected", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":       "support",
			"RETCON_CONTROLLER_URL": "http://localhost:8090",
			"RETCON_IAP_DISABLED":   "true",
			"RETCON_DEV_ROLE":       "owner",
		}), noDirs)
		if err == nil {
			t.Fatal("expected error for invalid RETCON_DEV_ROLE")
		}
	})

	t.Run("invalid dashboard url rejected", func(t *testing.T) {
		for _, bad := range []string{"javascript:alert(1)", "ftp://example.test", "https://", "dash.example.test"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"RETCON_APP_MODE":       "support",
				"RETCON_CONTROLLER_URL": "http://localhost:8090",
				"RETCON_IAP_DISABLED":   "true",
				"RETCON_DASHBOARD_URL":  bad,
			}), noDirs)
			if err == nil {
				t.Errorf("expected error for RETCON_DASHBOARD_URL=%q", bad)
			}
		}
	})
}

type capturedUpstream struct {
	mu      sync.Mutex
	records []capturedRequest
}

type capturedRequest struct {
	Method  string
	Path    string
	RawPath string
	Query   string
	Header  http.Header
	Body    string
}

func (c *capturedUpstream) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.records)
}

func (c *capturedUpstream) last() capturedRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.records[len(c.records)-1]
}

func newTestSupportServer(t *testing.T, authMode AuthMode, devRole string, supervisors ...string) (http.Handler, *capturedUpstream) {
	t.Helper()
	cap := &capturedUpstream{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		cap.mu.Lock()
		cap.records = append(cap.records, capturedRequest{
			Method:  r.Method,
			Path:    r.URL.Path,
			RawPath: r.URL.RawPath,
			Query:   r.URL.RawQuery,
			Header:  r.Header.Clone(),
			Body:    string(body),
		})
		cap.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"proxied": true, "path": r.URL.Path})
	}))
	t.Cleanup(upstream.Close)

	supMap := make(map[string]struct{}, len(supervisors))
	for _, s := range supervisors {
		supMap[s] = struct{}{}
	}

	cfg := Config{
		AppMode:         AppModeSupport,
		ControllerURL:   mustURL(t, upstream.URL),
		StaticDir:       newStaticDir(t),
		AuthMode:        authMode,
		DevUser:         "staff@example.test",
		DevRole:         devRole,
		CoordinatorAuth: CoordinatorAuthOIDC,
		SupervisorUsers: supMap,
		DashboardURL:    mustURL(t, "https://retcon-ops.example.test"),
		DatabaseID:      "support-portal",
	}
	deps := ServerDeps{
		Logger: discardLogger(),
		IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
			switch jwt {
			case "tok-staff":
				return "accounts.google.com:agent.one@example.test", nil
			case "tok-supervisor":
				return "Lead.Ops@Example.TEST", nil
			default:
				return "", io.ErrUnexpectedEOF
			}
		}),
		TokenProvider: TokenProviderFunc(func(context.Context) (string, error) {
			return "oidc-server-token", nil
		}),
	}
	h, err := NewSupportServer(cfg, deps)
	if err != nil {
		t.Fatalf("NewSupportServer: %v", err)
	}
	return h, cap
}

func TestSupportServerHealthAndAuth(t *testing.T) {
	h, cap := newTestSupportServer(t, AuthModeIAP, "", "lead.ops@example.test")

	// /health bypasses IAP.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "https://portal.example.test/health", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", rec.Code)
	}
	assertSecurityHeaders(t, rec.Header())

	// /api/me requires IAP.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/api/me", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/me without IAP = %d, want 401", rec.Code)
	}

	// /api/me returns staff role by default (fail closed).
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/api/me", nil)
	req.Header.Set(iapJWTHeader, "tok-staff")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me staff = %d, want 200", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", cc)
	}
	var me map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["email"] != "agent.one@example.test" || me["role"] != "staff" || me["auth_mode"] != "iap" ||
		me["dashboard_url"] != "https://retcon-ops.example.test" || me["database_id"] != "support-portal" {
		t.Errorf("unexpected staff /api/me = %v", me)
	}

	// /api/me returns supervisor role (case-insensitive email match).
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/api/me", nil)
	req.Header.Set(iapJWTHeader, "tok-supervisor")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me supervisor = %d, want 200", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["role"] != "supervisor" {
		t.Errorf("supervisor /api/me role = %q, want supervisor", me["role"])
	}

	if cap.count() != 0 {
		t.Errorf("expected 0 upstream calls, got %d", cap.count())
	}
}

func TestSupportServerAllowlistAndHeaderStripping(t *testing.T) {
	h, cap := newTestSupportServer(t, AuthModeIAP, "", "lead.ops@example.test")

	staffRoutes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/desk/overview"},
		{http.MethodGet, "/api/desk/cases?queue=needs_me"},
		{http.MethodPost, "/api/desk/cases"},
		{http.MethodGet, "/api/desk/cases/tkt-101"},
		{http.MethodPost, "/api/desk/cases/tkt-101/take-over"},
		{http.MethodPost, "/api/desk/cases/tkt-101/release"},
		{http.MethodPost, "/api/desk/cases/tkt-101/notes"},
		{http.MethodPost, "/api/desk/cases/tkt-101/resolve"},
		{http.MethodGet, "/api/desk/agents"},
		{http.MethodGet, "/api/desk/activity?limit=50"},
		{http.MethodGet, "/api/desk/runs"},
		{http.MethodGet, "/api/desk/orders"},
	}

	for _, rt := range staffRoutes {
		var body io.Reader
		if rt.method == http.MethodPost {
			body = strings.NewReader(`{"ok":true}`)
		}
		req := httptest.NewRequest(rt.method, "https://portal.example.test"+rt.path, body)
		req.Host = "portal.example.test"
		req.Header.Set(iapJWTHeader, "tok-staff")
		req.Header.Set("Authorization", "Bearer client-spoof")
		req.Header.Set("X-Serverless-Authorization", "Bearer serverless-spoof")
		req.Header.Set("Cookie", "session=secret")
		req.Header.Set("X-Retcon-Portal-User", "spoof@example.test")
		req.Header.Set("X-Retcon-Portal-Role", "supervisor")
		req.Header.Set("X-Retcon-Portal-Extra", "injected")
		req.Header.Set("Idempotency-Key", "idem-123")
		if rt.method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json; charset=utf-8")
			req.Header.Set("Origin", "https://portal.example.test")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s status = %d body=%s, want 200", rt.method, rt.path, rec.Code, rec.Body.String())
		}
		last := cap.last()
		if got := last.Header.Get("Authorization"); got != "Bearer oidc-server-token" {
			t.Errorf("%s %s Authorization = %q, want oidc bearer", rt.method, rt.path, got)
		}
		if got := last.Header.Get("X-Serverless-Authorization"); got != "" {
			t.Errorf("%s %s leaked X-Serverless-Authorization=%q", rt.method, rt.path, got)
		}
		if got := last.Header.Get("Cookie"); got != "" {
			t.Errorf("%s %s leaked Cookie=%q", rt.method, rt.path, got)
		}
		if got := last.Header.Get("X-Goog-IAP-JWT-Assertion"); got != "" {
			t.Errorf("%s %s leaked IAP JWT", rt.method, rt.path)
		}
		if got := last.Header.Get("X-Retcon-Portal-User"); got != "agent.one@example.test" {
			t.Errorf("%s %s X-Retcon-Portal-User = %q, want agent.one@example.test", rt.method, rt.path, got)
		}
		if got := last.Header.Get("X-Retcon-Portal-Role"); got != "staff" {
			t.Errorf("%s %s X-Retcon-Portal-Role = %q, want staff", rt.method, rt.path, got)
		}
		if got := last.Header.Get("X-Retcon-Portal-Extra"); got != "" {
			t.Errorf("%s %s leaked X-Retcon-Portal-Extra=%q", rt.method, rt.path, got)
		}
		if got := last.Header.Get("Idempotency-Key"); got != "idem-123" {
			t.Errorf("%s %s Idempotency-Key = %q, want idem-123", rt.method, rt.path, got)
		}
	}

	// Removed receipts route must return 404 without forwarding upstream.
	before := cap.count()
	req := httptest.NewRequest(http.MethodGet, "https://portal.example.test/api/desk/receipts", nil)
	req.Host = "portal.example.test"
	req.Header.Set(iapJWTHeader, "tok-staff")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Errorf("GET /api/desk/receipts status = %d, want 404", rec.Code)
	}
	if cap.count() != before {
		t.Errorf("GET /api/desk/receipts unexpectedly forwarded to upstream")
	}
}

func TestSupportServerSupervisorRoutes(t *testing.T) {
	h, cap := newTestSupportServer(t, AuthModeIAP, "", "lead.ops@example.test")

	supervisorPaths := []string{
		"/api/desk/runs",
		"/api/desk/runs/run-1/stop",
		"/api/desk/runs/run-1/archive",
		"/api/desk/runs/run-1/human-overlap",
		"/api/desk/runs/run-1/release-paused",
	}

	for _, p := range supervisorPaths {
		// Staff receives 403 and upstream is never called.
		before := cap.count()
		req := httptest.NewRequest(http.MethodPost, "https://portal.example.test"+p, strings.NewReader(`{}`))
		req.Host = "portal.example.test"
		req.Header.Set(iapJWTHeader, "tok-staff")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "https://portal.example.test")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("staff POST %s = %d, want 403", p, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "supervisor role required") {
			t.Errorf("staff POST %s body = %s, want supervisor role required", p, rec.Body.String())
		}
		if cap.count() != before {
			t.Errorf("staff POST %s unexpectedly forwarded to upstream", p)
		}

		// Supervisor succeeds and receives stamped supervisor role.
		req = httptest.NewRequest(http.MethodPost, "https://portal.example.test"+p, strings.NewReader(`{}`))
		req.Host = "portal.example.test"
		req.Header.Set(iapJWTHeader, "tok-supervisor")
		req.Header.Set("X-Retcon-Portal-Request", "1")
		req.Header.Set("Origin", "https://portal.example.test")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("supervisor POST %s = %d body=%s, want 200", p, rec.Code, rec.Body.String())
		}
		if got := cap.last().Header.Get("X-Retcon-Portal-Role"); got != "supervisor" {
			t.Errorf("supervisor POST %s stamped role = %q, want supervisor", p, got)
		}
	}
}

func TestSupportServerUnknownRoutesTraversalAndCSRF(t *testing.T) {
	h, cap := newTestSupportServer(t, AuthModeDev, "supervisor")

	denied := []struct {
		method string
		target string
		raw    string
	}{
		{http.MethodGet, "/api", ""},
		{http.MethodGet, "/api/incidents", ""},
		{http.MethodPost, "/api/triggers", ""},
		{http.MethodGet, "/api/db/support-portal/incidents", ""},
		{http.MethodGet, "/api/desk/unknown", ""},
		{http.MethodGet, "/api/desk/cases/", ""},
		{http.MethodGet, "/api/desk/cases/a/b/c", ""},
		{http.MethodGet, "/api//desk/overview", "/api//desk/overview"},
		{http.MethodGet, "/api/desk/cases/t1/../overview", "/api/desk/cases/t1/../overview"},
		{http.MethodGet, "/api/desk/cases/t1/notes", "/api/desk/cases/t1%2Fnotes"},
		{http.MethodPost, "/internal/reconcile", ""},
		{http.MethodGet, "/api/health", ""},
	}

	for _, tc := range denied {
		req := httptest.NewRequest(tc.method, "https://portal.example.test/placeholder", strings.NewReader(`{}`))
		req.URL = &url.URL{Path: tc.target, RawPath: tc.raw}
		req.Host = "portal.example.test"
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %q (raw=%q) status = %d, want 404 or 405", tc.method, tc.target, tc.raw, rec.Code)
		}
		if strings.HasPrefix(tc.target, "/api") && tc.raw == "" && tc.target != "/api/desk/cases/t1/notes" && rec.Code != http.StatusNotFound {
			t.Errorf("%s %q status = %d, want 404", tc.method, tc.target, rec.Code)
		}
	}

	// Mismatched Origin on POST -> 403.
	req := httptest.NewRequest(http.MethodPost, "https://portal.example.test/api/desk/cases", strings.NewReader(`{}`))
	req.Host = "portal.example.test"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://evil.example.test")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("mismatched Origin status = %d, want 403", rec.Code)
	}

	// Null Origin on POST -> 403.
	req = httptest.NewRequest(http.MethodPost, "https://portal.example.test/api/desk/cases", strings.NewReader(`{}`))
	req.Host = "portal.example.test"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "null")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("null Origin status = %d, want 403", rec.Code)
	}

	// Missing Content-Type and X-Retcon-Portal-Request on POST -> 415.
	req = httptest.NewRequest(http.MethodPost, "https://portal.example.test/api/desk/cases", strings.NewReader(`plain`))
	req.Host = "portal.example.test"
	req.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Errorf("missing JSON/request header status = %d, want 415", rec.Code)
	}

	// Wrong method on allowlisted path -> 405.
	req = httptest.NewRequest(http.MethodDelete, "https://portal.example.test/api/desk/cases", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("DELETE /api/desk/cases status = %d, want 405", rec.Code)
	}

	if cap.count() != 0 {
		t.Errorf("expected 0 upstream calls for denied requests, got %d", cap.count())
	}

	// SPA fallback serves index.html with security headers.
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/cases/tkt-101", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("SPA fallback status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "<div id=root>") {
		t.Errorf("SPA fallback body = %q, want index.html", rec.Body.String())
	}
	assertSecurityHeaders(t, rec.Header())
}
