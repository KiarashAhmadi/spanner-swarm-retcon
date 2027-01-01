package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials/idtoken"
)

func mapEnv(m map[string]string) func(string) string {
	return func(k string) string {
		return m[k]
	}
}

func discardLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url %q: %v", raw, err)
	}
	return u
}

func newStaticDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<!doctype html><div id=root></div>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "assets", "app-123.js"), []byte("console.log('ok');"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "favicon.svg"), []byte("<svg/>"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func assertSecurityHeaders(t *testing.T, h http.Header) {
	t.Helper()
	checks := map[string]string{
		"X-Content-Type-Options": "nosniff",
		"Referrer-Policy":        "strict-origin-when-cross-origin",
		"X-Frame-Options":        "DENY",
	}
	for k, want := range checks {
		vals := h.Values(k)
		if len(vals) != 1 || vals[0] != want {
			t.Errorf("header %s = %v, want [%q]", k, vals, want)
		}
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type stubAuthTokenProvider struct {
	tok *auth.Token
	err error
}

func (s stubAuthTokenProvider) Token(context.Context) (*auth.Token, error) {
	return s.tok, s.err
}

func TestLoadConfig(t *testing.T) {
	noDirs := func(string) bool { return false }
	hasLocal := func(p string) bool { return p == "./web/dist" }

	t.Run("requires controller url not coordinator url", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_COORDINATOR_URL": "http://localhost:8080",
			"RETCON_IAP_DISABLED":    "true",
		}), noDirs)
		if err == nil {
			t.Fatal("expected error when RETCON_CONTROLLER_URL is missing")
		}
	})

	t.Run("invalid controller url fails", func(t *testing.T) {
		for _, bad := range []string{"localhost:8090", "ftp://example.com", "https://", "://bad"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"RETCON_CONTROLLER_URL": bad,
				"RETCON_IAP_DISABLED":   "true",
			}), noDirs)
			if err == nil {
				t.Errorf("expected error for RETCON_CONTROLLER_URL=%q", bad)
			}
		}
	})

	t.Run("fail closed without IAP audience or explicit disable", func(t *testing.T) {
		for _, disabled := range []string{"", "false", "1", "TRUE", "yes"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"RETCON_CONTROLLER_URL": "http://localhost:8090",
				"RETCON_IAP_DISABLED":   disabled,
			}), noDirs)
			if err == nil {
				t.Errorf("expected fail-closed error for RETCON_IAP_DISABLED=%q", disabled)
			}
		}
	})

	t.Run("defaults fail closed to staff and support-portal db", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_CONTROLLER_URL": "https://ctrl.run.app///",
			"RETCON_IAP_AUDIENCE":   "/projects/1/locations/us/services/portal",
		}), noDirs)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Port != "8082" {
			t.Errorf("Port = %q, want 8082", cfg.Port)
		}
		if cfg.ControllerURL.String() != "https://ctrl.run.app" {
			t.Errorf("ControllerURL = %q, want https://ctrl.run.app", cfg.ControllerURL)
		}
		if cfg.StaticDir != "/srv/web" {
			t.Errorf("StaticDir = %q, want /srv/web", cfg.StaticDir)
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

	t.Run("dev mode defaults and local static dir", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_CONTROLLER_URL":   "http://localhost:8090",
			"RETCON_IAP_DISABLED":     "true",
			"RETCON_DEV_ROLE":         "supervisor",
			"RETCON_SUPERVISOR_USERS": " Lead@Example.TEST , , ops@example.test ",
			"RETCON_DASHBOARD_URL":    "https://dash.example.test/",
			"RETCON_DATABASE_ID":      "custom-portal",
		}), hasLocal)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.StaticDir != "./web/dist" {
			t.Errorf("StaticDir = %q, want ./web/dist", cfg.StaticDir)
		}
		if cfg.AuthMode != AuthModeDev || cfg.DevUser != "dev@localhost" {
			t.Errorf("AuthMode=%q DevUser=%q, want dev / dev@localhost", cfg.AuthMode, cfg.DevUser)
		}
		if cfg.CoordinatorAuth != CoordinatorAuthNone {
			t.Errorf("CoordinatorAuth = %q, want none", cfg.CoordinatorAuth)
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

	t.Run("explicit static dir and IAP precedence over IAP_DISABLED", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"PORT":                  "8080",
			"RETCON_CONTROLLER_URL": "https://ctrl.run.app/",
			"RETCON_IAP_AUDIENCE":   "/projects/123/locations/us/services/portal",
			"RETCON_IAP_DISABLED":   "true",
			"RETCON_STATIC_DIR":     "/custom/web",
		}), hasLocal)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Port != "8080" {
			t.Errorf("Port = %q, want 8080", cfg.Port)
		}
		if cfg.AuthMode != AuthModeIAP {
			t.Errorf("AuthMode = %q, want iap", cfg.AuthMode)
		}
		if cfg.StaticDir != "/custom/web" {
			t.Errorf("StaticDir = %q, want /custom/web", cfg.StaticDir)
		}
	})

	t.Run("upstream auth modes", func(t *testing.T) {
		cases := []struct {
			name string
			env  map[string]string
			want CoordinatorAuthMode
			err  bool
		}{
			{
				name: "auto with K_SERVICE on http uses oidc",
				env:  map[string]string{"RETCON_CONTROLLER_URL": "http://localhost:8090", "K_SERVICE": "portal-web"},
				want: CoordinatorAuthOIDC,
			},
			{
				name: "explicit oidc on http",
				env:  map[string]string{"RETCON_CONTROLLER_URL": "http://localhost:8090", "RETCON_COORDINATOR_AUTH": "oidc"},
				want: CoordinatorAuthOIDC,
			},
			{
				name: "explicit none on https with K_SERVICE",
				env:  map[string]string{"RETCON_CONTROLLER_URL": "https://ctrl.run.app", "K_SERVICE": "svc", "RETCON_COORDINATOR_AUTH": "NONE"},
				want: CoordinatorAuthNone,
			},
			{
				name: "invalid mode",
				env:  map[string]string{"RETCON_CONTROLLER_URL": "http://localhost:8090", "RETCON_COORDINATOR_AUTH": "mtls"},
				err:  true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tc.env["RETCON_IAP_DISABLED"] = "true"
				cfg, err := LoadConfig(mapEnv(tc.env), noDirs)
				if tc.err {
					if err == nil {
						t.Fatal("expected error")
					}
					return
				}
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if cfg.CoordinatorAuth != tc.want {
					t.Errorf("CoordinatorAuth = %q, want %q", cfg.CoordinatorAuth, tc.want)
				}
			})
		}
	})

	t.Run("dev role supervisor rejected in IAP mode", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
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
				"RETCON_CONTROLLER_URL": "http://localhost:8090",
				"RETCON_IAP_DISABLED":   "true",
				"RETCON_DASHBOARD_URL":  bad,
			}), noDirs)
			if err == nil {
				t.Errorf("expected error for RETCON_DASHBOARD_URL=%q", bad)
			}
		}
	})

	t.Run("invalid port fails", func(t *testing.T) {
		for _, bad := range []string{"0", "-1", "65536", "abc"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"PORT":                  bad,
				"RETCON_CONTROLLER_URL": "http://localhost:8090",
				"RETCON_IAP_DISABLED":   "true",
			}), noDirs)
			if err == nil {
				t.Errorf("expected error for PORT=%q", bad)
			}
		}
	})
}

func TestNewServerValidation(t *testing.T) {
	ctrl := mustURL(t, "http://localhost:8090")
	noopValidator := IAPValidatorFunc(func(context.Context, string) (string, error) {
		return "user@example.test", nil
	})
	if _, err := NewServer(Config{}, ServerDeps{}); err == nil {
		t.Error("expected error for nil ControllerURL")
	}
	if _, err := NewServer(Config{ControllerURL: ctrl, AuthMode: AuthModeIAP}, ServerDeps{}); err == nil {
		t.Error("expected error for missing IAPValidator")
	}
	if _, err := NewServer(Config{ControllerURL: ctrl, AuthMode: "other"}, ServerDeps{}); err == nil {
		t.Error("expected error for unsupported AuthMode")
	}
	if _, err := NewServer(Config{ControllerURL: ctrl, AuthMode: AuthModeDev}, ServerDeps{}); err == nil {
		t.Error("expected error for empty DevUser")
	}
	if _, err := NewServer(Config{ControllerURL: ctrl, AuthMode: AuthModeDev, DevUser: "dev@localhost", DevRole: "admin"}, ServerDeps{}); err == nil {
		t.Error("expected error for invalid DevRole")
	}
	if _, err := NewServer(Config{ControllerURL: ctrl, AuthMode: AuthModeIAP, DevRole: "supervisor"}, ServerDeps{IAPValidator: noopValidator}); err == nil {
		t.Error("expected error for supervisor DevRole in IAP mode")
	}
	if _, err := NewServer(Config{ControllerURL: ctrl, AuthMode: AuthModeDev, DevUser: "dev@localhost", CoordinatorAuth: CoordinatorAuthOIDC}, ServerDeps{}); err == nil {
		t.Error("expected error for missing TokenProvider")
	}
}

func signES256JWT(t *testing.T, key *ecdsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	headerBytes, err := json.Marshal(map[string]string{
		"alg": "ES256",
		"typ": "JWT",
		"kid": kid,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimsBytes, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(headerBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	digest := sha256.Sum256([]byte(signingInput))
	r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

// TestI13_GoogleIAPValidatorES256 verifies Cloud IAP ES256 JWT validation and
// claim enforcement at the portal boundary (I13).
func TestI13_GoogleIAPValidatorES256(t *testing.T) {
	if _, err := NewIAPValidator("  ", nil); err == nil {
		t.Fatal("expected error for empty audience")
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	xBytes := make([]byte, 32)
	yBytes := make([]byte, 32)
	key.X.FillBytes(xBytes)
	key.Y.FillBytes(yBytes)

	jwks := map[string]any{
		"keys": []map[string]string{
			{
				"kty": "EC",
				"alg": "ES256",
				"crv": "P-256",
				"use": "sig",
				"kid": "test-kid",
				"x":   base64.RawURLEncoding.EncodeToString(xBytes),
				"y":   base64.RawURLEncoding.EncodeToString(yBytes),
			},
		},
	}
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "public, max-age=300")
		_ = json.NewEncoder(w).Encode(jwks)
	}))
	defer jwksSrv.Close()

	var rs256Fetches atomic.Int32
	rs256Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rs256Fetches.Add(1)
		http.Error(w, "unexpected RS256 cert fetch", http.StatusInternalServerError)
	}))
	defer rs256Srv.Close()

	const aud = "/projects/12345/locations/europe-west1/services/portal-web"
	v, err := NewIAPValidator(aud, &idtoken.ValidatorOptions{
		Client:        jwksSrv.Client(),
		ES256CertsURL: jwksSrv.URL,
		RS256CertsURL: rs256Srv.URL,
	})
	if err != nil {
		t.Fatalf("NewIAPValidator: %v", err)
	}

	now := time.Now().Unix()

	t.Run("valid token strips accounts.google.com prefix", func(t *testing.T) {
		tok := signES256JWT(t, key, "test-kid", map[string]any{
			"iss":   iapIssuer,
			"aud":   aud,
			"iat":   now - 10,
			"exp":   now + 300,
			"email": "accounts.google.com:agent@example.test",
		})
		email, err := v.Validate(context.Background(), tok)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if email != "agent@example.test" {
			t.Errorf("email = %q, want agent@example.test", email)
		}
	})

	t.Run("valid token without prefix", func(t *testing.T) {
		tok := signES256JWT(t, key, "test-kid", map[string]any{
			"iss":   iapIssuer,
			"aud":   aud,
			"iat":   now - 10,
			"exp":   now + 300,
			"email": "agent@example.test",
		})
		email, err := v.Validate(context.Background(), tok)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if email != "agent@example.test" {
			t.Errorf("email = %q, want agent@example.test", email)
		}
	})

	t.Run("rejects invalid claims", func(t *testing.T) {
		badCases := []struct {
			name   string
			claims map[string]any
		}{
			{"wrong aud", map[string]any{"iss": iapIssuer, "aud": "/projects/999/other", "exp": now + 300, "email": "a@b.test"}},
			{"wrong iss", map[string]any{"iss": "https://accounts.google.com", "aud": aud, "exp": now + 300, "email": "a@b.test"}},
			{"expired", map[string]any{"iss": iapIssuer, "aud": aud, "exp": now - 60, "email": "a@b.test"}},
			{"missing email", map[string]any{"iss": iapIssuer, "aud": aud, "exp": now + 300}},
			{"empty email", map[string]any{"iss": iapIssuer, "aud": aud, "exp": now + 300, "email": "  "}},
			{"prefix only", map[string]any{"iss": iapIssuer, "aud": aud, "exp": now + 300, "email": "accounts.google.com:"}},
			{"non-string email", map[string]any{"iss": iapIssuer, "aud": aud, "exp": now + 300, "email": 42}},
		}
		for _, tc := range badCases {
			tok := signES256JWT(t, key, "test-kid", tc.claims)
			if _, err := v.Validate(context.Background(), tok); err == nil {
				t.Errorf("%s: expected error", tc.name)
			}
		}
	})

	t.Run("rejects non-ES256 algorithms without fetching RS256 certs", func(t *testing.T) {
		payloadSeg := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://cloud.google.com/iap","aud":"` + aud + `","exp":9999999999,"email":"a@b.test"}`))
		sigSeg := base64.RawURLEncoding.EncodeToString([]byte("sig"))
		for _, rawHdr := range []string{
			`{"alg":"RS256","typ":"JWT","kid":"k1"}`,
			`{"alg":"none","typ":"JWT"}`,
			`{"alg":"HS256","typ":"JWT"}`,
			`{"typ":"JWT"}`,
			`null`,
		} {
			hdrSeg := base64.RawURLEncoding.EncodeToString([]byte(rawHdr))
			tok := hdrSeg + "." + payloadSeg + "." + sigSeg
			if _, err := v.Validate(context.Background(), tok); err == nil {
				t.Errorf("header %s: expected rejection", rawHdr)
			}
		}
		for _, malformed := range []string{"", "onlyone", "a.b", "a.b.c.d", "!!!.b.c"} {
			if _, err := v.Validate(context.Background(), malformed); err == nil {
				t.Errorf("malformed %q: expected rejection", malformed)
			}
		}
		if rs256Fetches.Load() != 0 {
			t.Errorf("RS256 cert endpoint fetched %d times, want 0", rs256Fetches.Load())
		}
	})

	t.Run("rejects wrong key signature", func(t *testing.T) {
		otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tok := signES256JWT(t, otherKey, "test-kid", map[string]any{
			"iss":   iapIssuer,
			"aud":   aud,
			"exp":   now + 300,
			"email": "a@b.test",
		})
		if _, err := v.Validate(context.Background(), tok); err == nil {
			t.Fatal("expected signature verification error")
		}
	})
}

// TestI13_OIDCTokenProviderAndRoundTripper verifies outbound OIDC bearer token
// injection and auth-header replacement for controller calls (I13).
func TestI13_OIDCTokenProviderAndRoundTripper(t *testing.T) {
	if _, err := NewOIDCTokenProvider("   "); err == nil {
		t.Fatal("expected error for empty OIDC audience")
	}

	p := &authTokenProvider{tp: stubAuthTokenProvider{tok: &auth.Token{Value: "signed-id-token"}}}
	if tok, err := p.Token(context.Background()); err != nil || tok != "signed-id-token" {
		t.Fatalf("Token() = (%q, %v), want (signed-id-token, nil)", tok, err)
	}
	empty := &authTokenProvider{tp: stubAuthTokenProvider{tok: &auth.Token{Value: "   "}}}
	if _, err := empty.Token(context.Background()); err == nil {
		t.Fatal("expected error for blank token value")
	}
	failing := &authTokenProvider{tp: stubAuthTokenProvider{err: errors.New("boom")}}
	if _, err := failing.Token(context.Background()); err == nil {
		t.Fatal("expected error from underlying provider")
	}

	var seenAuth, seenServerless string
	rt := &oidcRoundTripper{
		base: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			seenAuth = r.Header.Get("Authorization")
			seenServerless = r.Header.Get(serverlessAuthHeader)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		}),
		tokens: TokenProviderFunc(func(context.Context) (string, error) {
			return "fresh-oidc", nil
		}),
	}
	req := httptest.NewRequest(http.MethodGet, "https://ctrl.example.test/api/desk/overview", nil)
	req.Header.Set("Authorization", "Bearer spoofed")
	req.Header.Set(serverlessAuthHeader, "Bearer stripped")
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	_ = resp.Body.Close()
	if seenAuth != "Bearer fresh-oidc" {
		t.Errorf("Authorization = %q, want Bearer fresh-oidc", seenAuth)
	}
	if seenServerless != "" {
		t.Errorf("X-Serverless-Authorization leaked: %q", seenServerless)
	}

	errRT := &oidcRoundTripper{
		base: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("base transport should not be called when token fetch fails")
			return nil, nil
		}),
		tokens: TokenProviderFunc(func(context.Context) (string, error) {
			return "", errors.New("metadata unavailable")
		}),
	}
	if _, err := errRT.RoundTrip(req); err == nil || !strings.Contains(err.Error(), "controller oidc token") {
		t.Fatalf("expected controller oidc token error, got %v", err)
	}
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

func newTestServer(t *testing.T, authMode AuthMode, devRole string, supervisors ...string) (http.Handler, *capturedUpstream) {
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
	h, err := NewServer(cfg, deps)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return h, cap
}

// TestI13_ServerHealthAndAuth verifies /health bypasses IAP while /api/me
// requires IAP and fails closed to staff unless allowlisted (I13).
func TestI13_ServerHealthAndAuth(t *testing.T) {
	h, cap := newTestServer(t, AuthModeIAP, "", "lead.ops@example.test")

	// /health bypasses IAP.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "https://portal.example.test/health", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", rec.Code)
	}
	assertSecurityHeaders(t, rec.Header())

	// Non-GET /health returns 405.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "https://portal.example.test/health", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /health status = %d, want 405", rec.Code)
	}

	// /api/me requires IAP.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/api/me", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/me without IAP = %d, want 401", rec.Code)
	}

	// /api/me rejects invalid IAP token.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/api/me", nil)
	req.Header.Set(iapJWTHeader, "bad-token")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/me invalid IAP = %d, want 401", rec.Code)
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

// TestI13_ServerAllowlistAndHeaderStripping verifies the strict /api/desk/*
// allowlist, stripping of client auth/IAP/serverless/portal headers (including
// non-canonical keys), server-side identity stamping, and Idempotency-Key
// preservation (I13).
func TestI13_ServerAllowlistAndHeaderStripping(t *testing.T) {
	h, cap := newTestServer(t, AuthModeIAP, "", "lead.ops@example.test")

	staffRoutes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/desk/overview"},
		{http.MethodGet, "/api/desk/cases?queue=needs-human"},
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
		req.Header["x-serverless-authorization"] = []string{"Bearer non-canonical-spoof"}
		req.Header.Set("Proxy-Authorization", "Basic dXNlcjpwYXNz")
		req.Header["proxy-authorization"] = []string{"Basic lower"}
		req.Header.Set("Cookie", "session=secret")
		req.Header.Set("X-Goog-Authenticated-User-Email", "accounts.google.com:spoof@example.test")
		req.Header["x-goog-lower-custom"] = []string{"also-stripped"}
		req.Header.Set("X-Retcon-Portal-User", "spoof@example.test")
		req.Header.Set("X-Retcon-Portal-Role", "supervisor")
		req.Header.Set("X-Retcon-Portal-Extra", "injected")
		req.Header["x-retcon-portal-lower"] = []string{"also-injected"}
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
		for k, vals := range last.Header {
			lower := strings.ToLower(k)
			if lower == "x-serverless-authorization" ||
				lower == "proxy-authorization" ||
				lower == "cookie" ||
				strings.HasPrefix(lower, "x-goog-") {
				t.Errorf("%s %s leaked auth header %q=%v", rt.method, rt.path, k, vals)
			}
			if strings.HasPrefix(lower, portalHeaderPrefix) &&
				lower != strings.ToLower(portalUserHeader) &&
				lower != strings.ToLower(portalRoleHeader) {
				t.Errorf("%s %s leaked portal header %q=%v", rt.method, rt.path, k, vals)
			}
		}
		if got := last.Header.Get("X-Retcon-Portal-User"); got != "agent.one@example.test" {
			t.Errorf("%s %s X-Retcon-Portal-User = %q, want agent.one@example.test", rt.method, rt.path, got)
		}
		if got := last.Header.Get("X-Retcon-Portal-Role"); got != "staff" {
			t.Errorf("%s %s X-Retcon-Portal-Role = %q, want staff", rt.method, rt.path, got)
		}
		if got := last.Header.Get("Idempotency-Key"); got != "idem-123" {
			t.Errorf("%s %s Idempotency-Key = %q, want idem-123", rt.method, rt.path, got)
		}
	}

	// Unlisted desk routes such as receipts return 404 without forwarding upstream.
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

// TestI13_ServerSupervisorRoutes verifies supervisor-only run control POSTs
// reject staff with 403 before calling the controller and stamp supervisor
// role for allowlisted callers (I13).
func TestI13_ServerSupervisorRoutes(t *testing.T) {
	h, cap := newTestServer(t, AuthModeIAP, "", "lead.ops@example.test")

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

func TestServerUnknownRoutesTraversalAndCSRF(t *testing.T) {
	h, cap := newTestServer(t, AuthModeDev, "supervisor")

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
		{http.MethodGet, "/api/desk/receipts", ""},
		{http.MethodGet, "/api//desk/overview", "/api//desk/overview"},
		{http.MethodGet, "/api/desk/cases/t1/../overview", "/api/desk/cases/t1/../overview"},
		{http.MethodGet, "/api/desk/cases/t1/notes", "/api/desk/cases/t1%2Fnotes"},
		{http.MethodPost, "/internal/reconcile", ""},
		{http.MethodPost, "/internal/seed", ""},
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

	// Oversized POST body -> 413.
	oversized := bytes.Repeat([]byte("a"), int(maxProxyBodyBytes)+1)
	req = httptest.NewRequest(http.MethodPost, "https://portal.example.test/api/desk/cases", bytes.NewReader(oversized))
	req.Host = "portal.example.test"
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized POST status = %d, want 413", rec.Code)
	}

	if cap.count() != 0 {
		t.Errorf("expected 0 upstream calls for denied requests, got %d", cap.count())
	}

	// SPA static files, HEAD, Cache-Control, and fallback routing.
	spaCases := []struct {
		method    string
		path      string
		wantCode  int
		wantCC    string
		wantSub   string
		emptyBody bool
	}{
		{http.MethodGet, "/", 200, "no-cache", "<div id=root>", false},
		{http.MethodGet, "/index.html", 200, "no-cache", "<div id=root>", false},
		{http.MethodGet, "/assets/app-123.js", 200, "public, max-age=31536000, immutable", "console.log", false},
		{http.MethodGet, "/favicon.svg", 200, "public, max-age=3600", "<svg/>", false},
		{http.MethodGet, "/cases/tkt-101", 200, "no-cache", "<div id=root>", false},
		{http.MethodHead, "/cases/tkt-101", 200, "no-cache", "", true},
		{http.MethodGet, "/api-docs", 200, "no-cache", "<div id=root>", false},
		{http.MethodPost, "/cases/tkt-101", 405, "", "method not allowed", false},
	}
	for _, tc := range spaCases {
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, "https://portal.example.test"+tc.path, nil))
		if rec.Code != tc.wantCode {
			t.Errorf("%s %s status = %d, want %d (body=%q)", tc.method, tc.path, rec.Code, tc.wantCode, rec.Body.String())
		}
		assertSecurityHeaders(t, rec.Header())
		if tc.wantCC != "" && rec.Header().Get("Cache-Control") != tc.wantCC {
			t.Errorf("%s %s Cache-Control = %q, want %q", tc.method, tc.path, rec.Header().Get("Cache-Control"), tc.wantCC)
		}
		if tc.wantSub != "" && !strings.Contains(rec.Body.String(), tc.wantSub) {
			t.Errorf("%s %s body = %q, want substring %q", tc.method, tc.path, rec.Body.String(), tc.wantSub)
		}
		if tc.emptyBody && rec.Body.Len() != 0 {
			t.Errorf("%s %s expected empty HEAD body, got %q", tc.method, tc.path, rec.Body.String())
		}
	}

	// Non-API path traversal is rejected with 400 and never leaks host files.
	req = httptest.NewRequest(http.MethodGet, "https://portal.example.test/placeholder", nil)
	req.URL = &url.URL{Path: "/../../etc/passwd", RawPath: "/../../etc/passwd"}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || strings.Contains(rec.Body.String(), "root:") {
		t.Errorf("path traversal status = %d body = %q, want 400 without leakage", rec.Code, rec.Body.String())
	}

	// Missing index.html returns 404 JSON cleanly.
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()

	emptySrv, err := NewServer(Config{
		ControllerURL:   mustURL(t, deadURL),
		StaticDir:       t.TempDir(),
		AuthMode:        AuthModeDev,
		DevUser:         "dev@localhost",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	emptySrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "portal assets not found") {
		t.Errorf("missing index.html = %d %q, want 404 portal assets not found", rec.Code, rec.Body.String())
	}

	// Unreachable controller returns 502 JSON cleanly.
	rec = httptest.NewRecorder()
	emptySrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/desk/overview", nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("unreachable controller status = %d, want 502", rec.Code)
	}
	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode 502 json: %v", err)
	}
	if payload["error"] != "controller unreachable" {
		t.Errorf("error = %q, want controller unreachable", payload["error"])
	}
	assertSecurityHeaders(t, rec.Header())
}
