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

func TestLoadConfig(t *testing.T) {
	noDirs := func(string) bool { return false }
	hasLocal := func(p string) bool { return p == "./web/dist" }

	t.Run("missing coordinator url fails", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_IAP_DISABLED": "true",
		}), noDirs)
		if err == nil {
			t.Fatal("expected error for missing RETCON_COORDINATOR_URL")
		}
	})

	t.Run("invalid coordinator url fails", func(t *testing.T) {
		for _, bad := range []string{"localhost:8080", "ftp://example.com", "https://", "://bad"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"RETCON_COORDINATOR_URL": bad,
				"RETCON_IAP_DISABLED":    "true",
			}), noDirs)
			if err == nil {
				t.Errorf("expected error for RETCON_COORDINATOR_URL=%q", bad)
			}
		}
	})

	t.Run("fail closed without IAP audience or explicit disable", func(t *testing.T) {
		for _, disabled := range []string{"", "false", "1", "TRUE", "yes"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"RETCON_COORDINATOR_URL": "http://localhost:8080",
				"RETCON_IAP_DISABLED":    disabled,
			}), noDirs)
			if err == nil {
				t.Errorf("expected fail-closed error for RETCON_IAP_DISABLED=%q", disabled)
			}
		}
	})

	t.Run("dev mode defaults", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_COORDINATOR_URL": "http://localhost:8080///",
			"RETCON_IAP_DISABLED":    "true",
		}), noDirs)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Port != "8081" {
			t.Errorf("Port = %q, want 8081", cfg.Port)
		}
		if cfg.CoordinatorURL.String() != "http://localhost:8080" {
			t.Errorf("CoordinatorURL = %q, want http://localhost:8080", cfg.CoordinatorURL)
		}
		if cfg.StaticDir != "/srv/web" {
			t.Errorf("StaticDir = %q, want /srv/web", cfg.StaticDir)
		}
		if cfg.AuthMode != AuthModeDev || cfg.DevUser != "dev@localhost" {
			t.Errorf("AuthMode=%q DevUser=%q, want dev / dev@localhost", cfg.AuthMode, cfg.DevUser)
		}
		if cfg.CoordinatorAuth != CoordinatorAuthNone {
			t.Errorf("CoordinatorAuth = %q, want none", cfg.CoordinatorAuth)
		}
	})

	t.Run("local static dir chosen when present", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_COORDINATOR_URL": "http://localhost:8080",
			"RETCON_IAP_DISABLED":    "true",
			"RETCON_DEV_USER":        "alice@example.com",
		}), hasLocal)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.StaticDir != "./web/dist" {
			t.Errorf("StaticDir = %q, want ./web/dist", cfg.StaticDir)
		}
		if cfg.DevUser != "alice@example.com" {
			t.Errorf("DevUser = %q, want alice@example.com", cfg.DevUser)
		}
	})

	t.Run("explicit static dir overrides auto detection", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_COORDINATOR_URL": "http://localhost:8080",
			"RETCON_IAP_DISABLED":    "true",
			"RETCON_STATIC_DIR":      "/custom/web",
		}), hasLocal)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.StaticDir != "/custom/web" {
			t.Errorf("StaticDir = %q, want /custom/web", cfg.StaticDir)
		}
	})

	t.Run("IAP audience takes precedence over IAP_DISABLED", func(t *testing.T) {
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"PORT":                   "8080",
			"RETCON_COORDINATOR_URL": "https://coord.run.app/",
			"RETCON_IAP_AUDIENCE":    "/projects/123/locations/us/services/dash",
			"RETCON_IAP_DISABLED":    "true",
		}), noDirs)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.AuthMode != AuthModeIAP {
			t.Errorf("AuthMode = %q, want iap", cfg.AuthMode)
		}
		if cfg.CoordinatorAuth != CoordinatorAuthOIDC {
			t.Errorf("CoordinatorAuth = %q, want oidc", cfg.CoordinatorAuth)
		}
	})

	t.Run("coordinator auth modes", func(t *testing.T) {
		cases := []struct {
			name string
			env  map[string]string
			want CoordinatorAuthMode
			err  bool
		}{
			{
				name: "auto with K_SERVICE on http uses oidc",
				env:  map[string]string{"RETCON_COORDINATOR_URL": "http://localhost:8080", "K_SERVICE": "retcon-dashboard"},
				want: CoordinatorAuthOIDC,
			},
			{
				name: "auto with https uses oidc",
				env:  map[string]string{"RETCON_COORDINATOR_URL": "https://coord.run.app"},
				want: CoordinatorAuthOIDC,
			},
			{
				name: "explicit oidc on http",
				env:  map[string]string{"RETCON_COORDINATOR_URL": "http://localhost:8080", "RETCON_COORDINATOR_AUTH": "oidc"},
				want: CoordinatorAuthOIDC,
			},
			{
				name: "explicit none on https with K_SERVICE",
				env:  map[string]string{"RETCON_COORDINATOR_URL": "https://coord.run.app", "K_SERVICE": "svc", "RETCON_COORDINATOR_AUTH": "NONE"},
				want: CoordinatorAuthNone,
			},
			{
				name: "invalid mode",
				env:  map[string]string{"RETCON_COORDINATOR_URL": "http://localhost:8080", "RETCON_COORDINATOR_AUTH": "mtls"},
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

	t.Run("invalid port fails", func(t *testing.T) {
		for _, bad := range []string{"0", "-1", "65536", "abc"} {
			_, err := LoadConfig(mapEnv(map[string]string{
				"PORT":                   bad,
				"RETCON_COORDINATOR_URL": "http://localhost:8080",
				"RETCON_IAP_DISABLED":    "true",
			}), noDirs)
			if err == nil {
				t.Errorf("expected error for PORT=%q", bad)
			}
		}
	})
}

func TestNewServerValidation(t *testing.T) {
	coord := mustURL(t, "http://localhost:8080")
	if _, err := NewServer(Config{}, ServerDeps{}); err == nil {
		t.Error("expected error for nil CoordinatorURL")
	}
	if _, err := NewServer(Config{CoordinatorURL: coord, AuthMode: AuthModeIAP}, ServerDeps{}); err == nil {
		t.Error("expected error for missing IAPValidator")
	}
	if _, err := NewServer(Config{CoordinatorURL: coord, AuthMode: AuthModeDev}, ServerDeps{}); err == nil {
		t.Error("expected error for empty DevUser")
	}
	if _, err := NewServer(Config{CoordinatorURL: coord, AuthMode: AuthModeDev, DevUser: "dev@localhost", CoordinatorAuth: CoordinatorAuthOIDC}, ServerDeps{}); err == nil {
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

func TestGoogleIAPValidatorES256(t *testing.T) {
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

	const aud = "/projects/12345/locations/europe-west1/services/retcon-dashboard"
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
			"email": "accounts.google.com:operator@example.com",
		})
		email, err := v.Validate(context.Background(), tok)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if email != "operator@example.com" {
			t.Errorf("email = %q, want operator@example.com", email)
		}
	})

	t.Run("valid token without prefix", func(t *testing.T) {
		tok := signES256JWT(t, key, "test-kid", map[string]any{
			"iss":   iapIssuer,
			"aud":   aud,
			"iat":   now - 10,
			"exp":   now + 300,
			"email": "operator@example.com",
		})
		email, err := v.Validate(context.Background(), tok)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if email != "operator@example.com" {
			t.Errorf("email = %q, want operator@example.com", email)
		}
	})

	t.Run("rejects invalid claims", func(t *testing.T) {
		badCases := []struct {
			name   string
			claims map[string]any
		}{
			{"wrong aud", map[string]any{"iss": iapIssuer, "aud": "/projects/999/other", "exp": now + 300, "email": "a@b.com"}},
			{"wrong iss", map[string]any{"iss": "https://accounts.google.com", "aud": aud, "exp": now + 300, "email": "a@b.com"}},
			{"expired", map[string]any{"iss": iapIssuer, "aud": aud, "exp": now - 60, "email": "a@b.com"}},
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
		payloadSeg := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://cloud.google.com/iap","aud":"` + aud + `","exp":9999999999,"email":"a@b.com"}`))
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
		for _, malformed := range []string{"onlyone", "a.b", "a.b.c.d", "!!!.b.c"} {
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
			"email": "a@b.com",
		})
		if _, err := v.Validate(context.Background(), tok); err == nil {
			t.Fatal("expected signature verification error")
		}
	})
}

func TestHealthAndAuthMe(t *testing.T) {
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"coordinator-ok"}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer coord.Close()

	staticDir := newStaticDir(t)

	iapSrv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       staticDir,
		AuthMode:        AuthModeIAP,
		IAPAudience:     "aud",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{
		IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
			switch jwt {
			case "good-token":
				return "accounts.google.com:alice@example.com", nil
			case "empty-email":
				return "accounts.google.com:", nil
			default:
				return "", errors.New("bad jwt")
			}
		}),
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// /health bypasses IAP JWT verification.
	rec := httptest.NewRecorder()
	iapSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("GET /health = %d %s", rec.Code, rec.Body.String())
	}
	assertSecurityHeaders(t, rec.Header())

	// Missing, invalid, and empty-email IAP headers return 401 on /api/me and /api/health.
	for _, path := range []string{"/api/me", "/api/health"} {
		for _, hdr := range []string{"", "bad-token", "empty-email"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			if hdr != "" {
				req.Header.Set(iapJWTHeader, hdr)
			}
			rec := httptest.NewRecorder()
			iapSrv.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("GET %s hdr=%q: status = %d, want 401", path, hdr, rec.Code)
			}
		}
	}

	// Valid IAP header returns verified email & auth_mode=iap.
	req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
	req.Header.Set(iapJWTHeader, "good-token")
	rec = httptest.NewRecorder()
	iapSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me = %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
	}
	var me map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["email"] != "alice@example.com" || me["auth_mode"] != "iap" {
		t.Errorf("me = %v", me)
	}

	// GET /api/health proxies to coordinator GET /health (not /v1/health).
	req = httptest.NewRequest(http.MethodGet, "/api/health", nil)
	req.Header.Set(iapJWTHeader, "good-token")
	rec = httptest.NewRecorder()
	iapSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"status":"coordinator-ok"}` {
		t.Fatalf("GET /api/health = %d %s", rec.Code, rec.Body.String())
	}

	// Dev mode /api/me.
	devSrv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       staticDir,
		AuthMode:        AuthModeDev,
		DevUser:         "dev@localhost",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	devSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/me", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("dev GET /api/me = %d %s", rec.Code, rec.Body.String())
	}
	me = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if me["email"] != "dev@localhost" || me["auth_mode"] != "dev" {
		t.Errorf("dev me = %v", me)
	}
}

func TestProxyRoutingAuthStrippingAndOIDC(t *testing.T) {
	type captured struct {
		method      string
		path        string
		rawPath     string
		rawQuery    string
		authHeader  string
		iapHeader   string
		contentType string
		body        string
	}
	var (
		lastMu sync.Mutex
		last   captured
	)
	getLast := func() captured {
		lastMu.Lock()
		defer lastMu.Unlock()
		return last
	}

	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		lastMu.Lock()
		last = captured{
			method:      r.Method,
			path:        r.URL.Path,
			rawPath:     r.URL.EscapedPath(),
			rawQuery:    r.URL.RawQuery,
			authHeader:  r.Header.Get("Authorization"),
			iapHeader:   r.Header.Get(iapJWTHeader),
			contentType: r.Header.Get("Content-Type"),
			body:        string(b),
		}
		lastMu.Unlock()
		// Upstream sends its own X-Frame-Options; proxy should keep a single DENY.
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		if r.URL.Path == "/v1/unknown" || r.URL.Path == "/v1" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"upstream not found"}`))
			return
		}
		if r.URL.Path == "/v1/stream" {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			_, _ = w.Write([]byte("chunk1\n"))
			flusher.Flush()
			_, _ = w.Write([]byte("chunk2\n"))
			flusher.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"proxied":true}`))
	}))
	defer coord.Close()

	staticDir := newStaticDir(t)

	// Mode: none (strips browser Authorization and IAP JWT).
	srvNone, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       staticDir,
		AuthMode:        AuthModeDev,
		DevUser:         "dev@localhost",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/preview?dry=1&row=a%2Fb", strings.NewReader(`{"step_id":"s1"}`))
	req.Header.Set("Authorization", "Bearer browser-spoof")
	req.Header.Set(iapJWTHeader, "browser-iap-spoof")
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	rec := httptest.NewRecorder()
	srvNone.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (%s)", rec.Code, rec.Body.String())
	}
	assertSecurityHeaders(t, rec.Header())
	got := getLast()
	if got.method != http.MethodPost || got.path != "/v1/preview" || got.rawQuery != "dry=1&row=a%2Fb" {
		t.Errorf("unexpected upstream request: %+v", got)
	}
	if got.authHeader != "" {
		t.Errorf("expected Authorization stripped, got %q", got.authHeader)
	}
	if got.iapHeader != "" {
		t.Errorf("expected IAP header stripped, got %q", got.iapHeader)
	}
	if got.contentType != "application/json; charset=utf-8" || got.body != `{"step_id":"s1"}` {
		t.Errorf("unexpected content/body: %+v", got)
	}

	// Unknown /api/* and /api get coordinator 404, never index.html.
	for _, p := range []string{"/api/unknown", "/api"} {
		rec = httptest.NewRecorder()
		srvNone.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "upstream not found") {
			t.Errorf("GET %s = %d %s, want upstream 404", p, rec.Code, rec.Body.String())
		}
	}

	// Encoded path segment (%2F) is preserved.
	rec = httptest.NewRecorder()
	srvNone.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/incidents/inc%2F1", nil))
	if got := getLast(); got.rawPath != "/v1/incidents/inc%2F1" {
		t.Errorf("escaped path = %q, want /v1/incidents/inc%%2F1", got.rawPath)
	}

	// Streaming response works.
	ts := httptest.NewServer(srvNone)
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	streamBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(streamBody) != "chunk1\nchunk2\n" {
		t.Errorf("stream body = %q", string(streamBody))
	}

	// Oversized request body (> 2 MiB) returns 413 (known and chunked length).
	big := bytes.Repeat([]byte("a"), int(maxProxyBodyBytes)+1)
	rec = httptest.NewRecorder()
	srvNone.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/preview", bytes.NewReader(big)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("known big body status = %d, want 413", rec.Code)
	}

	chunkedReq := httptest.NewRequest(http.MethodPost, "/api/preview", io.NopCloser(bytes.NewReader(big)))
	chunkedReq.ContentLength = -1
	rec = httptest.NewRecorder()
	srvNone.ServeHTTP(rec, chunkedReq)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("chunked big body status = %d, want 413", rec.Code)
	}

	// Mode: oidc (replaces browser Authorization with OIDC bearer token).
	var tokenErr error
	srvOIDC, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       staticDir,
		AuthMode:        AuthModeDev,
		DevUser:         "dev@localhost",
		CoordinatorAuth: CoordinatorAuthOIDC,
	}, ServerDeps{
		TokenProvider: TokenProviderFunc(func(context.Context) (string, error) {
			if tokenErr != nil {
				return "", tokenErr
			}
			return "oidc-id-token-xyz", nil
		}),
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/overview", nil)
	req.Header.Set("Authorization", "Bearer attacker")
	rec = httptest.NewRecorder()
	srvOIDC.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("oidc proxy status = %d", rec.Code)
	}
	if got := getLast(); got.authHeader != "Bearer oidc-id-token-xyz" {
		t.Errorf("upstream Authorization = %q, want Bearer oidc-id-token-xyz", got.authHeader)
	}

	// OIDC token failure -> 502 coordinator unreachable.
	tokenErr = errors.New("metadata server unavailable")
	rec = httptest.NewRecorder()
	srvOIDC.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview", nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("oidc error status = %d, want 502", rec.Code)
	}
}

func TestProxyStripsServerlessAndIAPHeaders(t *testing.T) {
	var (
		mu      sync.Mutex
		gotHdrs http.Header
	)
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHdrs = r.Header.Clone()
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coord.Close()

	staticDir := newStaticDir(t)
	newReq := func(method, target, body string) *http.Request {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, target, r)
		req.Header.Set("Authorization", "Bearer browser-token")
		req.Header.Set(serverlessAuthHeader, "Bearer header.payload.SIGNATURE_REMOVED_BY_GOOGLE")
		req.Header["x-serverless-authorization"] = []string{"Bearer non-canonical-stripped"}
		req.Header.Set("Proxy-Authorization", "Basic dXNlcjpwYXNz")
		req.Header["proxy-authorization"] = []string{"Basic lower"}
		req.Header.Set("Cookie", "__Host-GCP_IAP_AUTH_TOKEN=secret; session=abc")
		req.Header.Set(iapJWTHeader, "valid-iap-jwt")
		req.Header.Set("X-Goog-Authenticated-User-Email", "accounts.google.com:ops@example.com")
		req.Header.Set("X-Goog-Authenticated-User-Id", "accounts.google.com:123456789")
		req.Header.Set("X-Goog-Custom-Header", "should-be-stripped")
		req.Header["x-goog-lower-custom"] = []string{"also-stripped"}
		req.Header["X-GOOG-UPPER-CUSTOM"] = []string{"also-stripped"}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("X-Request-Id", "req-keep-me")
		return req
	}

	assertStripped := func(t *testing.T, wantAuth string) {
		t.Helper()
		mu.Lock()
		hdrs := gotHdrs.Clone()
		mu.Unlock()

		forbidden := []string{
			"X-Serverless-Authorization",
			"Proxy-Authorization",
			"Cookie",
			iapJWTHeader,
			"X-Goog-Authenticated-User-Email",
			"X-Goog-Authenticated-User-Id",
			"X-Goog-Custom-Header",
		}
		for _, name := range forbidden {
			if vals := hdrs.Values(name); len(vals) != 0 {
				t.Errorf("expected header %s stripped, got %v", name, vals)
			}
		}
		for k, vals := range hdrs {
			lower := strings.ToLower(k)
			if lower == "x-serverless-authorization" ||
				lower == "proxy-authorization" ||
				lower == "cookie" ||
				strings.HasPrefix(lower, "x-goog-") {
				t.Errorf("expected header %q stripped, got %v", k, vals)
			}
		}
		if got := hdrs.Get("Authorization"); got != wantAuth {
			t.Errorf("Authorization = %q, want %q", got, wantAuth)
		}
		if got := hdrs.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q, want application/json", got)
		}
		if got := hdrs.Get("X-Request-Id"); got != "req-keep-me" {
			t.Errorf("X-Request-Id = %q, want req-keep-me", got)
		}
	}

	t.Run("IAP and OIDC mode strips headers on GET and stamped POST while sending OIDC bearer", func(t *testing.T) {
		srv, err := NewServer(Config{
			CoordinatorURL:  mustURL(t, coord.URL),
			StaticDir:       staticDir,
			AuthMode:        AuthModeIAP,
			IAPAudience:     "aud",
			CoordinatorAuth: CoordinatorAuthOIDC,
		}, ServerDeps{
			IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
				if jwt == "valid-iap-jwt" {
					return "ops@example.com", nil
				}
				return "", errors.New("bad jwt")
			}),
			TokenProvider: TokenProviderFunc(func(context.Context) (string, error) {
				return "fresh-oidc-token", nil
			}),
			Logger: discardLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			method string
			path   string
			body   string
		}{
			{http.MethodGet, "/api/overview", ""},
			{http.MethodGet, "/api/health", ""},
			{http.MethodPost, "/api/incidents", `{"step_id":"s1","reason":"bad"}`},
		} {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, newReq(tc.method, tc.path, tc.body))
			if rec.Code != http.StatusOK {
				t.Fatalf("%s %s status = %d %s", tc.method, tc.path, rec.Code, rec.Body.String())
			}
			assertStripped(t, "Bearer fresh-oidc-token")
		}
	})

	t.Run("none auth mode strips all sensitive headers including Authorization", func(t *testing.T) {
		srv, err := NewServer(Config{
			CoordinatorURL:  mustURL(t, coord.URL),
			StaticDir:       staticDir,
			AuthMode:        AuthModeDev,
			DevUser:         "dev@localhost",
			CoordinatorAuth: CoordinatorAuthNone,
		}, ServerDeps{Logger: discardLogger()})
		if err != nil {
			t.Fatal(err)
		}

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, newReq(http.MethodGet, "/api/overview", ""))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d %s", rec.Code, rec.Body.String())
		}
		assertStripped(t, "")
	})

	t.Run("oidcRoundTripper deletes X-Serverless-Authorization as defense in depth", func(t *testing.T) {
		var seen http.Header
		rt := &oidcRoundTripper{
			base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				seen = r.Header.Clone()
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("")),
					Header:     make(http.Header),
				}, nil
			}),
			tokens: TokenProviderFunc(func(context.Context) (string, error) {
				return "rt-oidc-token", nil
			}),
		}

		req := httptest.NewRequest(http.MethodGet, "https://coord.example/v1/overview", nil)
		req.Header.Set("Authorization", "Bearer stale")
		req.Header.Set(serverlessAuthHeader, "Bearer stripped-by-cloud-run")
		req.Header.Set("X-Keep", "yes")

		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		_ = resp.Body.Close()

		if got := seen.Get("Authorization"); got != "Bearer rt-oidc-token" {
			t.Errorf("outbound Authorization = %q, want Bearer rt-oidc-token", got)
		}
		if got := seen.Get(serverlessAuthHeader); got != "" {
			t.Errorf("outbound %s = %q, want empty", serverlessAuthHeader, got)
		}
		if got := seen.Get("X-Keep"); got != "yes" {
			t.Errorf("outbound X-Keep = %q, want yes", got)
		}
		// Original request headers remain untouched.
		if got := req.Header.Get(serverlessAuthHeader); got != "Bearer stripped-by-cloud-run" {
			t.Errorf("original request mutated: %s = %q", serverlessAuthHeader, got)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestActorStamping(t *testing.T) {
	var (
		hits       atomic.Int32
		gotMu      sync.Mutex
		gotPath    string
		gotEscaped string
		gotMethod  string
		gotBody    []byte
	)
	readGot := func() (string, string, string, []byte) {
		gotMu.Lock()
		defer gotMu.Unlock()
		return gotMethod, gotPath, gotEscaped, append([]byte(nil), gotBody...)
	}

	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotMu.Lock()
		gotPath = r.URL.Path
		gotEscaped = r.URL.EscapedPath()
		gotMethod = r.Method
		gotBody = b
		gotMu.Unlock()
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coord.Close()

	srv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       newStaticDir(t),
		AuthMode:        AuthModeIAP,
		IAPAudience:     "aud",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{
		IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
			if jwt == "valid" {
				return "verified.ops@example.com", nil
			}
			return "", errors.New("invalid")
		}),
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("POST /api/incidents overwrites flagged_by and preserves unknown fields", func(t *testing.T) {
		body := `{"step_id":"s-1","reason":"bad action","flagged_by":"spoof@evil","FLAGGED_BY":"spoof2@evil","extra":{"count":9007199254740993}}`
		req := httptest.NewRequest(http.MethodPost, "/api/incidents", strings.NewReader(body))
		req.Header.Set(iapJWTHeader, "valid")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d %s", rec.Code, rec.Body.String())
		}
		m, p, _, b := readGot()
		if m != http.MethodPost || p != "/v1/incidents" {
			t.Fatalf("upstream = %s %s", m, p)
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		var parsed map[string]any
		if err := dec.Decode(&parsed); err != nil {
			t.Fatalf("decode forwarded body: %v", err)
		}
		if parsed["flagged_by"] != "verified.ops@example.com" {
			t.Errorf("flagged_by = %v, want verified.ops@example.com", parsed["flagged_by"])
		}
		if _, exists := parsed["FLAGGED_BY"]; exists {
			t.Errorf("expected case-folding duplicate FLAGGED_BY removed: %v", parsed)
		}
		if parsed["step_id"] != "s-1" || parsed["reason"] != "bad action" {
			t.Errorf("lost standard fields: %v", parsed)
		}
		extra, _ := parsed["extra"].(map[string]any)
		if extra["count"] != json.Number("9007199254740993") {
			t.Errorf("extra.count = %#v, want preserved 64-bit json.Number", extra["count"])
		}
	})

	t.Run("POST /api/incidents/{id}/reviews overwrites resolved_by", func(t *testing.T) {
		body := `{"table":"Records","row_key":"k1","choice":"restore_base","resolved_by":"attacker@evil","Resolved_By":"attacker2@evil","note":"checked"}`
		req := httptest.NewRequest(http.MethodPost, "/api/incidents/inc-42/reviews", strings.NewReader(body))
		req.Header.Set(iapJWTHeader, "valid")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d %s", rec.Code, rec.Body.String())
		}
		m, p, _, b := readGot()
		if m != http.MethodPost || p != "/v1/incidents/inc-42/reviews" {
			t.Fatalf("upstream = %s %s", m, p)
		}
		var parsed map[string]any
		if err := json.Unmarshal(b, &parsed); err != nil {
			t.Fatal(err)
		}
		if parsed["resolved_by"] != "verified.ops@example.com" {
			t.Errorf("resolved_by = %v, want verified.ops@example.com", parsed["resolved_by"])
		}
		if _, exists := parsed["Resolved_By"]; exists {
			t.Errorf("expected case-folding duplicate Resolved_By removed: %v", parsed)
		}
		if parsed["note"] != "checked" || parsed["choice"] != "restore_base" {
			t.Errorf("unexpected fields: %v", parsed)
		}
	})

	t.Run("GET /api/incidents and GET reviews still proxy normally", func(t *testing.T) {
		for _, tc := range []struct{ in, out string }{
			{"/api/incidents?phase=CONTAINED", "/v1/incidents"},
			{"/api/incidents/inc-42/reviews", "/v1/incidents/inc-42/reviews"},
		} {
			req := httptest.NewRequest(http.MethodGet, tc.in, nil)
			req.Header.Set(iapJWTHeader, "valid")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			m, p, _, _ := readGot()
			if rec.Code != http.StatusOK || p != tc.out || m != http.MethodGet {
				t.Errorf("GET %s -> %d (upstream %s %s)", tc.in, rec.Code, m, p)
			}
		}
	})

	t.Run("invalid JSON returns 400 without forwarding", func(t *testing.T) {
		before := hits.Load()
		for _, path := range []string{"/api/incidents", "/api/incidents/inc-1/reviews"} {
			for _, bad := range []string{"", "{", "[]", "null", `"str"`, `{"a":1}{"b":2}`} {
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(bad))
				req.Header.Set(iapJWTHeader, "valid")
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)
				if rec.Code != http.StatusBadRequest {
					t.Errorf("POST %s body=%q: status = %d, want 400", path, bad, rec.Code)
				}
			}
		}
		if hits.Load() != before {
			t.Errorf("upstream was hit %d times on invalid JSON", hits.Load()-before)
		}
	})

	t.Run("unauthenticated invalid JSON returns 401 before parsing", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/incidents", strings.NewReader("{bad"))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("oversized stamped body returns 413", func(t *testing.T) {
		big := `{"pad":"` + strings.Repeat("x", int(maxProxyBodyBytes)) + `"}`
		req := httptest.NewRequest(http.MethodPost, "/api/incidents", strings.NewReader(big))
		req.Header.Set(iapJWTHeader, "valid")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("status = %d, want 413", rec.Code)
		}
	})

	t.Run("non-canonical path does not bypass stamping", func(t *testing.T) {
		before := hits.Load()
		req := httptest.NewRequest(http.MethodPost, "/api//incidents", strings.NewReader(`{"step_id":"s1","flagged_by":"evil"}`))
		req.Header.Set(iapJWTHeader, "valid")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if hits.Load() != before {
			t.Fatalf("non-canonical path reached upstream without canonical redirect (status=%d)", rec.Code)
		}
	})

	t.Run("encoded id and encoded api prefix preserve RawPath and stamp", func(t *testing.T) {
		for _, tc := range []struct {
			in      string
			wantEsc string
		}{
			{"/api/incidents/inc%2F1/reviews", "/v1/incidents/inc%2F1/reviews"},
			{"/%61pi/incidents/inc%2F1/reviews", "/v1/incidents/inc%2F1/reviews"},
		} {
			req := httptest.NewRequest(http.MethodPost, tc.in, strings.NewReader(`{"table":"Records","row_key":"k1","choice":"restore_base","resolved_by":"evil"}`))
			req.Header.Set(iapJWTHeader, "valid")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("POST %s status = %d %s", tc.in, rec.Code, rec.Body.String())
			}
			_, _, esc, b := readGot()
			if esc != tc.wantEsc {
				t.Errorf("POST %s escaped upstream path = %q, want %q", tc.in, esc, tc.wantEsc)
			}
			var parsed map[string]any
			if err := json.Unmarshal(b, &parsed); err != nil {
				t.Fatal(err)
			}
			if parsed["resolved_by"] != "verified.ops@example.com" {
				t.Errorf("POST %s resolved_by = %v, want verified.ops@example.com", tc.in, parsed["resolved_by"])
			}
		}
	})

	t.Run("trailing slashes on stamped routes are also stamped without affecting sibling routes", func(t *testing.T) {
		for _, tc := range []struct {
			path    string
			wantOut string
			field   string
		}{
			{"/api/incidents/", "/v1/incidents/", "flagged_by"},
			{"/api/incidents/inc-1/reviews/", "/v1/incidents/inc-1/reviews/", "resolved_by"},
		} {
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(`{"`+tc.field+`":"evil"}`))
			req.Header.Set(iapJWTHeader, "valid")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("POST %s status = %d %s", tc.path, rec.Code, rec.Body.String())
			}
			_, p, _, b := readGot()
			if p != tc.wantOut {
				t.Errorf("POST %s upstream path = %q, want %q", tc.path, p, tc.wantOut)
			}
			var parsed map[string]any
			if err := json.Unmarshal(b, &parsed); err != nil {
				t.Fatal(err)
			}
			if parsed[tc.field] != "verified.ops@example.com" {
				t.Errorf("POST %s %s = %v, want verified.ops@example.com", tc.path, tc.field, parsed[tc.field])
			}
		}

		// Sibling POST /api/incidents/{id}/resolve still proxies untouched.
		req := httptest.NewRequest(http.MethodPost, "/api/incidents/inc-1/resolve", nil)
		req.Header.Set(iapJWTHeader, "valid")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/incidents/inc-1/resolve status = %d", rec.Code)
		}
		_, p, _, b := readGot()
		if p != "/v1/incidents/inc-1/resolve" || len(b) != 0 {
			t.Errorf("resolve upstream = %q body=%q", p, string(b))
		}
	})
}

func TestSPAStaticAndFallback(t *testing.T) {
	coord := httptest.NewServer(http.NotFoundHandler())
	defer coord.Close()
	staticDir := newStaticDir(t)

	srv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       staticDir,
		AuthMode:        AuthModeDev,
		DevUser:         "dev@localhost",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		method    string
		path      string
		wantCode  int
		wantCC    string
		wantSub   string
		emptyBody bool
	}{
		{http.MethodGet, "/", 200, "no-cache", "id=root", false},
		{http.MethodGet, "/index.html", 200, "no-cache", "id=root", false},
		{http.MethodGet, "/assets/app-123.js", 200, "public, max-age=31536000, immutable", "console.log", false},
		{http.MethodGet, "/favicon.svg", 200, "public, max-age=3600", "<svg/>", false},
		{http.MethodGet, "/incidents/inc-99", 200, "no-cache", "id=root", false},
		{http.MethodHead, "/lineage", 200, "no-cache", "", true},
		{http.MethodGet, "/api-docs", 200, "no-cache", "id=root", false},
		{http.MethodPost, "/incidents/inc-99", 405, "", "method not allowed", false},
	}

	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantCode, rec.Body.String())
			}
			assertSecurityHeaders(t, rec.Header())
			if tc.wantCC != "" && rec.Header().Get("Cache-Control") != tc.wantCC {
				t.Errorf("Cache-Control = %q, want %q", rec.Header().Get("Cache-Control"), tc.wantCC)
			}
			if tc.wantSub != "" && !strings.Contains(rec.Body.String(), tc.wantSub) {
				t.Errorf("body = %q, want substring %q", rec.Body.String(), tc.wantSub)
			}
			if tc.emptyBody && rec.Body.Len() != 0 {
				t.Errorf("expected empty HEAD body, got %q", rec.Body.String())
			}
		})
	}

	// Path traversal never escapes static dir.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/../../etc/passwd", nil))
	if strings.Contains(rec.Body.String(), "root:") {
		t.Fatalf("path traversal leaked file content")
	}

	// Missing index.html returns 404 JSON cleanly.
	emptySrv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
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
	if rec.Code != http.StatusNotFound {
		t.Errorf("missing index.html status = %d, want 404", rec.Code)
	}
}

func TestUpstreamUnreachableReturns502(t *testing.T) {
	// Start and immediately close a test server to get an unreachable port.
	coord := httptest.NewServer(http.NotFoundHandler())
	deadURL := coord.URL
	coord.Close()

	srv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, deadURL),
		StaticDir:       newStaticDir(t),
		AuthMode:        AuthModeDev,
		DevUser:         "dev@localhost",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview", nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode 502 json: %v", err)
	}
	if payload["error"] != "coordinator unreachable" {
		t.Errorf("error = %q, want coordinator unreachable", payload["error"])
	}
	assertSecurityHeaders(t, rec.Header())
}

// TestI6_I12_MultiDBProxyRoutingAndActorStamping verifies that multi-database
// routes (/api/databases, /api/db/{db}/*) preserve database isolation on upstream
// forwarding (I6, I12) and enforce server-side identity stamping for flagged_by
// and resolved_by on both prefixed and unprefixed paths.
func TestI6_I12_MultiDBProxyRoutingAndActorStamping(t *testing.T) {
	var (
		hits       atomic.Int32
		gotMu      sync.Mutex
		gotMethod  string
		gotPath    string
		gotEscaped string
		gotQuery   string
		gotBody    []byte
	)
	readGot := func() (string, string, string, string, []byte) {
		gotMu.Lock()
		defer gotMu.Unlock()
		return gotMethod, gotPath, gotEscaped, gotQuery, append([]byte(nil), gotBody...)
	}

	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotMu.Lock()
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotEscaped = r.URL.EscapedPath()
		gotQuery = r.URL.RawQuery
		gotBody = b
		gotMu.Unlock()
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coord.Close()

	srv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       newStaticDir(t),
		AuthMode:        AuthModeIAP,
		IAPAudience:     "aud",
		CoordinatorAuth: CoordinatorAuthNone,
	}, ServerDeps{
		IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
			if jwt == "valid" {
				return "accounts.google.com:operator@example.com", nil
			}
			return "", errors.New("invalid")
		}),
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("GET /api/databases and prefixed read-only routes preserve db path and query", func(t *testing.T) {
		cases := []struct {
			in      string
			wantOut string
			wantQ   string
		}{
			{"/api/databases", "/v1/databases", ""},
			{"/api/db/secondary-db/overview", "/v1/db/secondary-db/overview", ""},
			{"/api/db/secondary-db/policies", "/v1/db/secondary-db/policies", ""},
			{"/api/db/secondary-db/alerts?kind=GUARD_BREACH&limit=25&offset=0", "/v1/db/secondary-db/alerts", "kind=GUARD_BREACH&limit=25&offset=0"},
			{"/api/db/primary-db/alerts?limit=50", "/v1/db/primary-db/alerts", "limit=50"},
			{"/api/db/primary-db/tables", "/v1/db/primary-db/tables", ""},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(http.MethodGet, tc.in, nil)
			req.Header.Set(iapJWTHeader, "valid")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d %s", tc.in, rec.Code, rec.Body.String())
			}
			m, p, _, q, _ := readGot()
			if m != http.MethodGet || p != tc.wantOut || q != tc.wantQ {
				t.Errorf("GET %s -> upstream %s %s?%s, want GET %s?%s", tc.in, m, p, q, tc.wantOut, tc.wantQ)
			}
		}
	})

	t.Run("stamps flagged_by and resolved_by on unprefixed and prefixed routes", func(t *testing.T) {
		cases := []struct {
			name    string
			inPath  string
			wantEsc string
			field   string
			dupKey  string
			body    string
		}{
			{
				name:    "prefixed incidents flag",
				inPath:  "/api/db/secondary-db/incidents",
				wantEsc: "/v1/db/secondary-db/incidents",
				field:   "flagged_by",
				dupKey:  "FLAGGED_BY",
				body:    `{"step_id":"s-1","reason":"bad","flagged_by":"spoof@evil","FLAGGED_BY":"spoof2@evil"}`,
			},
			{
				name:    "prefixed incidents flag trailing slash",
				inPath:  "/api/db/secondary-db/incidents/",
				wantEsc: "/v1/db/secondary-db/incidents/",
				field:   "flagged_by",
				dupKey:  "Flagged_By",
				body:    `{"step_id":"s-1","reason":"bad","Flagged_By":"spoof@evil"}`,
			},
			{
				name:    "prefixed review resolution",
				inPath:  "/api/db/secondary-db/incidents/inc-42/reviews",
				wantEsc: "/v1/db/secondary-db/incidents/inc-42/reviews",
				field:   "resolved_by",
				dupKey:  "Resolved_By",
				body:    `{"table":"LedgerEntries","row_key":"[\"e1\"]","choice":"apply_policy","resolved_by":"spoof@evil","Resolved_By":"spoof2@evil"}`,
			},
			{
				name:    "prefixed review resolution trailing slash",
				inPath:  "/api/db/secondary-db/incidents/inc-42/reviews/",
				wantEsc: "/v1/db/secondary-db/incidents/inc-42/reviews/",
				field:   "resolved_by",
				dupKey:  "RESOLVED_BY",
				body:    `{"table":"LedgerEntries","row_key":"[\"e1\"]","choice":"keep_current","RESOLVED_BY":"spoof@evil"}`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, tc.inPath, strings.NewReader(tc.body))
				req.Header.Set(iapJWTHeader, "valid")
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("POST %s status = %d %s", tc.inPath, rec.Code, rec.Body.String())
				}
				m, _, esc, _, b := readGot()
				if m != http.MethodPost || esc != tc.wantEsc {
					t.Fatalf("upstream = %s %s, want POST %s", m, esc, tc.wantEsc)
				}
				var parsed map[string]any
				if err := json.Unmarshal(b, &parsed); err != nil {
					t.Fatalf("decode forwarded body: %v", err)
				}
				if parsed[tc.field] != "operator@example.com" {
					t.Errorf("%s = %v, want operator@example.com", tc.field, parsed[tc.field])
				}
				if _, exists := parsed[tc.dupKey]; exists {
					t.Errorf("expected duplicate %s removed: %v", tc.dupKey, parsed)
				}
			})
		}
	})

	t.Run("non-canonical prefixed paths do not bypass stamping", func(t *testing.T) {
		before := hits.Load()
		for _, p := range []string{
			"/api/db//incidents",
			"/api//db/secondary-db/incidents",
			"/api/db/secondary-db//incidents",
		} {
			req := httptest.NewRequest(http.MethodPost, p, strings.NewReader(`{"step_id":"s-1","flagged_by":"evil"}`))
			req.Header.Set(iapJWTHeader, "valid")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if hits.Load() != before {
				t.Fatalf("non-canonical path %s reached upstream without canonical redirect (status=%d)", p, rec.Code)
			}
		}
	})

	t.Run("unauthenticated and invalid JSON on prefixed review route fail before forwarding", func(t *testing.T) {
		before := hits.Load()
		req := httptest.NewRequest(http.MethodPost, "/api/db/secondary-db/incidents/inc-1/reviews", strings.NewReader(`{bad`))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("unauthenticated status = %d, want 401", rec.Code)
		}

		req = httptest.NewRequest(http.MethodPost, "/api/db/secondary-db/incidents/inc-1/reviews", strings.NewReader(`[]`))
		req.Header.Set(iapJWTHeader, "valid")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("invalid JSON status = %d, want 400", rec.Code)
		}

		if hits.Load() != before {
			t.Errorf("upstream hit %d times on rejected requests", hits.Load()-before)
		}
	})

	t.Run("prefixed preview and resolve routes proxy without stamping", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/db/secondary-db/preview", strings.NewReader(`{"step_id":"s-1"}`))
		req.Header.Set(iapJWTHeader, "valid")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST preview status = %d %s", rec.Code, rec.Body.String())
		}
		_, p, _, _, b := readGot()
		if p != "/v1/db/secondary-db/preview" || string(b) != `{"step_id":"s-1"}` {
			t.Errorf("preview upstream = %q body=%q", p, string(b))
		}
	})
}

// TestI6_I12_ProxyRefusesTriggersEndpoint verifies (F1) that the dashboard proxy
// refuses every request whose final rewritten upstream path targets the
// machine-to-machine triggers endpoint (/v1/triggers or /v1/db/{db}/triggers)
// for any HTTP method with 403 JSON without ever reaching the coordinator (I6, I12).
func TestI6_I12_ProxyRefusesTriggersEndpoint(t *testing.T) {
	var (
		upstreamHits atomic.Int32
		oidcCalls    atomic.Int32
		lastPathMu   sync.Mutex
		lastPath     string
	)
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		lastPathMu.Lock()
		lastPath = r.URL.Path
		lastPathMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coord.Close()

	srv, err := NewServer(Config{
		CoordinatorURL:  mustURL(t, coord.URL),
		StaticDir:       newStaticDir(t),
		AuthMode:        AuthModeIAP,
		IAPAudience:     "aud",
		CoordinatorAuth: CoordinatorAuthOIDC,
	}, ServerDeps{
		IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
			if jwt == "valid" {
				return "accounts.google.com:operator@example.com", nil
			}
			return "", errors.New("invalid")
		}),
		TokenProvider: TokenProviderFunc(func(context.Context) (string, error) {
			oidcCalls.Add(1)
			return "oidc-token", nil
		}),
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	assertForbiddenJSON := func(t *testing.T, method, target string, rec *httptest.ResponseRecorder) {
		t.Helper()
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s %s: status = %d, want 403 (body=%q)", method, target, rec.Code, rec.Body.String())
			return
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Errorf("%s %s: Content-Type = %q, want application/json", method, target, ct)
		}
		var payload map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Errorf("%s %s: body is not valid JSON error (%v): %q", method, target, err, rec.Body.String())
			return
		}
		if strings.TrimSpace(payload["error"]) == "" {
			t.Errorf("%s %s: expected non-empty error field in JSON body: %v", method, target, payload)
		}
	}

	t.Run("all HTTP methods refused on plain unprefixed and prefixed paths", func(t *testing.T) {
		methods := []string{
			http.MethodGet,
			http.MethodPost,
			http.MethodPut,
			http.MethodPatch,
			http.MethodDelete,
			http.MethodHead,
			http.MethodOptions,
		}
		paths := []string{
			"/api/triggers",
			"/api/db/secondary-db/triggers",
		}
		for _, p := range paths {
			for _, method := range methods {
				var body io.Reader
				if method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch {
					body = strings.NewReader(`{"source":"forged","mode":"contain","step_id":"s-1"}`)
				}
				req := httptest.NewRequest(method, p, body)
				req.Header.Set(iapJWTHeader, "valid")
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)
				assertForbiddenJSON(t, method, p, rec)
				assertSecurityHeaders(t, rec.Header())
			}
		}
		if got := upstreamHits.Load(); got != 0 {
			t.Fatalf("upstream received %d requests, want 0", got)
		}
		if got := oidcCalls.Load(); got != 0 {
			t.Fatalf("OIDC token provider called %d times for denied requests, want 0", got)
		}
	})

	t.Run("trailing-slash double-slash percent-encoded mixed-case-db and traversal variants refused", func(t *testing.T) {
		variants := []string{
			// Plain and query string
			"/api/triggers?source=spoof",
			"/api/db/secondary-db/triggers?source=spoof",
			// Trailing slashes
			"/api/triggers/",
			"/api/triggers///",
			"/api/db/secondary-db/triggers/",
			"/api/db/secondary-db/triggers//",
			// Double slashes
			"/api//triggers",
			"//api/triggers",
			"/api//db/secondary-db/triggers",
			"/api/db//secondary-db/triggers",
			"/api/db/secondary-db//triggers",
			"/api//db//secondary-db//triggers/",
			// Percent-encoded
			"/api/%74riggers",
			"/%61pi/triggers",
			"/%61pi/db/secondary-db/triggers",
			"/api/%64b/secondary-db/triggers",
			"/api/%64%62/secondary-db/%74riggers",
			"/api/db/secondary-db/%74riggers",
			"/api/db/secondary-db/%74riggers/",
			"/api/db/team%2Fprod/triggers",
			"/api/db/team%2Fprod/triggers/",
			"/api/db/team%2Fprod/%74riggers",
			"/api/db/secondary-db/triggers%2F",
			// Mixed-case db and triggers
			"/api/DB/secondary-db/triggers",
			"/api/Db/secondary-db/triggers",
			"/api/dB/secondary-db/triggers",
			"/api/DB/secondary-db/triggers/",
			"/api/DB/secondary-db//triggers",
			"/api/Db/team%2Fprod/%74riggers",
			"/api/Triggers",
			"/api/db/secondary-db/TRIGGERS",
			// Dot-segment traversal and subpaths
			"/api/foo/../triggers",
			"/api/db/secondary-db/foo/../triggers",
			"/api/foo/%2e%2e/triggers",
			"/api/triggers/extra",
			"/api/db/secondary-db/triggers/extra",
			// Database literally named "triggers" targeting triggers endpoint
			"/api/db/triggers/triggers",
		}
		for _, target := range variants {
			for _, method := range []string{http.MethodPost, http.MethodGet} {
				var body io.Reader
				if method == http.MethodPost {
					body = strings.NewReader(`{"source":"forged","mode":"contain","step_id":"s-1"}`)
				}
				req := httptest.NewRequest(method, target, body)
				req.Header.Set(iapJWTHeader, "valid")
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)
				assertForbiddenJSON(t, method, target, rec)
			}
		}
		if got := upstreamHits.Load(); got != 0 {
			t.Fatalf("upstream received %d requests across variants, want 0", got)
		}
		if got := oidcCalls.Load(); got != 0 {
			t.Fatalf("OIDC token provider called %d times across variants, want 0", got)
		}
	})

	t.Run("enforced directly inside proxy handler on rewritten upstream path with base path", func(t *testing.T) {
		proxy := newCoordinatorProxy(
			mustURL(t, coord.URL+"/coord-prefix"),
			&oidcRoundTripper{
				base: defaultProxyTransport(),
				tokens: TokenProviderFunc(func(context.Context) (string, error) {
					oidcCalls.Add(1)
					return "should-not-be-fetched", nil
				}),
			},
			discardLogger(),
		)
		directTargets := []string{
			"/api/triggers",
			"/api/triggers/",
			"/api//triggers",
			"/api/db/secondary-db/triggers",
			"/api/db/secondary-db/triggers/",
			"/api/db/secondary-db//triggers",
			"/api/DB/secondary-db/%74riggers",
			"/api/db/team%2Fprod/triggers",
		}
		for _, target := range directTargets {
			req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{"source":"forged","mode":"contain","step_id":"s-1"}`))
			rec := httptest.NewRecorder()
			proxy.ServeHTTP(rec, req)
			assertForbiddenJSON(t, http.MethodPost, target, rec)
		}
		if got := upstreamHits.Load(); got != 0 {
			t.Fatalf("direct proxy forwarded %d requests, want 0", got)
		}
		if got := oidcCalls.Load(); got != 0 {
			t.Fatalf("direct proxy fetched OIDC token %d times, want 0", got)
		}
	})

	t.Run("unauthenticated requests to triggers still return 401 without reaching upstream", func(t *testing.T) {
		for _, target := range []string{
			"/api/triggers",
			"/api//triggers",
			"/api/db/secondary-db/triggers",
			"/api/DB/secondary-db/triggers",
		} {
			req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{"source":"forged"}`))
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("unauthenticated POST %s = %d, want 401", target, rec.Code)
			}
		}
		if got := upstreamHits.Load(); got != 0 {
			t.Fatalf("unauthenticated trigger requests reached upstream %d times", got)
		}
	})

	t.Run("non-trigger routes naming triggers as table or db id still proxy normally", func(t *testing.T) {
		allowed := []struct {
			in      string
			wantOut string
		}{
			{"/api/tables/triggers/rows", "/v1/tables/triggers/rows"},
			{"/api/db/secondary-db/tables/triggers/rows", "/v1/db/secondary-db/tables/triggers/rows"},
			{"/api/db/triggers/overview", "/v1/db/triggers/overview"},
		}
		for _, tc := range allowed {
			req := httptest.NewRequest(http.MethodGet, tc.in, nil)
			req.Header.Set(iapJWTHeader, "valid")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s = %d %s, want 200", tc.in, rec.Code, rec.Body.String())
			}
			lastPathMu.Lock()
			got := lastPath
			lastPathMu.Unlock()
			if got != tc.wantOut {
				t.Errorf("GET %s upstream path = %q, want %q", tc.in, got, tc.wantOut)
			}
		}
	})
}

func TestOperatorHasNoSupportModeOrDeskHandler(t *testing.T) {
	noDirs := func(string) bool { return false }

	t.Run("RETCON_APP_MODE and RETCON_CONTROLLER_URL do not enable a support mode", func(t *testing.T) {
		_, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":       "support",
			"RETCON_CONTROLLER_URL": "http://controller.local:8080",
			"RETCON_IAP_DISABLED":   "true",
		}), noDirs)
		if err == nil || !strings.Contains(err.Error(), "RETCON_COORDINATOR_URL") {
			t.Fatalf("expected missing RETCON_COORDINATOR_URL error, got %v", err)
		}

		// With RETCON_COORDINATOR_URL set, static dir ignores support-mode defaults.
		cfg, err := LoadConfig(mapEnv(map[string]string{
			"RETCON_APP_MODE":        "support",
			"RETCON_COORDINATOR_URL": "http://coordinator.local:8080",
			"RETCON_IAP_DISABLED":    "true",
		}), func(p string) bool { return p == "./web/dist-support" })
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.StaticDir != "/srv/web" {
			t.Errorf("StaticDir = %q, want /srv/web (must ignore ./web/dist-support)", cfg.StaticDir)
		}
	})

	t.Run("no desk handler exists and /api/me exposes only operator fields", func(t *testing.T) {
		var gotPath string
		coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			writeError(w, http.StatusNotFound, "coordinator not found")
		}))
		defer coord.Close()

		srv, err := NewServer(Config{
			CoordinatorURL:  mustURL(t, coord.URL),
			StaticDir:       newStaticDir(t),
			AuthMode:        AuthModeIAP,
			IAPAudience:     "aud",
			CoordinatorAuth: CoordinatorAuthNone,
		}, ServerDeps{
			IAPValidator: IAPValidatorFunc(func(_ context.Context, jwt string) (string, error) {
				if jwt == "valid" {
					return "ops@example.com", nil
				}
				return "", errors.New("bad token")
			}),
			Logger: discardLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}

		// Unauthenticated /api/desk/cases returns 401.
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/desk/cases", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("unauthenticated GET /api/desk/cases = %d, want 401", rec.Code)
		}

		// Authenticated /api/desk/cases has no special desk handler (proxies as /v1/desk/cases -> coordinator 404).
		req := httptest.NewRequest(http.MethodGet, "/api/desk/cases", nil)
		req.Header.Set(iapJWTHeader, "valid")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound || gotPath != "/v1/desk/cases" {
			t.Errorf("authenticated GET /api/desk/cases = %d (upstream=%q), want 404 (/v1/desk/cases)", rec.Code, gotPath)
		}

		// /api/me contains strictly email and auth_mode (no role, dashboard_url, database_id).
		req = httptest.NewRequest(http.MethodGet, "/api/me", nil)
		req.Header.Set(iapJWTHeader, "valid")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/me = %d %s", rec.Code, rec.Body.String())
		}
		var me map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
			t.Fatal(err)
		}
		if len(me) != 2 || me["email"] != "ops@example.com" || me["auth_mode"] != "iap" {
			t.Errorf("/api/me = %v, want only email and auth_mode", me)
		}
	})
}
