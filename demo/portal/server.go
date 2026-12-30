package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"
	"time"
)

const (
	maxProxyBodyBytes int64 = 2 << 20 // 2 MiB

	portalUserHeader    = "X-Retcon-Portal-User"
	portalRoleHeader    = "X-Retcon-Portal-Role"
	portalRequestHeader = "X-Retcon-Portal-Request"
	portalHeaderPrefix  = "x-retcon-portal-"
)

var errSupportRouteDenied = errors.New("not found")

type emailContextKey struct{}
type roleContextKey struct{}

type supportRole string

const (
	supportRoleStaff      supportRole = roleStaff
	supportRoleSupervisor supportRole = roleSupervisor
)

// ServerDeps holds optional injectable dependencies for NewServer.
type ServerDeps struct {
	IAPValidator  IAPValidator
	TokenProvider TokenProvider
	Transport     http.RoundTripper
	Logger        *log.Logger
}

// NewServer constructs the Store Support Portal HTTP handler combining health,
// IAP/dev auth, strict role-gated reverse proxying to the support controller,
// CSRF/Origin checks on POSTs, and SPA static serving.
func NewServer(cfg Config, deps ServerDeps) (http.Handler, error) {
	if cfg.ControllerURL == nil {
		return nil, errors.New("controller URL is required")
	}
	if cfg.AuthMode == AuthModeIAP && deps.IAPValidator == nil {
		return nil, errors.New("IAP validator is required when auth mode is iap")
	}
	if cfg.AuthMode != AuthModeIAP && cfg.AuthMode != AuthModeDev {
		return nil, fmt.Errorf("unsupported auth mode %q", cfg.AuthMode)
	}
	if cfg.AuthMode == AuthModeDev && strings.TrimSpace(cfg.DevUser) == "" {
		return nil, errors.New("dev user is required when auth mode is dev")
	}
	devRole := strings.ToLower(strings.TrimSpace(cfg.DevRole))
	if devRole == "" {
		devRole = roleStaff
	}
	if devRole != roleStaff && devRole != roleSupervisor {
		return nil, fmt.Errorf("invalid dev role %q", cfg.DevRole)
	}
	if devRole == roleSupervisor && cfg.AuthMode != AuthModeDev {
		return nil, errors.New("dev role supervisor is only allowed in dev auth mode")
	}
	cfg.DevRole = devRole

	if strings.TrimSpace(cfg.DatabaseID) == "" {
		cfg.DatabaseID = defaultDatabaseID
	}
	if cfg.CoordinatorAuth == CoordinatorAuthOIDC && deps.TokenProvider == nil {
		return nil, errors.New("OIDC token provider is required when upstream auth is oidc")
	}

	// Normalize supervisor email set defensively for callers constructing Config directly.
	supervisors := make(map[string]struct{}, len(cfg.SupervisorUsers))
	for k := range cfg.SupervisorUsers {
		clean := strings.ToLower(strings.TrimSpace(k))
		if clean != "" {
			supervisors[clean] = struct{}{}
		}
	}
	cfg.SupervisorUsers = supervisors

	logger := deps.Logger
	if logger == nil {
		logger = log.Default()
	}

	baseTransport := deps.Transport
	if baseTransport == nil {
		baseTransport = defaultProxyTransport()
	}

	var transport http.RoundTripper = baseTransport
	if cfg.CoordinatorAuth == CoordinatorAuthOIDC {
		transport = &oidcRoundTripper{
			base:   baseTransport,
			tokens: deps.TokenProvider,
		}
	}

	s := &server{
		cfg:       cfg,
		validator: deps.IAPValidator,
		logger:    logger,
		staticFS:  http.Dir(cfg.StaticDir),
		proxy:     newSupportProxy(cfg.ControllerURL, transport, logger),
	}

	return securityHeadersMiddleware(http.HandlerFunc(s.serveHTTP)), nil
}

type server struct {
	cfg       Config
	validator IAPValidator
	logger    *log.Logger
	staticFS  http.Dir
	proxy     *httputil.ReverseProxy
}

func defaultProxyTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 60 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

func (s *server) resolveRole(email string) supportRole {
	if s.cfg.AuthMode == AuthModeDev && s.cfg.DevRole == roleSupervisor {
		return supportRoleSupervisor
	}
	if _, ok := s.cfg.SupervisorUsers[strings.ToLower(strings.TrimSpace(email))]; ok {
		return supportRoleSupervisor
	}
	return supportRoleStaff
}

func (s *server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	// Reject path traversal, double slashes, or encoded slash bypasses before
	// any ServeMux canonicalization could rewrite or redirect the request.
	rawPath := r.URL.RawPath
	inPath := r.URL.Path
	if rawPath == "" {
		rawPath = inPath
	}

	if inPath == "/health" && !hasPathAnomaly(inPath, rawPath) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		s.handleHealth(w, r)
		return
	}

	if isAPILikePath(inPath, rawPath) {
		s.requireAuth(http.HandlerFunc(s.handleAPI)).ServeHTTP(w, r)
		return
	}

	if hasPathAnomaly(inPath, rawPath) {
		writeError(w, http.StatusBadRequest, "invalid request path")
		return
	}

	s.handleSPA(w, r)
}

func (s *server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var email string
		switch s.cfg.AuthMode {
		case AuthModeDev:
			email = s.cfg.DevUser
		case AuthModeIAP:
			jwt := strings.TrimSpace(r.Header.Get(iapJWTHeader))
			if jwt == "" {
				writeError(w, http.StatusUnauthorized, "missing IAP authentication header")
				return
			}
			verified, err := s.validator.Validate(r.Context(), jwt)
			if err != nil {
				s.logger.Printf("portal: iap validation failed path=%s err=%v", r.URL.Path, err)
				writeError(w, http.StatusUnauthorized, "invalid IAP authentication header")
				return
			}
			verified = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(verified), iapEmailPrefix))
			if verified == "" {
				writeError(w, http.StatusUnauthorized, "missing email in IAP token")
				return
			}
			email = verified
		default:
			writeError(w, http.StatusUnauthorized, "authentication not configured")
			return
		}
		ctx := context.WithValue(r.Context(), emailContextKey{}, email)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func verifiedEmail(ctx context.Context) string {
	email, _ := ctx.Value(emailContextKey{}).(string)
	return email
}

func (s *server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) handleAPI(w http.ResponseWriter, r *http.Request) {
	inPath := r.URL.Path
	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = inPath
	}
	if hasPathAnomaly(inPath, rawPath) {
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	email := verifiedEmail(r.Context())
	if email == "" {
		writeError(w, http.StatusUnauthorized, "unauthenticated")
		return
	}
	role := s.resolveRole(email)

	if inPath == "/api/me" {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		dashboardURL := ""
		if s.cfg.DashboardURL != nil {
			dashboardURL = s.cfg.DashboardURL.String()
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, map[string]string{
			"email":         email,
			"role":          string(role),
			"auth_mode":     string(s.cfg.AuthMode),
			"dashboard_url": dashboardURL,
			"database_id":   s.cfg.DatabaseID,
		})
		return
	}

	route, allowedMethods := matchSupportRoute(r.Method, inPath)
	if len(allowedMethods) == 0 {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	if route == nil {
		w.Header().Set("Allow", strings.Join(allowedMethods, ", "))
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	if r.Method == http.MethodPost {
		if !isOriginAllowed(r) {
			writeError(w, http.StatusForbidden, "origin does not match host")
			return
		}
		if !hasAllowedPostHeader(r) {
			writeError(w, http.StatusUnsupportedMediaType, "application/json or X-Retcon-Portal-Request header required")
			return
		}
		if r.ContentLength > maxProxyBodyBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxProxyBodyBytes)
		}
	}

	if route.supervisorOnly && role != supportRoleSupervisor {
		writeError(w, http.StatusForbidden, "supervisor role required")
		return
	}

	ctx := context.WithValue(r.Context(), roleContextKey{}, role)
	s.proxy.ServeHTTP(w, r.WithContext(ctx))
}

type matchedSupportRoute struct {
	supervisorOnly bool
}

// matchSupportRoute checks whether path matches the strict /api/desk/* allowlist.
// Returns (matchedRoute, allowedMethods). When allowedMethods is empty, the path is
// not in the allowlist at all (404). When matchedRoute is nil and allowedMethods is
// non-empty, the path exists but method is not allowed (405).
func matchSupportRoute(method, inPath string) (*matchedSupportRoute, []string) {
	if !strings.HasPrefix(inPath, "/api/desk/") {
		return nil, nil
	}
	rest := strings.TrimPrefix(inPath, "/api/desk/")
	if rest == "" || strings.HasSuffix(rest, "/") {
		return nil, nil
	}
	segs := strings.Split(rest, "/")
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return nil, nil
		}
	}

	check := func(allow []string, supervisorPost bool) (*matchedSupportRoute, []string) {
		for _, m := range allow {
			if m == method {
				return &matchedSupportRoute{supervisorOnly: supervisorPost && method == http.MethodPost}, allow
			}
		}
		return nil, allow
	}

	switch len(segs) {
	case 1:
		switch segs[0] {
		case "overview", "agents", "activity", "orders":
			return check([]string{http.MethodGet}, false)
		case "cases":
			return check([]string{http.MethodGet, http.MethodPost}, false)
		case "runs":
			return check([]string{http.MethodGet, http.MethodPost}, true)
		}
	case 2:
		if segs[0] == "cases" {
			return check([]string{http.MethodGet}, false)
		}
	case 3:
		if segs[0] == "cases" {
			switch segs[2] {
			case "take-over", "release", "notes", "resolve":
				return check([]string{http.MethodPost}, false)
			}
		}
		if segs[0] == "runs" {
			switch segs[2] {
			case "stop", "archive", "human-overlap", "release-paused":
				return check([]string{http.MethodPost}, true)
			}
		}
	}
	return nil, nil
}

func splitCleanSegments(p string, unescape bool) []string {
	parts := strings.Split(p, "/")
	segs := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		seg := part
		if unescape {
			if decoded, err := url.PathUnescape(part); err == nil {
				seg = decoded
			}
		}
		if seg == "." {
			continue
		}
		if seg == ".." {
			if len(segs) > 0 {
				segs = segs[:len(segs)-1]
			}
			continue
		}
		segs = append(segs, seg)
	}
	return segs
}

func isAPILikePath(inPath, rawPath string) bool {
	if inPath == "/api" || strings.HasPrefix(inPath, "/api/") {
		return true
	}
	if rawPath == "/api" || strings.HasPrefix(rawPath, "/api/") {
		return true
	}
	clean := path.Clean("/" + inPath)
	if clean == "/api" || strings.HasPrefix(clean, "/api/") {
		return true
	}
	if segs := splitCleanSegments(rawPath, true); len(segs) > 0 && strings.EqualFold(segs[0], "api") {
		return true
	}
	if unescaped, err := url.PathUnescape(rawPath); err == nil {
		if segs := splitCleanSegments(unescaped, false); len(segs) > 0 && strings.EqualFold(segs[0], "api") {
			return true
		}
	}
	return false
}

func hasPathAnomaly(inPath, rawPath string) bool {
	if !strings.HasPrefix(inPath, "/") {
		return true
	}
	for _, s := range []string{inPath, rawPath} {
		lower := strings.ToLower(s)
		if strings.Contains(s, "//") ||
			strings.Contains(s, "\\") ||
			strings.Contains(s, "\x00") ||
			strings.Contains(lower, "%2f") ||
			strings.Contains(lower, "%5c") ||
			strings.Contains(lower, "%00") ||
			strings.Contains(lower, "%2e") {
			return true
		}
		for _, seg := range strings.Split(s, "/") {
			if seg == "." || seg == ".." {
				return true
			}
		}
	}
	if inPath != "/" && strings.HasSuffix(inPath, "/") {
		return true
	}
	if path.Clean(inPath) != inPath {
		return true
	}
	return false
}

func isOriginAllowed(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, strings.TrimSpace(r.Host))
}

func hasAllowedPostHeader(r *http.Request) bool {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if ct == "application/json" || strings.HasPrefix(ct, "application/json;") || strings.HasPrefix(ct, "application/json ") {
		return true
	}
	return strings.TrimSpace(r.Header.Get(portalRequestHeader)) == "1"
}

func stripProxyAuthHeaders(h http.Header) {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	for _, k := range keys {
		lower := strings.ToLower(k)
		if lower == "authorization" ||
			lower == "x-serverless-authorization" ||
			lower == "proxy-authorization" ||
			lower == "cookie" ||
			strings.HasPrefix(lower, "x-goog-") {
			delete(h, k)
		}
	}
}

func stripPortalHeaders(h http.Header) {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	for _, k := range keys {
		if strings.HasPrefix(strings.ToLower(k), portalHeaderPrefix) {
			delete(h, k)
		}
	}
}

func newSupportProxy(targetURL *url.URL, transport http.RoundTripper, logger *log.Logger) *httputil.ReverseProxy {
	target := *targetURL
	basePath := strings.TrimRight(target.Path, "/")
	baseRawPath := strings.TrimRight(target.RawPath, "/")

	guarded := &supportAllowlistRoundTripper{
		base:     transport,
		basePath: basePath,
	}

	return &httputil.ReverseProxy{
		Transport:     guarded,
		FlushInterval: -1,
		ErrorLog:      logger,
		Rewrite: func(pr *httputil.ProxyRequest) {
			inPath := pr.In.URL.Path
			inRawPath := pr.In.URL.RawPath

			pr.SetURL(&target)
			pr.Out.URL.Path = basePath + inPath
			if baseRawPath != "" || inRawPath != "" {
				bp := baseRawPath
				if bp == "" {
					bp = basePath
				}
				ip := inRawPath
				if ip == "" {
					ip = inPath
				}
				pr.Out.URL.RawPath = bp + ip
			} else {
				pr.Out.URL.RawPath = ""
			}
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.SetXForwarded()

			// Strip browser-supplied credentials, Google/IAP/Cloud Run proxy auth
			// headers (including X-Serverless-Authorization), and any spoofed
			// X-Retcon-Portal-* headers before stamping verified identity and role.
			// Idempotency-Key is preserved.
			stripProxyAuthHeaders(pr.Out.Header)
			stripPortalHeaders(pr.Out.Header)

			email := verifiedEmail(pr.In.Context())
			role, _ := pr.In.Context().Value(roleContextKey{}).(supportRole)
			if role == "" {
				role = supportRoleStaff
			}
			pr.Out.Header.Set(portalUserHeader, email)
			pr.Out.Header.Set(portalRoleHeader, string(role))
		},
		ModifyResponse: func(resp *http.Response) error {
			// Ensure security headers set by securityHeadersMiddleware are not
			// duplicated or overridden by upstream headers.
			resp.Header.Del("X-Content-Type-Options")
			resp.Header.Del("Referrer-Policy")
			resp.Header.Del("X-Frame-Options")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			if errors.Is(err, errSupportRouteDenied) {
				writeError(w, http.StatusNotFound, "not found")
				return
			}
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
			logger.Printf("portal: controller proxy error method=%s path=%s err=%v", r.Method, r.URL.Path, err)
			writeError(w, http.StatusBadGateway, "controller unreachable")
		},
	}
}

type supportAllowlistRoundTripper struct {
	base     http.RoundTripper
	basePath string
}

func (rt *supportAllowlistRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	relPath := req.URL.Path
	if rt.basePath != "" {
		relPath = strings.TrimPrefix(relPath, rt.basePath)
	}
	rawPath := req.URL.RawPath
	if rawPath != "" && rt.basePath != "" {
		rawPath = strings.TrimPrefix(rawPath, rt.basePath)
	}
	if rawPath == "" {
		rawPath = relPath
	}
	if hasPathAnomaly(relPath, rawPath) {
		return nil, errSupportRouteDenied
	}
	if matched, _ := matchSupportRoute(req.Method, relPath); matched == nil {
		return nil, errSupportRouteDenied
	}
	return rt.base.RoundTrip(req)
}

func (s *server) handleSPA(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	clean := path.Clean("/" + r.URL.Path)
	if clean != "/" && clean != "/index.html" {
		if f, err := s.staticFS.Open(clean); err == nil {
			defer func() { _ = f.Close() }()
			if info, statErr := f.Stat(); statErr == nil && !info.IsDir() {
				switch {
				case strings.HasPrefix(clean, "/assets/"):
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				case strings.HasSuffix(clean, ".html"):
					w.Header().Set("Cache-Control", "no-cache")
				default:
					w.Header().Set("Cache-Control", "public, max-age=3600")
				}
				http.ServeContent(w, r, info.Name(), info.ModTime(), f)
				return
			}
		}
	}

	idx, err := s.staticFS.Open("/index.html")
	if err != nil {
		writeError(w, http.StatusNotFound, "portal assets not found")
		return
	}
	defer func() { _ = idx.Close() }()

	info, err := idx.Stat()
	if err != nil || info.IsDir() {
		writeError(w, http.StatusNotFound, "portal assets not found")
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeContent(w, r, info.Name(), info.ModTime(), idx)
}

func securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "strict-origin-when-cross-origin")
		h.Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
