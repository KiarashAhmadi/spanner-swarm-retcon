package escrow

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/auth/credentials/idtoken"
	"cloud.google.com/go/auth/httptransport"
)

const (
	// HTTPAuthNone disables outbound Authorization headers.
	HTTPAuthNone = "none"
	// HTTPAuthOIDC attaches a Google OIDC Bearer ID token for the target audience.
	HTTPAuthOIDC = "oidc"
	// HTTPAuthSecret fetches a Bearer token from Google Cloud Secret Manager.
	HTTPAuthSecret = "secret"

	defaultSecretManagerEndpoint = "https://secretmanager.googleapis.com"
	defaultSecretCacheTTL        = 5 * time.Minute
	defaultCloudPlatformScope    = "https://www.googleapis.com/auth/cloud-platform"
)

// HTTPSinkConfig configures an HTTP/REST webhook sink (M7.3).
type HTTPSinkConfig struct {
	URL      string            `json:"url"`
	Auth     string            `json:"auth,omitempty"`     // none | oidc | secret
	Audience string            `json:"audience,omitempty"` // OIDC audience (defaults to URL origin)
	Secret   string            `json:"secret,omitempty"`   // Secret Manager resource or short name
	Headers  map[string]string `json:"headers,omitempty"`
}

// OIDCTokenFunc returns a Google OIDC ID token string for audience.
type OIDCTokenFunc func(ctx context.Context, audience string) (string, error)

// SecretFetcher resolves a Secret Manager resource name to its secret payload string.
type SecretFetcher interface {
	FetchSecret(ctx context.Context, resourceName string) (string, error)
}

// SecretFetcherFunc adapts a function to SecretFetcher.
type SecretFetcherFunc func(ctx context.Context, resourceName string) (string, error)

// FetchSecret calls f(ctx, resourceName).
func (f SecretFetcherFunc) FetchSecret(ctx context.Context, resourceName string) (string, error) {
	return f(ctx, resourceName)
}

// HTTPSinkOptions supplies optional runtime dependencies for NewHTTPSinkWithConfig.
type HTTPSinkOptions struct {
	Client         *http.Client
	DefaultProject string
	TokenProvider  OIDCTokenFunc
	SecretFetcher  SecretFetcher
}

// HTTPSink delivers actions via HTTP POST with an Idempotency-Key header and
// optional OIDC or Secret Manager Bearer authentication.
type HTTPSink struct {
	url           string
	authMode      string
	audience      string
	secretName    string
	headers       map[string]string
	client        *http.Client
	tokenProvider OIDCTokenFunc
	secretFetcher SecretFetcher

	oidcMu     sync.Mutex
	oidcCached auth.TokenProvider
}

// NewHTTPSink returns an unauthenticated HTTPSink posting to url. If client is
// nil, a default client with a 15-second timeout is used.
func NewHTTPSink(targetURL string, client *http.Client) (*HTTPSink, error) {
	return NewHTTPSinkWithConfig(HTTPSinkConfig{URL: targetURL}, HTTPSinkOptions{Client: client})
}

// NewHTTPSinkWithConfig validates cfg and builds an HTTPSink supporting none,
// OIDC ID token, or Secret Manager Bearer authentication.
func NewHTTPSinkWithConfig(cfg HTTPSinkConfig, opts HTTPSinkOptions) (*HTTPSink, error) {
	targetURL := strings.TrimSpace(cfg.URL)
	if targetURL == "" {
		return nil, fmt.Errorf("http sink requires a non-empty target URL")
	}
	parsed, err := url.Parse(targetURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("http sink invalid URL %q", targetURL)
	}

	authMode := strings.ToLower(strings.TrimSpace(cfg.Auth))
	if authMode == "" {
		authMode = HTTPAuthNone
	}

	var audience, secretName string
	switch authMode {
	case HTTPAuthNone:
	case HTTPAuthOIDC:
		audience = strings.TrimSpace(cfg.Audience)
		if audience == "" {
			audience = parsed.Scheme + "://" + parsed.Host
		}
	case HTTPAuthSecret:
		secretName, err = normalizeSecretResource(cfg.Secret, opts.DefaultProject)
		if err != nil {
			return nil, fmt.Errorf("http sink secret auth: %w", err)
		}
	default:
		return nil, fmt.Errorf("http sink unsupported auth mode %q (expected none, oidc, or secret)", cfg.Auth)
	}

	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}

	var headers map[string]string
	if len(cfg.Headers) > 0 {
		headers = make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			headers[k] = v
		}
	}

	return &HTTPSink{
		url:           targetURL,
		authMode:      authMode,
		audience:      audience,
		secretName:    secretName,
		headers:       headers,
		client:        client,
		tokenProvider: opts.TokenProvider,
		secretFetcher: opts.SecretFetcher,
	}, nil
}

// Send posts req as JSON with header Idempotency-Key and configured auth.
func (s *HTTPSink) Send(ctx context.Context, req DispatchRequest) error {
	body, err := req.marshalBody()
	if err != nil {
		return fmt.Errorf("marshal dispatch request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build http request: %w", err)
	}
	for k, v := range s.headers {
		if strings.EqualFold(k, "Content-Type") || strings.EqualFold(k, "Idempotency-Key") {
			continue
		}
		if s.authMode != HTTPAuthNone && strings.EqualFold(k, "Authorization") {
			continue
		}
		httpReq.Header.Set(k, v)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", req.EffectiveIdempotencyKey())

	switch s.authMode {
	case HTTPAuthOIDC:
		tok, err := s.fetchOIDCToken(ctx)
		if err != nil {
			return fmt.Errorf("http sink fetch oidc token: %w", err)
		}
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	case HTTPAuthSecret:
		secret, err := s.fetchSecret(ctx)
		if err != nil {
			return fmt.Errorf("http sink fetch secret: %w", err)
		}
		httpReq.Header.Set("Authorization", "Bearer "+secret)
	}

	resp, err := s.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("http sink post failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("http sink returned status %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (s *HTTPSink) fetchOIDCToken(ctx context.Context) (string, error) {
	if s.tokenProvider != nil {
		tok, err := s.tokenProvider(ctx, s.audience)
		if err != nil {
			return "", err
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return "", errors.New("empty oidc token")
		}
		return tok, nil
	}

	s.oidcMu.Lock()
	tp := s.oidcCached
	if tp == nil {
		creds, err := idtoken.NewCredentials(&idtoken.Options{Audience: s.audience})
		if err != nil {
			s.oidcMu.Unlock()
			return "", fmt.Errorf("create oidc credentials: %w", err)
		}
		tp = auth.NewCachedTokenProvider(creds, &auth.CachedTokenProviderOptions{
			ExpireEarly: 5 * time.Minute,
		})
		s.oidcCached = tp
	}
	s.oidcMu.Unlock()

	tok, err := tp.Token(ctx)
	if err != nil {
		return "", err
	}
	if tok == nil || strings.TrimSpace(tok.Value) == "" {
		return "", errors.New("empty oidc id token")
	}
	return tok.Value, nil
}

func (s *HTTPSink) fetchSecret(ctx context.Context) (string, error) {
	if s.secretFetcher == nil {
		s.secretFetcher = NewGCPSecretFetcher("", nil)
	}
	val, err := s.secretFetcher.FetchSecret(ctx, s.secretName)
	if err != nil {
		return "", err
	}
	val = strings.TrimSpace(val)
	if val == "" {
		return "", fmt.Errorf("secret %q is empty", s.secretName)
	}
	return val, nil
}

// normalizeSecretResource accepts:
//   - projects/<p>/secrets/<name>/versions/<ver>
//   - projects/<p>/secrets/<name> (appends /versions/latest)
//   - <name> (uses defaultProject + /versions/latest)
func normalizeSecretResource(raw, defaultProject string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("secret name is required")
	}
	if strings.HasPrefix(s, "projects/") {
		parts := strings.Split(s, "/")
		if len(parts) == 6 && parts[0] == "projects" && parts[2] == "secrets" && parts[4] == "versions" &&
			parts[1] != "" && parts[3] != "" && parts[5] != "" {
			return s, nil
		}
		if len(parts) == 4 && parts[0] == "projects" && parts[2] == "secrets" &&
			parts[1] != "" && parts[3] != "" {
			return s + "/versions/latest", nil
		}
		return "", fmt.Errorf("invalid secret resource %q", raw)
	}
	if strings.Contains(s, "/") {
		return "", fmt.Errorf("invalid secret resource %q", raw)
	}
	proj := strings.TrimSpace(defaultProject)
	if proj == "" {
		return "", fmt.Errorf("short secret name %q requires a default project", raw)
	}
	return fmt.Sprintf("projects/%s/secrets/%s/versions/latest", proj, s), nil
}

// GCPSecretFetcher accesses Secret Manager versions over the REST API using
// Application Default Credentials, with short-lived in-memory caching.
type GCPSecretFetcher struct {
	endpoint string
	ttl      time.Duration
	now      func() time.Time

	clientMu sync.Mutex
	client   *http.Client

	cacheMu sync.Mutex
	cache   map[string]cachedSecret
}

type cachedSecret struct {
	value     string
	expiresAt time.Time
}

// NewGCPSecretFetcher creates a SecretFetcher targeting endpoint (defaults to
// https://secretmanager.googleapis.com) using client (or ADC if nil).
func NewGCPSecretFetcher(endpoint string, client *http.Client) *GCPSecretFetcher {
	endpoint = strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if endpoint == "" {
		endpoint = defaultSecretManagerEndpoint
	}
	return &GCPSecretFetcher{
		endpoint: endpoint,
		ttl:      defaultSecretCacheTTL,
		now:      time.Now,
		client:   client,
		cache:    make(map[string]cachedSecret),
	}
}

// FetchSecret retrieves and caches the secret payload for resourceName
// (projects/<p>/secrets/<name>/versions/<ver>).
func (f *GCPSecretFetcher) FetchSecret(ctx context.Context, resourceName string) (string, error) {
	now := f.now()
	f.cacheMu.Lock()
	if entry, ok := f.cache[resourceName]; ok && now.Before(entry.expiresAt) {
		f.cacheMu.Unlock()
		return entry.value, nil
	}
	f.cacheMu.Unlock()

	httpClient, err := f.httpClient()
	if err != nil {
		return "", err
	}

	reqURL := fmt.Sprintf("%s/v1/%s:access", f.endpoint, resourceName)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return "", fmt.Errorf("build secret manager request: %w", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("secret manager access failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("secret manager returned status %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}

	var decoded struct {
		Payload struct {
			Data string `json:"data"`
		} `json:"payload"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&decoded); err != nil {
		return "", fmt.Errorf("decode secret manager response: %w", err)
	}
	raw, err := base64.StdEncoding.DecodeString(decoded.Payload.Data)
	if err != nil {
		return "", fmt.Errorf("decode secret payload base64: %w", err)
	}
	val := strings.TrimRight(string(raw), "\r\n")

	f.cacheMu.Lock()
	f.cache[resourceName] = cachedSecret{
		value:     val,
		expiresAt: f.now().Add(f.ttl),
	}
	f.cacheMu.Unlock()
	return val, nil
}

func (f *GCPSecretFetcher) httpClient() (*http.Client, error) {
	f.clientMu.Lock()
	defer f.clientMu.Unlock()
	if f.client != nil {
		return f.client, nil
	}
	c, err := httptransport.NewClient(&httptransport.Options{
		DetectOpts: &credentials.DetectOptions{
			Scopes: []string{defaultCloudPlatformScope},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create secret manager adc client: %w", err)
	}
	c.Timeout = 15 * time.Second
	f.client = c
	return c, nil
}
