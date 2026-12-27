package guard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials/idtoken"
)

// TokenProvider returns a bearer ID token string for authenticating to the coordinator.
type TokenProvider interface {
	Token(ctx context.Context) (string, error)
}

// TokenProviderFunc adapts a function to TokenProvider.
type TokenProviderFunc func(ctx context.Context) (string, error)

// Token calls f(ctx).
func (f TokenProviderFunc) Token(ctx context.Context) (string, error) {
	return f(ctx)
}

type oidcTokenProvider struct {
	tp auth.TokenProvider
}

func (p *oidcTokenProvider) Token(ctx context.Context) (string, error) {
	tok, err := p.tp.Token(ctx)
	if err != nil {
		return "", err
	}
	if tok == nil || strings.TrimSpace(tok.Value) == "" {
		return "", errors.New("guard: empty oidc id token")
	}
	return tok.Value, nil
}

// NewOIDCTokenProvider creates a cached, auto-refreshing Google OIDC ID token
// provider targeting the given coordinator audience URL.
func NewOIDCTokenProvider(audience string) (TokenProvider, error) {
	audience = strings.TrimSpace(audience)
	if audience == "" {
		return nil, errors.New("guard: oidc audience is required")
	}
	creds, err := idtoken.NewCredentials(&idtoken.Options{
		Audience: audience,
	})
	if err != nil {
		return nil, fmt.Errorf("guard: create oidc id token credentials: %w", err)
	}
	cached := auth.NewCachedTokenProvider(creds, &auth.CachedTokenProviderOptions{
		ExpireEarly: 5 * time.Minute,
	})
	return &oidcTokenProvider{tp: cached}, nil
}

// TriggerClient posts guard triggers to the Retcon coordinator.
type TriggerClient interface {
	Trigger(ctx context.Context, req TriggerRequest) (*TriggerResponse, error)
}

// CoordinatorClient implements TriggerClient over HTTP(S), targeting either
// /v1/triggers or /v1/db/<databaseID>/triggers when DatabaseID is set.
type CoordinatorClient struct {
	baseURL    string
	databaseID string
	tokens     TokenProvider
	httpClient *http.Client
}

// NewCoordinatorClient creates a TriggerClient targeting baseURL.
func NewCoordinatorClient(baseURL, databaseID string, tokens TokenProvider, httpClient *http.Client) (*CoordinatorClient, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, errors.New("guard: coordinator URL is required")
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("guard: invalid coordinator URL %q", baseURL)
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &CoordinatorClient{
		baseURL:    baseURL,
		databaseID: strings.TrimSpace(databaseID),
		tokens:     tokens,
		httpClient: httpClient,
	}, nil
}

// EndpointURL returns the trigger endpoint path resolved for this client.
func (c *CoordinatorClient) EndpointURL() string {
	if c.databaseID != "" {
		return fmt.Sprintf("%s/v1/db/%s/triggers", c.baseURL, url.PathEscape(c.databaseID))
	}
	return c.baseURL + "/v1/triggers"
}

// Trigger posts req to the coordinator's trigger endpoint and decodes the response.
func (c *CoordinatorClient) Trigger(ctx context.Context, req TriggerRequest) (*TriggerResponse, error) {
	rawBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("guard: marshal trigger request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.EndpointURL(), bytes.NewReader(rawBody))
	if err != nil {
		return nil, fmt.Errorf("guard: create trigger request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.tokens != nil {
		tok, err := c.tokens.Token(ctx)
		if err != nil {
			return nil, fmt.Errorf("guard: fetch coordinator oidc token: %w", err)
		}
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("guard: post trigger to %s: %w", c.EndpointURL(), err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("guard: read trigger response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("guard: coordinator returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	var out TriggerResponse
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, fmt.Errorf("guard: decode trigger response: %w", err)
	}
	return &out, nil
}
