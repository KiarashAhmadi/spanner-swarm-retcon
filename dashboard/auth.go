package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials/idtoken"
)

const (
	iapJWTHeader         = "X-Goog-IAP-JWT-Assertion"
	serverlessAuthHeader = "X-Serverless-Authorization"
	iapJWTAlgorithm      = "ES256"
	iapIssuer            = "https://cloud.google.com/iap"
	iapEmailPrefix       = "accounts.google.com:"
	certHTTPTimeout      = 10 * time.Second
)

// IAPValidator validates a Cloud IAP JWT assertion and returns the verified email.
type IAPValidator interface {
	Validate(ctx context.Context, jwt string) (string, error)
}

// IAPValidatorFunc adapts a function to IAPValidator.
type IAPValidatorFunc func(ctx context.Context, jwt string) (string, error)

// Validate calls f(ctx, jwt).
func (f IAPValidatorFunc) Validate(ctx context.Context, jwt string) (string, error) {
	return f(ctx, jwt)
}

type payloadValidator interface {
	Validate(ctx context.Context, token, audience string) (*idtoken.Payload, error)
}

type googleIAPValidator struct {
	audience  string
	validator payloadValidator
}

// NewIAPValidator creates an IAP JWT validator backed by Google's ES256 JWK set
// (https://www.gstatic.com/iap/verify/public_key-jwk) with automatic caching.
func NewIAPValidator(audience string, opts *idtoken.ValidatorOptions) (IAPValidator, error) {
	audience = strings.TrimSpace(audience)
	if audience == "" {
		return nil, errors.New("iap audience is required")
	}
	var validatorOpts idtoken.ValidatorOptions
	if opts != nil {
		validatorOpts = *opts
	}
	if validatorOpts.Client == nil {
		validatorOpts.Client = &http.Client{
			Timeout: certHTTPTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	v, err := idtoken.NewValidator(&validatorOpts)
	if err != nil {
		return nil, fmt.Errorf("create iap validator: %w", err)
	}
	return &googleIAPValidator{
		audience:  audience,
		validator: v,
	}, nil
}

func (g *googleIAPValidator) Validate(ctx context.Context, jwt string) (string, error) {
	if g.audience == "" {
		return "", errors.New("iap audience not configured")
	}
	jwt = strings.TrimSpace(jwt)
	if jwt == "" {
		return "", errors.New("missing iap jwt assertion")
	}
	if err := requireJWTAlgorithm(jwt, iapJWTAlgorithm); err != nil {
		return "", err
	}
	payload, err := g.validator.Validate(ctx, jwt, g.audience)
	if err != nil {
		return "", fmt.Errorf("invalid iap jwt: %w", err)
	}
	if payload == nil {
		return "", errors.New("empty iap jwt payload")
	}
	if payload.Issuer != iapIssuer {
		return "", fmt.Errorf("unexpected iap jwt issuer %q", payload.Issuer)
	}
	if payload.Audience != g.audience {
		return "", errors.New("iap jwt audience mismatch")
	}
	return extractIAPEmail(payload)
}

func requireJWTAlgorithm(jwt, wantAlg string) error {
	headerSeg, rest, ok := strings.Cut(jwt, ".")
	if !ok || strings.Count(rest, ".") != 1 {
		return errors.New("invalid iap jwt format")
	}
	rawHeader, err := base64.RawURLEncoding.DecodeString(headerSeg)
	if err != nil {
		return fmt.Errorf("invalid iap jwt header encoding: %w", err)
	}
	var hdr struct {
		Alg string `json:"alg"`
	}
	if err := json.Unmarshal(rawHeader, &hdr); err != nil {
		return fmt.Errorf("invalid iap jwt header json: %w", err)
	}
	if hdr.Alg != wantAlg {
		return fmt.Errorf("unexpected iap jwt algorithm %q", hdr.Alg)
	}
	return nil
}

func extractIAPEmail(payload *idtoken.Payload) (string, error) {
	raw, ok := payload.Claims["email"]
	if !ok {
		return "", errors.New("iap jwt missing email claim")
	}
	email, ok := raw.(string)
	if !ok {
		return "", errors.New("iap jwt email claim is not a string")
	}
	email = strings.TrimPrefix(strings.TrimSpace(email), iapEmailPrefix)
	email = strings.TrimSpace(email)
	if email == "" {
		return "", errors.New("iap jwt email claim is empty")
	}
	return email, nil
}

// TokenProvider returns a bearer ID token string for outbound coordinator calls.
type TokenProvider interface {
	Token(ctx context.Context) (string, error)
}

// TokenProviderFunc adapts a function to TokenProvider.
type TokenProviderFunc func(ctx context.Context) (string, error)

// Token calls f(ctx).
func (f TokenProviderFunc) Token(ctx context.Context) (string, error) {
	return f(ctx)
}

type authTokenProvider struct {
	tp auth.TokenProvider
}

func (p *authTokenProvider) Token(ctx context.Context) (string, error) {
	tok, err := p.tp.Token(ctx)
	if err != nil {
		return "", err
	}
	if tok == nil || strings.TrimSpace(tok.Value) == "" {
		return "", errors.New("empty oidc id token")
	}
	return tok.Value, nil
}

// NewOIDCTokenProvider creates a cached, auto-refreshing Google OIDC ID token
// provider targeting the given coordinator audience URL.
func NewOIDCTokenProvider(audience string) (TokenProvider, error) {
	audience = strings.TrimSpace(audience)
	if audience == "" {
		return nil, errors.New("oidc audience is required")
	}
	creds, err := idtoken.NewCredentials(&idtoken.Options{
		Audience: audience,
	})
	if err != nil {
		return nil, fmt.Errorf("create oidc id token credentials: %w", err)
	}
	cached := auth.NewCachedTokenProvider(creds, &auth.CachedTokenProviderOptions{
		ExpireEarly: 5 * time.Minute,
	})
	return &authTokenProvider{tp: cached}, nil
}

type oidcRoundTripper struct {
	base   http.RoundTripper
	tokens TokenProvider
}

func (t *oidcRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	out := req.Clone(req.Context())
	out.Header.Del("Authorization")
	out.Header.Del(serverlessAuthHeader)
	if t.tokens != nil {
		tok, err := t.tokens.Token(req.Context())
		if err != nil {
			return nil, fmt.Errorf("fetch coordinator oidc token: %w", err)
		}
		out.Header.Set("Authorization", "Bearer "+tok)
	}
	return base.RoundTrip(out)
}
