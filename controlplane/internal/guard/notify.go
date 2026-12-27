package guard

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
)

// ChannelType identifies the alert webhook payload format.
type ChannelType string

const (
	ChannelSlack     ChannelType = "slack"
	ChannelPagerDuty ChannelType = "pagerduty"
	ChannelWebhook   ChannelType = "webhook"

	defaultPagerDutyEventsURL   = "https://events.pagerduty.com/v2/enqueue"
	defaultSecretManagerBaseURL = "https://secretmanager.googleapis.com"
	secretCacheTTL              = 5 * time.Minute
)

// ChannelConfig maps a symbolic alert channel name (from GuardRules.AlertChannels)
// to an outbound destination. Webhook URLs and routing keys live in env vars or
// Secret Manager references rather than in Spanner.
type ChannelConfig struct {
	Type       ChannelType `json:"type"`
	URL        string      `json:"url,omitempty"`
	Secret     string      `json:"secret,omitempty"`
	RoutingKey string      `json:"routing_key,omitempty"`
}

// AlertPayload is the canonical event delivered to configured alert channels.
type AlertPayload struct {
	AlertID        string               `json:"alert_id"`
	DedupeKey      string               `json:"dedupe_key"`
	Kind           string               `json:"kind"`
	Severity       string               `json:"severity"`
	Source         string               `json:"source"`
	Mode           string               `json:"mode"`
	StepID         string               `json:"step_id"`
	IncidentID     string               `json:"incident_id,omitempty"`
	Reason         string               `json:"reason,omitempty"`
	FiredAt        time.Time            `json:"fired_at"`
	PreviewSummary *resolve.PlanSummary `json:"preview_summary,omitempty"`
}

// AlertPayloadFromTrigger builds an AlertPayload from a TriggerResponse.
func AlertPayloadFromTrigger(resp *TriggerResponse, reason, severity string) AlertPayload {
	p := AlertPayload{
		AlertID:   resp.AlertID,
		DedupeKey: resp.AlertID,
		Kind:      AlertKindGuardBreach,
		Severity:  severity,
		Source:    resp.Source,
		Mode:      resp.Mode,
		StepID:    resp.StepID,
		Reason:    reason,
		FiredAt:   resp.FiredAt.UTC(),
	}
	if p.DedupeKey == "" {
		p.DedupeKey = DeterministicAlertID(resp.Source, resp.DedupeKey)
		p.AlertID = p.DedupeKey
	}
	if resp.Incident != nil {
		p.IncidentID = resp.Incident.IncidentID
	}
	if resp.Preview != nil {
		s := resp.Preview.Summary
		p.PreviewSummary = &s
	}
	return p
}

// SecretResolver fetches a secret payload string from a Secret Manager resource
// name (e.g. "projects/my-proj/secrets/slack-url/versions/latest").
type SecretResolver interface {
	AccessSecret(ctx context.Context, name string) (string, error)
}

// SecretResolverFunc adapts a function to SecretResolver.
type SecretResolverFunc func(ctx context.Context, name string) (string, error)

// AccessSecret calls f(ctx, name).
func (f SecretResolverFunc) AccessSecret(ctx context.Context, name string) (string, error) {
	return f(ctx, name)
}

type cachedSecret struct {
	value     string
	expiresAt time.Time
}

// GoogleSecretResolver accesses Google Cloud Secret Manager over HTTPS using
// Application Default Credentials (cloud.google.com/go/auth).
type GoogleSecretResolver struct {
	baseURL    string
	httpClient *http.Client
	tokens     auth.TokenProvider

	mu    sync.Mutex
	cache map[string]cachedSecret
}

// NewGoogleSecretResolver builds a Secret Manager resolver backed by ADC.
func NewGoogleSecretResolver(httpClient *http.Client) (*GoogleSecretResolver, error) {
	creds, err := credentials.DetectDefault(&credentials.DetectOptions{
		Scopes: []string{"https://www.googleapis.com/auth/cloud-platform"},
	})
	if err != nil {
		return nil, fmt.Errorf("guard: detect ADC for secret manager: %w", err)
	}
	cached := auth.NewCachedTokenProvider(creds, &auth.CachedTokenProviderOptions{
		ExpireEarly: 2 * time.Minute,
	})
	return newGoogleSecretResolverWithDeps(defaultSecretManagerBaseURL, httpClient, cached), nil
}

func newGoogleSecretResolverWithDeps(baseURL string, httpClient *http.Client, tokens auth.TokenProvider) *GoogleSecretResolver {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &GoogleSecretResolver{
		baseURL:    strings.TrimRight(baseURL, "/"),
		httpClient: httpClient,
		tokens:     tokens,
		cache:      make(map[string]cachedSecret),
	}
}

// AccessSecret fetches and caches a Secret Manager version payload.
func (r *GoogleSecretResolver) AccessSecret(ctx context.Context, name string) (string, error) {
	name = normalizeSecretResource(name)
	if name == "" {
		return "", errors.New("guard: empty secret resource name")
	}

	r.mu.Lock()
	if entry, ok := r.cache[name]; ok && time.Now().Before(entry.expiresAt) {
		r.mu.Unlock()
		return entry.value, nil
	}
	r.mu.Unlock()

	endpoint := fmt.Sprintf("%s/v1/%s:access", r.baseURL, name)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", fmt.Errorf("guard: build secret request: %w", err)
	}
	if r.tokens != nil {
		tok, err := r.tokens.Token(ctx)
		if err != nil {
			return "", fmt.Errorf("guard: fetch oauth token for secret manager: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+tok.Value)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("guard: access secret %q: %w", name, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", fmt.Errorf("guard: read secret response %q: %w", name, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("guard: secret manager status %d for %q: %s", resp.StatusCode, name, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Payload struct {
			Data string `json:"data"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("guard: decode secret response %q: %w", name, err)
	}
	decoded, err := base64.StdEncoding.DecodeString(parsed.Payload.Data)
	if err != nil {
		return "", fmt.Errorf("guard: decode base64 secret %q: %w", name, err)
	}
	val := strings.TrimSpace(string(decoded))

	r.mu.Lock()
	r.cache[name] = cachedSecret{value: val, expiresAt: time.Now().Add(secretCacheTTL)}
	r.mu.Unlock()
	return val, nil
}

func isSecretResource(v string) bool {
	return strings.HasPrefix(v, "projects/") && strings.Contains(v, "/secrets/")
}

func normalizeSecretResource(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if isSecretResource(v) && !strings.Contains(v, "/versions/") {
		return strings.TrimRight(v, "/") + "/versions/latest"
	}
	return v
}

// Notifier delivers alert payloads to Slack, PagerDuty Events v2, and generic
// JSON webhook channels resolved from environment variables or Secret Manager.
type Notifier struct {
	channels          map[string]ChannelConfig
	getenv            func(string) string
	secrets           SecretResolver
	httpClient        *http.Client
	pagerDutyBaseURL  string
	retryBaseInterval time.Duration
	maxAttempts       int
}

// NotifierOption configures a Notifier.
type NotifierOption func(*Notifier)

// WithSecretResolver sets a custom SecretResolver (used in unit tests).
func WithSecretResolver(sr SecretResolver) NotifierOption {
	return func(n *Notifier) {
		n.secrets = sr
	}
}

// WithNotifierHTTPClient sets the HTTP client used for outbound webhooks.
func WithNotifierHTTPClient(c *http.Client) NotifierOption {
	return func(n *Notifier) {
		if c != nil {
			n.httpClient = c
		}
	}
}

// WithPagerDutyURL overrides the PagerDuty Events v2 endpoint (for unit tests).
func WithPagerDutyURL(u string) NotifierOption {
	return func(n *Notifier) {
		if strings.TrimSpace(u) != "" {
			n.pagerDutyBaseURL = strings.TrimSpace(u)
		}
	}
}

// NewNotifierFromEnv loads alert channel mappings from RETCON_ALERT_CHANNELS_JSON
// and resolves per-channel RETCON_ALERT_CHANNEL_<NAME> env vars on demand.
func NewNotifierFromEnv(getenv func(string) string, opts ...NotifierOption) (*Notifier, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	channels := make(map[string]ChannelConfig)
	if rawJSON := strings.TrimSpace(getenv("RETCON_ALERT_CHANNELS_JSON")); rawJSON != "" {
		var parsed map[string]ChannelConfig
		if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
			return nil, fmt.Errorf("guard: parse RETCON_ALERT_CHANNELS_JSON: %w", err)
		}
		for name, cfg := range parsed {
			cfg.Type = normalizeChannelType(cfg.Type)
			channels[name] = cfg
		}
	}

	pdURL := strings.TrimSpace(getenv("RETCON_PAGERDUTY_EVENTS_URL"))
	if pdURL == "" {
		pdURL = defaultPagerDutyEventsURL
	}

	n := &Notifier{
		channels:          channels,
		getenv:            getenv,
		httpClient:        &http.Client{Timeout: 10 * time.Second},
		pagerDutyBaseURL:  pdURL,
		retryBaseInterval: 200 * time.Millisecond,
		maxAttempts:       3,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(n)
		}
	}
	return n, nil
}

// NewNotifier constructs a Notifier with an explicit channel map.
func NewNotifier(channels map[string]ChannelConfig, opts ...NotifierOption) *Notifier {
	copied := make(map[string]ChannelConfig, len(channels))
	for k, v := range channels {
		v.Type = normalizeChannelType(v.Type)
		copied[k] = v
	}
	n := &Notifier{
		channels:          copied,
		httpClient:        &http.Client{Timeout: 10 * time.Second},
		pagerDutyBaseURL:  defaultPagerDutyEventsURL,
		retryBaseInterval: 200 * time.Millisecond,
		maxAttempts:       3,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(n)
		}
	}
	return n
}

// Notify delivers payload to each named channel with at-least-once retries and
// a stable dedupe key. Returns a combined error if any channel fails.
func (n *Notifier) Notify(ctx context.Context, channelNames []string, payload AlertPayload) error {
	var errs []error
	for _, rawName := range channelNames {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}
		cfg, ok, err := n.lookupChannel(name)
		if err != nil {
			errs = append(errs, fmt.Errorf("channel %q: %w", name, err))
			continue
		}
		if !ok {
			errs = append(errs, fmt.Errorf("channel %q: not configured in environment", name))
			continue
		}
		if err := n.deliverOne(ctx, name, cfg, payload); err != nil {
			errs = append(errs, fmt.Errorf("channel %q: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func (n *Notifier) lookupChannel(name string) (ChannelConfig, bool, error) {
	if cfg, ok := n.channels[name]; ok {
		return cfg, true, nil
	}
	if n.getenv == nil {
		return ChannelConfig{}, false, nil
	}
	envKey := "RETCON_ALERT_CHANNEL_" + normalizeEnvSegment(name)
	raw := strings.TrimSpace(n.getenv(envKey))
	if raw == "" {
		return ChannelConfig{}, false, nil
	}
	cfg, err := parseChannelSpec(raw)
	if err != nil {
		return ChannelConfig{}, false, fmt.Errorf("invalid %s: %w", envKey, err)
	}
	return cfg, true, nil
}

func (n *Notifier) deliverOne(ctx context.Context, name string, cfg ChannelConfig, payload AlertPayload) error {
	chType := normalizeChannelType(cfg.Type)

	var (
		endpoint string
		bodyObj  any
	)

	switch chType {
	case ChannelSlack:
		targetURL, err := n.resolveTargetValue(ctx, cfg.URL, cfg.Secret)
		if err != nil {
			return err
		}
		endpoint = targetURL
		bodyObj = buildSlackPayload(payload)

	case ChannelPagerDuty:
		routingKey, err := n.resolveTargetValue(ctx, cfg.RoutingKey, cfg.Secret)
		if err != nil {
			return err
		}
		endpoint = strings.TrimSpace(cfg.URL)
		if endpoint == "" {
			endpoint = n.pagerDutyBaseURL
		}
		bodyObj = buildPagerDutyPayload(routingKey, payload)

	case ChannelWebhook:
		targetURL, err := n.resolveTargetValue(ctx, cfg.URL, cfg.Secret)
		if err != nil {
			return err
		}
		endpoint = targetURL
		bodyObj = payload

	default:
		return fmt.Errorf("unsupported channel type %q for %q", cfg.Type, name)
	}

	rawBody, err := json.Marshal(bodyObj)
	if err != nil {
		return fmt.Errorf("marshal alert payload: %w", err)
	}

	var lastErr error
	attempts := n.maxAttempts
	if attempts < 1 {
		attempts = 1
	}
	for attempt := 1; attempt <= attempts; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawBody))
		if err != nil {
			return fmt.Errorf("build webhook request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if payload.DedupeKey != "" {
			req.Header.Set("Idempotency-Key", payload.DedupeKey)
			req.Header.Set("X-Retcon-Dedupe-Key", payload.DedupeKey)
		}

		resp, err := n.httpClient.Do(req)
		if err == nil {
			respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
			lastErr = fmt.Errorf("webhook returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
			if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
				return lastErr
			}
		} else {
			lastErr = err
		}

		if attempt < attempts {
			wait := n.retryBaseInterval * time.Duration(1<<(attempt-1))
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

func (n *Notifier) resolveTargetValue(ctx context.Context, direct, secretRef string) (string, error) {
	direct = strings.TrimSpace(direct)
	secretRef = strings.TrimSpace(secretRef)
	if secretRef == "" && isSecretResource(direct) {
		secretRef = direct
		direct = ""
	}
	if secretRef != "" {
		if n.secrets == nil {
			sr, err := NewGoogleSecretResolver(n.httpClient)
			if err != nil {
				return "", err
			}
			n.secrets = sr
		}
		val, err := n.secrets.AccessSecret(ctx, secretRef)
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(val) == "" {
			return "", fmt.Errorf("secret %q resolved to empty value", secretRef)
		}
		return strings.TrimSpace(val), nil
	}
	if direct == "" {
		return "", errors.New("missing channel target URL/routing key and secret")
	}
	return direct, nil
}

func buildSlackPayload(p AlertPayload) map[string]any {
	incidentText := p.IncidentID
	if incidentText == "" {
		incidentText = "n/a (preview)"
	}
	summaryText := fmt.Sprintf(
		"[Retcon Guard] %s %s trigger from %s on step %s: %s",
		p.Severity,
		p.Mode,
		p.Source,
		p.StepID,
		p.Reason,
	)
	return map[string]any{
		"text": summaryText,
		"blocks": []map[string]any{
			{
				"type": "header",
				"text": map[string]any{
					"type": "plain_text",
					"text": fmt.Sprintf("Retcon Guard Alert: %s", p.Source),
				},
			},
			{
				"type": "section",
				"fields": []map[string]any{
					{"type": "mrkdwn", "text": fmt.Sprintf("*Mode:* `%s`", p.Mode)},
					{"type": "mrkdwn", "text": fmt.Sprintf("*Severity:* `%s`", p.Severity)},
					{"type": "mrkdwn", "text": fmt.Sprintf("*Step ID:* `%s`", p.StepID)},
					{"type": "mrkdwn", "text": fmt.Sprintf("*Incident:* `%s`", incidentText)},
				},
			},
			{
				"type": "section",
				"text": map[string]any{
					"type": "mrkdwn",
					"text": fmt.Sprintf("*Reason:* %s", p.Reason),
				},
			},
		},
		"retcon_dedupe_key": p.DedupeKey,
	}
}

func buildPagerDutyPayload(routingKey string, p AlertPayload) map[string]any {
	pdSeverity := "error"
	switch strings.ToUpper(p.Severity) {
	case SeverityCritical:
		pdSeverity = "critical"
	case SeverityHigh:
		pdSeverity = "error"
	case SeverityMedium:
		pdSeverity = "warning"
	case SeverityLow:
		pdSeverity = "info"
	}

	custom := map[string]any{
		"alert_id":    p.AlertID,
		"source":      p.Source,
		"mode":        p.Mode,
		"step_id":     p.StepID,
		"incident_id": p.IncidentID,
		"dedupe_key":  p.DedupeKey,
		"reason":      p.Reason,
	}
	if p.PreviewSummary != nil {
		custom["preview_summary"] = p.PreviewSummary
	}

	ts := p.FiredAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	return map[string]any{
		"routing_key":  routingKey,
		"event_action": "trigger",
		"dedup_key":    p.DedupeKey,
		"payload": map[string]any{
			"summary":        fmt.Sprintf("[Retcon Guard] %s: %s (step %s)", p.Source, p.Reason, p.StepID),
			"source":         "retcon-guard:" + p.Source,
			"severity":       pdSeverity,
			"timestamp":      ts.UTC().Format(time.RFC3339),
			"custom_details": custom,
		},
	}
}

func parseChannelSpec(raw string) (ChannelConfig, error) {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		return ChannelConfig{Type: ChannelWebhook, URL: raw}, nil
	}
	prefix, rest, ok := strings.Cut(raw, ":")
	if !ok || strings.TrimSpace(rest) == "" {
		return ChannelConfig{}, fmt.Errorf("expected <type>:<url-or-secret> or https:// URL, got %q", raw)
	}
	rest = strings.TrimSpace(rest)
	chType := normalizeChannelType(ChannelType(prefix))
	switch chType {
	case ChannelSlack, ChannelWebhook:
		if isSecretResource(rest) {
			return ChannelConfig{Type: chType, Secret: rest}, nil
		}
		return ChannelConfig{Type: chType, URL: rest}, nil
	case ChannelPagerDuty:
		if isSecretResource(rest) {
			return ChannelConfig{Type: chType, Secret: rest}, nil
		}
		return ChannelConfig{Type: chType, RoutingKey: rest}, nil
	default:
		return ChannelConfig{}, fmt.Errorf("unsupported channel type %q", prefix)
	}
}

func normalizeChannelType(t ChannelType) ChannelType {
	switch strings.ToLower(strings.TrimSpace(string(t))) {
	case "slack":
		return ChannelSlack
	case "pagerduty", "pd":
		return ChannelPagerDuty
	case "", "webhook", "json", "http":
		return ChannelWebhook
	default:
		return ChannelType(strings.ToLower(strings.TrimSpace(string(t))))
	}
}

func normalizeEnvSegment(name string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(strings.TrimSpace(name)) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
