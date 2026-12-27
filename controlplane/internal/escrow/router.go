package escrow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"google.golang.org/api/option"
)

// ErrNoCompensationSink is returned when SendCompensation is called for an
// ActionType that has no CompensationSinkType configured in retcon.EscrowPolicies.
var ErrNoCompensationSink = errors.New("escrow: no compensation sink configured for action type")

// EscrowPolicy represents one row from retcon.EscrowPolicies.
type EscrowPolicy struct {
	ActionType             string
	RiskTier               string
	HoldSeconds            int64
	SinkType               string
	SinkConfig             json.RawMessage
	CompensationSinkType   string
	CompensationSinkConfig json.RawMessage
	HoldRules              []HoldRule
}

// PolicyLoader loads all retcon.EscrowPolicies rows for the Router cache.
type PolicyLoader interface {
	LoadEscrowPolicies(ctx context.Context) (map[string]EscrowPolicy, error)
}

// PolicyLoaderFunc adapts a function to PolicyLoader.
type PolicyLoaderFunc func(ctx context.Context) (map[string]EscrowPolicy, error)

// LoadEscrowPolicies calls f(ctx).
func (f PolicyLoaderFunc) LoadEscrowPolicies(ctx context.Context) (map[string]EscrowPolicy, error) {
	return f(ctx)
}

// RouterOptions configures a multi-sink Router.
type RouterOptions struct {
	DefaultSink        Sink
	DefaultProject     string
	DefaultRegion      string
	RefreshInterval    time.Duration
	MissRefreshBackoff time.Duration
	LogOutput          io.Writer
	HTTPClient         *http.Client
	TokenProvider      OIDCTokenFunc
	SecretFetcher      SecretFetcher
	PubSubOptions      []option.ClientOption
	WorkflowEndpoint   string
	WorkflowClient     *http.Client
	Now                func() time.Time
}

type cachedSinkEntry struct {
	fingerprint string
	sink        Sink
}

// Router resolves per-ActionType primary and compensation sinks from
// retcon.EscrowPolicies with TTL caching, falling back to DefaultSink for
// action types with no primary SinkType configured (M7.3).
type Router struct {
	loader PolicyLoader
	opts   RouterOptions
	now    func() time.Time

	mu            sync.Mutex
	loaded        bool
	lastLoadedAt  time.Time
	policies      map[string]EscrowPolicy
	primarySinks  map[string]cachedSinkEntry
	compSinks     map[string]cachedSinkEntry
	pubsubClients map[string]*pubsub.Client
}

// NewRouter constructs a Router backed by loader (optional; if nil, only
// DefaultSink is used).
func NewRouter(loader PolicyLoader, opts RouterOptions) (*Router, error) {
	if opts.DefaultSink == nil {
		return nil, fmt.Errorf("router requires a non-nil DefaultSink")
	}
	if opts.RefreshInterval <= 0 {
		opts.RefreshInterval = DefaultPolicyRefreshInterval
	}
	if opts.MissRefreshBackoff <= 0 {
		opts.MissRefreshBackoff = 2 * time.Second
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Router{
		loader:        loader,
		opts:          opts,
		now:           nowFn,
		policies:      make(map[string]EscrowPolicy),
		primarySinks:  make(map[string]cachedSinkEntry),
		compSinks:     make(map[string]cachedSinkEntry),
		pubsubClients: make(map[string]*pubsub.Client),
	}, nil
}

// Send resolves the primary sink for req.ActionType (or DefaultSink if none is
// configured) and delivers req.
func (r *Router) Send(ctx context.Context, req DispatchRequest) error {
	sink, err := r.resolvePrimarySink(ctx, req.ActionType)
	if err != nil {
		return fmt.Errorf("resolve primary sink for %q: %w", req.ActionType, err)
	}
	return sink.Send(ctx, req)
}

// HasCompensationSink reports whether actionType has a configured compensation
// sink in retcon.EscrowPolicies.
func (r *Router) HasCompensationSink(ctx context.Context, actionType string) (bool, error) {
	if err := r.ensureFreshFor(ctx, actionType); err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.policies[actionType]
	if !ok {
		return false, nil
	}
	return strings.TrimSpace(p.CompensationSinkType) != "", nil
}

// SendCompensation resolves the compensation sink for req.ActionType and
// delivers req, returning ErrNoCompensationSink if none is configured.
func (r *Router) SendCompensation(ctx context.Context, req DispatchRequest) error {
	sink, err := r.resolveCompensationSink(ctx, req.ActionType)
	if err != nil {
		return err
	}
	return sink.Send(ctx, req)
}

// Refresh forces a reload of retcon.EscrowPolicies from the PolicyLoader.
func (r *Router) Refresh(ctx context.Context) error {
	if r.loader == nil {
		return nil
	}
	policies, err := r.loader.LoadEscrowPolicies(ctx)
	if err != nil {
		return fmt.Errorf("load escrow policies: %w", err)
	}
	if policies == nil {
		policies = make(map[string]EscrowPolicy)
	}

	var obsolete []Sink

	r.mu.Lock()
	r.policies = policies
	r.loaded = true
	r.lastLoadedAt = r.now()

	for actionType, entry := range r.primarySinks {
		p, ok := policies[actionType]
		if !ok || sinkFingerprint(p.SinkType, p.SinkConfig) != entry.fingerprint {
			obsolete = append(obsolete, entry.sink)
			delete(r.primarySinks, actionType)
		}
	}
	for actionType, entry := range r.compSinks {
		p, ok := policies[actionType]
		if !ok || sinkFingerprint(p.CompensationSinkType, p.CompensationSinkConfig) != entry.fingerprint {
			obsolete = append(obsolete, entry.sink)
			delete(r.compSinks, actionType)
		}
	}
	r.mu.Unlock()

	for _, s := range obsolete {
		closeSink(s)
	}
	return nil
}

// Close flushes and closes all cached sinks and shared Pub/Sub clients.
func (r *Router) Close() error {
	r.mu.Lock()
	var sinks []Sink
	for _, entry := range r.primarySinks {
		sinks = append(sinks, entry.sink)
	}
	for _, entry := range r.compSinks {
		sinks = append(sinks, entry.sink)
	}
	clients := make([]*pubsub.Client, 0, len(r.pubsubClients))
	for _, c := range r.pubsubClients {
		clients = append(clients, c)
	}
	r.primarySinks = make(map[string]cachedSinkEntry)
	r.compSinks = make(map[string]cachedSinkEntry)
	r.pubsubClients = make(map[string]*pubsub.Client)
	r.mu.Unlock()

	for _, s := range sinks {
		closeSink(s)
	}
	var firstErr error
	for _, c := range clients {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (r *Router) ensureFreshFor(ctx context.Context, actionType string) error {
	if r.loader == nil {
		return nil
	}
	r.mu.Lock()
	now := r.now()
	elapsed := now.Sub(r.lastLoadedAt)
	_, known := r.policies[actionType]
	stale := !r.loaded || elapsed >= r.opts.RefreshInterval || (!known && elapsed >= r.opts.MissRefreshBackoff)
	r.mu.Unlock()
	if !stale {
		return nil
	}
	return r.Refresh(ctx)
}

func (r *Router) resolvePrimarySink(ctx context.Context, actionType string) (Sink, error) {
	if err := r.ensureFreshFor(ctx, actionType); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	p, ok := r.policies[actionType]
	if !ok || strings.TrimSpace(p.SinkType) == "" {
		return r.opts.DefaultSink, nil
	}
	fp := sinkFingerprint(p.SinkType, p.SinkConfig)
	if entry, ok := r.primarySinks[actionType]; ok && entry.fingerprint == fp {
		return entry.sink, nil
	}
	sink, err := r.buildSinkLocked(ctx, p.SinkType, p.SinkConfig)
	if err != nil {
		return nil, err
	}
	r.primarySinks[actionType] = cachedSinkEntry{fingerprint: fp, sink: sink}
	return sink, nil
}

func (r *Router) resolveCompensationSink(ctx context.Context, actionType string) (Sink, error) {
	if err := r.ensureFreshFor(ctx, actionType); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	p, ok := r.policies[actionType]
	if !ok || strings.TrimSpace(p.CompensationSinkType) == "" {
		return nil, ErrNoCompensationSink
	}
	fp := sinkFingerprint(p.CompensationSinkType, p.CompensationSinkConfig)
	if entry, ok := r.compSinks[actionType]; ok && entry.fingerprint == fp {
		return entry.sink, nil
	}
	sink, err := r.buildSinkLocked(ctx, p.CompensationSinkType, p.CompensationSinkConfig)
	if err != nil {
		return nil, fmt.Errorf("build compensation sink for %q: %w", actionType, err)
	}
	r.compSinks[actionType] = cachedSinkEntry{fingerprint: fp, sink: sink}
	return sink, nil
}

func (r *Router) buildSinkLocked(ctx context.Context, sinkType string, rawCfg json.RawMessage) (Sink, error) {
	normalized := normalizeSinkType(sinkType)
	switch normalized {
	case SinkTypeLog:
		return NewLogSink(r.opts.LogOutput), nil
	case SinkTypeHTTP:
		var cfg HTTPSinkConfig
		if len(rawCfg) > 0 {
			if err := json.Unmarshal(rawCfg, &cfg); err != nil {
				return nil, fmt.Errorf("parse http sink_config: %w", err)
			}
		}
		return NewHTTPSinkWithConfig(cfg, HTTPSinkOptions{
			Client:         r.opts.HTTPClient,
			DefaultProject: r.opts.DefaultProject,
			TokenProvider:  r.opts.TokenProvider,
			SecretFetcher:  r.opts.SecretFetcher,
		})
	case SinkTypePubSub:
		var cfg PubSubSinkConfig
		if len(rawCfg) > 0 {
			if err := json.Unmarshal(rawCfg, &cfg); err != nil {
				return nil, fmt.Errorf("parse pubsub sink_config: %w", err)
			}
		}
		project, _, err := resolvePubSubTarget(cfg, r.opts.DefaultProject)
		if err != nil {
			return nil, err
		}
		client, ok := r.pubsubClients[project]
		if !ok {
			client, err = pubsub.NewClient(ctx, project, r.opts.PubSubOptions...)
			if err != nil {
				return nil, fmt.Errorf("create pubsub client for project %q: %w", project, err)
			}
			r.pubsubClients[project] = client
		}
		return NewPubSubSink(ctx, cfg, r.opts.DefaultProject, client)
	case SinkTypeWorkflow:
		var cfg WorkflowSinkConfig
		if len(rawCfg) > 0 {
			if err := json.Unmarshal(rawCfg, &cfg); err != nil {
				return nil, fmt.Errorf("parse workflow sink_config: %w", err)
			}
		}
		return NewWorkflowSink(cfg, WorkflowSinkOptions{
			DefaultProject: r.opts.DefaultProject,
			DefaultRegion:  r.opts.DefaultRegion,
			Endpoint:       r.opts.WorkflowEndpoint,
			Client:         r.opts.WorkflowClient,
		})
	default:
		return nil, fmt.Errorf("unsupported sink type %q", sinkType)
	}
}

func normalizeSinkType(raw string) string {
	s := strings.ToUpper(strings.TrimSpace(raw))
	if s == "WORKFLOWS" {
		return SinkTypeWorkflow
	}
	return s
}

func sinkFingerprint(sinkType string, rawCfg json.RawMessage) string {
	return normalizeSinkType(sinkType) + "|" + strings.TrimSpace(string(rawCfg))
}

func closeSink(s Sink) {
	if c, ok := s.(io.Closer); ok {
		_ = c.Close()
	}
}
