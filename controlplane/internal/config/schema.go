// Package config implements declarative retcon.yaml parsing, strict validation,
// registry export, and Spanner metadata diffing/application for `retcon apply`
// and `retcon registry` (M8.2).
package config

import "github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"

const (
	// APIVersionV1 is the only supported retcon.yaml apiVersion.
	APIVersionV1 = "retcon.dev/v1"

	// Table policy constants (re-exported from store for convenience).
	PolicyMVCCRestore     = store.PolicyMVCCRestore
	PolicyAppendReversal  = store.PolicyAppendReversal
	PolicyDeltaReconcile  = store.PolicyDeltaReconcile
	PolicyReviewAlways    = store.PolicyReviewAlways
	PolicyReadOnlyTracked = store.PolicyReadOnlyTracked

	// Reversal modes (matching TablePolicies.ReversalConfig.mode).
	ReversalModeRow    = "ROW"
	ReversalModeAction = "ACTION"

	// Key column generators supported in ReversalConfig.key_columns.
	KeyGenUUID            = "GENERATE_UUID"
	KeyGenCommitTimestamp = "COMMIT_TIMESTAMP"

	// Escrow sink types (matching retcon.EscrowPolicies.SinkType / CompensationSinkType).
	SinkTypePubSub   = "PUBSUB"
	SinkTypeHTTP     = "HTTP"
	SinkTypeWorkflow = "WORKFLOW"
	SinkTypeLog      = "LOG"

	// HTTP sink auth modes.
	HTTPAuthNone   = "none"
	HTTPAuthOIDC   = "oidc"
	HTTPAuthSecret = "secret"

	// Drift rule dispositions (re-exported from store).
	DriftDispositionTrusted = store.DriftDispositionTrusted
	DriftDispositionDrift   = store.DriftDispositionDrift

	// Guard modes (re-exported from store).
	GuardModeContain = store.GuardModeContain
	GuardModePreview = store.GuardModePreview

	// Named query max_rows defaults and bounds (retcon.NamedQueries, D32).
	DefaultQueryMaxRows int64 = 200
	MinQueryMaxRows     int64 = 1
	MaxQueryMaxRows     int64 = 1000
)

// Config is the top-level retcon.yaml manifest.
type Config struct {
	APIVersion string           `yaml:"apiVersion"`
	Databases  []DatabaseConfig `yaml:"databases"`
}

// DatabaseConfig declares one Spanner database managed by Retcon.
type DatabaseConfig struct {
	ID             string        `yaml:"id"`
	Project        string        `yaml:"project"`
	Instance       string        `yaml:"instance"`
	Database       string        `yaml:"database"`
	ServiceAccount string        `yaml:"service_account,omitempty"`
	Stream         string        `yaml:"stream,omitempty"`
	Retention      string        `yaml:"retention,omitempty"`
	HiddenColumns  string        `yaml:"hidden_columns,omitempty"`
	Tables         []TableConfig `yaml:"tables,omitempty"`
	Escrow         *EscrowConfig `yaml:"escrow,omitempty"`
	Drift          *DriftConfig  `yaml:"drift,omitempty"`
	Guards         []GuardConfig `yaml:"guards,omitempty"`
	Queries        []QueryConfig `yaml:"queries,omitempty"`
}

// TableConfig declares tracking, undo policy, and optional clean view for one business table.
type TableConfig struct {
	Name         string          `yaml:"name"`
	Tracking     string          `yaml:"tracking,omitempty"`
	Policy       string          `yaml:"policy,omitempty"`
	DeltaColumns []string        `yaml:"delta_columns,omitempty"`
	Reversal     *ReversalConfig `yaml:"reversal,omitempty"`
	CleanView    bool            `yaml:"clean_view,omitempty"`
}

// ReversalConfig configures APPEND_REVERSAL behavior stored in retcon.TablePolicies.ReversalConfig.
type ReversalConfig struct {
	Mode            string            `yaml:"mode" json:"mode"`
	NegateColumns   []string          `yaml:"negate_columns,omitempty" json:"negate_columns,omitempty"`
	KeyColumns      map[string]string `yaml:"key_columns,omitempty" json:"key_columns,omitempty"`
	SetColumns      map[string]any    `yaml:"set_columns,omitempty" json:"set_columns,omitempty"`
	ReferenceColumn string            `yaml:"reference_column,omitempty" json:"reference_column,omitempty"`
	IncidentColumn  string            `yaml:"incident_column,omitempty" json:"incident_column,omitempty"`
	ActionType      string            `yaml:"action_type,omitempty" json:"action_type,omitempty"`
}

// EscrowConfig declares escrow action routing and dynamic hold policies.
type EscrowConfig struct {
	Routes []EscrowRouteConfig `yaml:"routes,omitempty"`
}

// EscrowRouteConfig maps one ActionType to a row in retcon.EscrowPolicies.
type EscrowRouteConfig struct {
	ActionType       string           `yaml:"action_type"`
	RiskTier         string           `yaml:"risk_tier,omitempty"`
	HoldSeconds      *int64           `yaml:"hold_seconds,omitempty"`
	Sink             *SinkConfig      `yaml:"sink,omitempty"`
	CompensationSink *SinkConfig      `yaml:"compensation_sink,omitempty"`
	HoldRules        []HoldRuleConfig `yaml:"hold_rules,omitempty"`
}

// SinkConfig configures a primary or compensation sink for an escrow route.
type SinkConfig struct {
	Type     string            `yaml:"type"`
	Topic    string            `yaml:"topic,omitempty"`
	Project  string            `yaml:"project,omitempty"`
	URL      string            `yaml:"url,omitempty"`
	Auth     string            `yaml:"auth,omitempty"`
	Audience string            `yaml:"audience,omitempty"`
	Secret   string            `yaml:"secret,omitempty"`
	Headers  map[string]string `yaml:"headers,omitempty"`
	Workflow string            `yaml:"workflow,omitempty"`
	Location string            `yaml:"location,omitempty"`
	Region   string            `yaml:"region,omitempty"`
}

// HoldRuleConfig is one dynamic hold / approval rule stored in retcon.EscrowPolicies.HoldRules.
type HoldRuleConfig struct {
	Path            string `yaml:"path" json:"path"`
	Op              string `yaml:"op" json:"op"`
	Value           any    `yaml:"value,omitempty" json:"value,omitempty"`
	HoldSeconds     int64  `yaml:"hold_seconds" json:"hold_seconds"`
	RequireApproval bool   `yaml:"require_approval,omitempty" json:"require_approval,omitempty"`
}

// DriftConfig declares legacy-traffic drift rules for retcon.DriftRules.
type DriftConfig struct {
	TrustedTags []TrustedTagConfig `yaml:"trusted_tags,omitempty"`
	Rules       []DriftRuleConfig  `yaml:"rules,omitempty"`
}

// TrustedTagConfig expands to TRUSTED rows in retcon.DriftRules for each listed table.
type TrustedTagConfig struct {
	Tag    string   `yaml:"tag"`
	Tables []string `yaml:"tables"`
}

// DriftRuleConfig declares an explicit row in retcon.DriftRules.
type DriftRuleConfig struct {
	Table       string `yaml:"table"`
	Tag         string `yaml:"tag"`
	Disposition string `yaml:"disposition"`
}

// GuardConfig declares one SQL guard rule stored in retcon.GuardRules.
type GuardConfig struct {
	Name          string   `yaml:"name"`
	SQL           string   `yaml:"sql"`
	Interval      string   `yaml:"interval"`
	Mode          string   `yaml:"mode"`
	AlertChannels []string `yaml:"alert_channels,omitempty"`
	Enabled       *bool    `yaml:"enabled,omitempty"`

	// IntervalSeconds is computed from Interval during Parse/Validate.
	IntervalSeconds int64 `yaml:"-"`
}

// QueryConfig declares one operator-registered named query stored in retcon.NamedQueries.
type QueryConfig struct {
	Name        string              `yaml:"name"`
	Description string              `yaml:"description,omitempty"`
	SQL         string              `yaml:"sql"`
	Params      []QueryParamConfig  `yaml:"params,omitempty"`
	Sources     []QuerySourceConfig `yaml:"sources"`
	MaxRows     *int64              `yaml:"max_rows,omitempty"`
	Enabled     *bool               `yaml:"enabled,omitempty"`
}

// QueryParamConfig declares one typed query parameter in QueryConfig.Params.
type QueryParamConfig struct {
	Name     string `yaml:"name"`
	Type     string `yaml:"type"`
	Required *bool  `yaml:"required,omitempty"`
}

// QuerySourceConfig declares one provenance source table in QueryConfig.Sources.
type QuerySourceConfig struct {
	Table string   `yaml:"table"`
	Key   []string `yaml:"key"`
	Step  *string  `yaml:"step,omitempty"`
}

// RegistryEntry matches the RETCON_REGISTRY JSON contract shared with the
// multi-database coordinator and Terraform module.
type RegistryEntry struct {
	ID             string `json:"id"`
	Project        string `json:"project"`
	Instance       string `json:"instance"`
	Database       string `json:"database"`
	ServiceAccount string `json:"service_account,omitempty"`
}
