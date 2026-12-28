package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var (
	envPlaceholderRe    = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	validDatabaseID     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
	validSpannerDB      = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,28}[a-z0-9]$`)
	validSQLIdent       = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	validQueryName      = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,47}$`)
	validQueryParamName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

	validQueryParamTypes = map[string]bool{
		"STRING":    true,
		"INT64":     true,
		"BOOL":      true,
		"FLOAT64":   true,
		"FLOAT32":   true,
		"BYTES":     true,
		"DATE":      true,
		"TIMESTAMP": true,
		"JSON":      true,
		"NUMERIC":   true,
		"UUID":      true,
	}

	validPolicies = map[string]bool{
		PolicyMVCCRestore:     true,
		PolicyAppendReversal:  true,
		PolicyDeltaReconcile:  true,
		PolicyReviewAlways:    true,
		PolicyReadOnlyTracked: true,
	}

	validRiskTiers = map[string]bool{
		store.RiskTierLow:    true,
		store.RiskTierMedium: true,
		store.RiskTierHigh:   true,
	}

	validHoldOps = map[string]bool{
		">":      true,
		">=":     true,
		"<":      true,
		"<=":     true,
		"==":     true,
		"!=":     true,
		"in":     true,
		"not_in": true,
		"exists": true,
	}
)

// LoadFile reads, interpolates, strictly decodes, normalizes, and validates a retcon.yaml file.
func LoadFile(path string, getenv func(string) string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("config: file path is required")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	cfg, err := Parse(data, getenv)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return cfg, nil
}

// Parse interpolates environment placeholders, strictly parses YAML (rejecting
// unknown keys, duplicate mapping keys, and multi-document streams), applies
// defaults, and validates the manifest.
func Parse(data []byte, getenv func(string) string) (*Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("empty YAML manifest")
	}

	// Parse into yaml.Node first so we can reject duplicate keys, reject extra
	// YAML documents, and interpolate ${VAR} only inside string scalar values
	// (leaving comments untouched and preventing YAML injection).
	var doc yaml.Node
	nodeDec := yaml.NewDecoder(bytes.NewReader(data))
	if err := nodeDec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse YAML: %w", err)
	}
	var extra yaml.Node
	if err := nodeDec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("parse YAML: multiple YAML documents are not supported")
		}
		return nil, fmt.Errorf("parse YAML: %w", err)
	}

	if err := checkDuplicateKeys(&doc); err != nil {
		return nil, err
	}
	if err := interpolateNodeValues(&doc, getenv); err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	if err := enc.Encode(&doc); err != nil {
		return nil, fmt.Errorf("re-encode interpolated YAML: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("close YAML encoder: %w", err)
	}

	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(buf.Bytes()))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}

	if err := cfg.NormalizeAndValidate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func checkDuplicateKeys(n *yaml.Node) error {
	if n == nil {
		return nil
	}
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range n.Content {
			if err := checkDuplicateKeys(child); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		seen := make(map[string]int, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i]
			v := n.Content[i+1]
			if prevLine, dup := seen[k.Value]; dup {
				return fmt.Errorf("duplicate key %q at line %d (first defined at line %d)", k.Value, k.Line, prevLine)
			}
			seen[k.Value] = k.Line
			if err := checkDuplicateKeys(v); err != nil {
				return err
			}
		}
	}
	return nil
}

func interpolateNodeValues(n *yaml.Node, getenv func(string) string) error {
	if n == nil {
		return nil
	}
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range n.Content {
			if err := interpolateNodeValues(child, getenv); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			// Interpolate mapping values only, not keys.
			if err := interpolateNodeValues(n.Content[i+1], getenv); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
		if n.Tag == "!!str" || n.Tag == "" {
			if strings.Contains(n.Value, "${") {
				expanded, err := expandEnvPlaceholders(n.Value, getenv)
				if err != nil {
					return fmt.Errorf("line %d: %w", n.Line, err)
				}
				n.Value = expanded
			}
		}
	}
	return nil
}

func expandEnvPlaceholders(s string, getenv func(string) string) (string, error) {
	var firstErr error
	out := envPlaceholderRe.ReplaceAllStringFunc(s, func(match string) string {
		if firstErr != nil {
			return match
		}
		sub := envPlaceholderRe.FindStringSubmatch(match)
		if len(sub) < 2 {
			return match
		}
		name := sub[1]
		hasDefault := strings.Contains(match, ":-")
		defVal := ""
		if len(sub) >= 3 {
			defVal = sub[2]
		}
		val := getenv(name)
		if val == "" {
			if hasDefault {
				return defVal
			}
			firstErr = fmt.Errorf("unresolved environment variable %q", name)
			return match
		}
		return val
	})
	if firstErr != nil {
		return "", firstErr
	}
	return out, nil
}

// NormalizeAndValidate applies canonical defaults and validates every field in Config.
func (c *Config) NormalizeAndValidate() error {
	c.APIVersion = strings.TrimSpace(c.APIVersion)
	if c.APIVersion != APIVersionV1 {
		return fmt.Errorf("unsupported apiVersion %q (expected %q)", c.APIVersion, APIVersionV1)
	}
	if len(c.Databases) == 0 {
		return errors.New("databases must contain at least one entry")
	}

	seenIDs := make(map[string]bool, len(c.Databases))
	for i := range c.Databases {
		db := &c.Databases[i]
		if err := db.normalizeAndValidate(); err != nil {
			label := db.ID
			if label == "" {
				label = fmt.Sprintf("#%d", i)
			}
			return fmt.Errorf("databases[%s]: %w", label, err)
		}
		if seenIDs[db.ID] {
			return fmt.Errorf("duplicate database id %q", db.ID)
		}
		seenIDs[db.ID] = true
	}
	return nil
}

// DatabaseByID looks up a database entry by its manifest ID.
func (c *Config) DatabaseByID(id string) (*DatabaseConfig, bool) {
	if c == nil {
		return nil, false
	}
	for i := range c.Databases {
		if c.Databases[i].ID == id {
			return &c.Databases[i], true
		}
	}
	return nil, false
}

func (db *DatabaseConfig) normalizeAndValidate() error {
	db.ID = strings.TrimSpace(db.ID)
	db.Project = strings.TrimSpace(db.Project)
	db.Instance = strings.TrimSpace(db.Instance)
	db.Database = strings.TrimSpace(db.Database)
	db.ServiceAccount = strings.TrimSpace(db.ServiceAccount)
	db.Stream = strings.TrimSpace(db.Stream)
	db.Retention = strings.TrimSpace(db.Retention)
	db.HiddenColumns = strings.TrimSpace(db.HiddenColumns)

	if db.ID == "" {
		return errors.New("id is required")
	}
	if !validDatabaseID.MatchString(db.ID) {
		return fmt.Errorf("invalid id %q", db.ID)
	}
	if db.Project == "" {
		return errors.New("project is required")
	}
	if db.Instance == "" {
		return errors.New("instance is required")
	}
	if db.Database == "" {
		return errors.New("database is required")
	}
	if !validSpannerDB.MatchString(db.Database) {
		return fmt.Errorf("invalid Spanner database name %q (must be 2-30 lowercase alphanumeric/underscore/hyphen characters starting with a letter)", db.Database)
	}

	if db.Stream == "" {
		db.Stream = store.DefaultChangeStream
	}
	if !validSQLIdent.MatchString(db.Stream) {
		return fmt.Errorf("invalid stream name %q (must be a top-level identifier)", db.Stream)
	}

	if db.Retention == "" {
		db.Retention = attach.DefaultAttachRetention
	}
	if _, err := attach.ParseRetentionDuration(db.Retention); err != nil {
		return fmt.Errorf("retention: %w", err)
	}

	if db.HiddenColumns == "" {
		db.HiddenColumns = "auto"
	} else {
		db.HiddenColumns = strings.ToLower(db.HiddenColumns)
	}
	switch db.HiddenColumns {
	case "auto", "true", "false":
	default:
		return fmt.Errorf("invalid hidden_columns %q (expected auto, true, or false)", db.HiddenColumns)
	}

	// Tables
	tableTracking := make(map[string]string, len(db.Tables))
	for i := range db.Tables {
		tbl := &db.Tables[i]
		if err := tbl.normalizeAndValidate(); err != nil {
			label := tbl.Name
			if label == "" {
				label = fmt.Sprintf("#%d", i)
			}
			return fmt.Errorf("tables[%s]: %w", label, err)
		}
		if _, dup := tableTracking[tbl.Name]; dup {
			return fmt.Errorf("duplicate table %q", tbl.Name)
		}
		tableTracking[tbl.Name] = tbl.Tracking
	}

	// Escrow
	if db.Escrow != nil {
		seenActions := make(map[string]bool, len(db.Escrow.Routes))
		for i := range db.Escrow.Routes {
			r := &db.Escrow.Routes[i]
			if err := r.normalizeAndValidate(); err != nil {
				label := r.ActionType
				if label == "" {
					label = fmt.Sprintf("#%d", i)
				}
				return fmt.Errorf("escrow.routes[%s]: %w", label, err)
			}
			if seenActions[r.ActionType] {
				return fmt.Errorf("duplicate escrow action_type %q", r.ActionType)
			}
			seenActions[r.ActionType] = true
		}
	}

	// Drift
	if db.Drift != nil {
		if err := db.Drift.normalizeAndValidate(); err != nil {
			return fmt.Errorf("drift: %w", err)
		}
	}

	// Guards
	seenGuards := make(map[string]bool, len(db.Guards))
	for i := range db.Guards {
		g := &db.Guards[i]
		if err := g.normalizeAndValidate(); err != nil {
			label := g.Name
			if label == "" {
				label = fmt.Sprintf("#%d", i)
			}
			return fmt.Errorf("guards[%s]: %w", label, err)
		}
		if seenGuards[g.Name] {
			return fmt.Errorf("duplicate guard name %q", g.Name)
		}
		seenGuards[g.Name] = true
	}

	// Queries
	seenQueries := make(map[string]bool, len(db.Queries))
	for i := range db.Queries {
		q := &db.Queries[i]
		if err := q.normalizeAndValidate(tableTracking); err != nil {
			label := q.Name
			if label == "" {
				label = fmt.Sprintf("#%d", i)
			}
			return fmt.Errorf("queries[%s]: %w", label, err)
		}
		if seenQueries[q.Name] {
			return fmt.Errorf("duplicate query name %q", q.Name)
		}
		seenQueries[q.Name] = true
	}

	return nil
}

func (t *TableConfig) normalizeAndValidate() error {
	t.Name = strings.TrimSpace(t.Name)
	if t.Name == "" {
		return errors.New("name is required")
	}
	if len(t.Name) > 260 || !store.IsValidTableName(t.Name) {
		return fmt.Errorf("invalid table name %q", t.Name)
	}
	if store.IsRetconTable(t.Name) {
		return fmt.Errorf("cannot manage internal table %q", t.Name)
	}

	tracking := strings.ToUpper(strings.TrimSpace(t.Tracking))
	if tracking == "" {
		tracking = store.TrackingModeInline
	}
	switch tracking {
	case store.TrackingModeInline, store.TrackingModeSidecar:
		t.Tracking = tracking
	default:
		return fmt.Errorf("invalid tracking mode %q (expected inline or sidecar)", t.Tracking)
	}

	policy := strings.ToUpper(strings.TrimSpace(t.Policy))
	if policy == "" {
		policy = PolicyMVCCRestore
	}
	if !validPolicies[policy] {
		return fmt.Errorf("invalid policy %q", t.Policy)
	}
	t.Policy = policy

	switch t.Policy {
	case PolicyDeltaReconcile:
		if len(t.DeltaColumns) == 0 {
			return errors.New("delta_columns is required for DELTA_RECONCILE")
		}
		seen := make(map[string]bool, len(t.DeltaColumns))
		cleaned := make([]string, 0, len(t.DeltaColumns))
		for _, col := range t.DeltaColumns {
			c := strings.TrimSpace(col)
			if !validSQLIdent.MatchString(c) {
				return fmt.Errorf("invalid delta column %q", col)
			}
			if seen[c] {
				return fmt.Errorf("duplicate delta column %q", c)
			}
			seen[c] = true
			cleaned = append(cleaned, c)
		}
		t.DeltaColumns = cleaned
		if t.Reversal != nil {
			return errors.New("reversal is only allowed for APPEND_REVERSAL")
		}

	case PolicyAppendReversal:
		if len(t.DeltaColumns) > 0 {
			return errors.New("delta_columns is only allowed for DELTA_RECONCILE")
		}
		if t.Reversal == nil {
			return errors.New("reversal is required for APPEND_REVERSAL")
		}
		if err := t.Reversal.normalizeAndValidate(); err != nil {
			return fmt.Errorf("reversal: %w", err)
		}

	default:
		if len(t.DeltaColumns) > 0 {
			return fmt.Errorf("delta_columns is not allowed for policy %s", t.Policy)
		}
		if t.Reversal != nil {
			return fmt.Errorf("reversal is not allowed for policy %s", t.Policy)
		}
	}

	return nil
}

func (r *ReversalConfig) normalizeAndValidate() error {
	r.Mode = strings.ToUpper(strings.TrimSpace(r.Mode))
	r.ReferenceColumn = strings.TrimSpace(r.ReferenceColumn)
	r.IncidentColumn = strings.TrimSpace(r.IncidentColumn)
	r.ActionType = strings.TrimSpace(r.ActionType)

	switch r.Mode {
	case ReversalModeRow:
		if r.ActionType != "" {
			return errors.New("action_type is only allowed when mode is ACTION")
		}
		seen := make(map[string]bool, len(r.NegateColumns))
		for i, col := range r.NegateColumns {
			c := strings.TrimSpace(col)
			if !validSQLIdent.MatchString(c) {
				return fmt.Errorf("invalid negate_columns entry %q", col)
			}
			if seen[c] {
				return fmt.Errorf("duplicate negate_columns entry %q", c)
			}
			seen[c] = true
			r.NegateColumns[i] = c
		}
		for col, gen := range r.KeyColumns {
			if !validSQLIdent.MatchString(col) {
				return fmt.Errorf("invalid key_columns key %q", col)
			}
			g := strings.ToUpper(strings.TrimSpace(gen))
			if g != KeyGenUUID && g != KeyGenCommitTimestamp {
				return fmt.Errorf("invalid key_columns generator %q for %q (expected %s or %s)", gen, col, KeyGenUUID, KeyGenCommitTimestamp)
			}
			r.KeyColumns[col] = g
		}
		for col := range r.SetColumns {
			if !validSQLIdent.MatchString(col) {
				return fmt.Errorf("invalid set_columns key %q", col)
			}
		}
		if r.ReferenceColumn != "" && !validSQLIdent.MatchString(r.ReferenceColumn) {
			return fmt.Errorf("invalid reference_column %q", r.ReferenceColumn)
		}
		if r.IncidentColumn != "" && !validSQLIdent.MatchString(r.IncidentColumn) {
			return fmt.Errorf("invalid incident_column %q", r.IncidentColumn)
		}
		if len(r.NegateColumns) == 0 && len(r.SetColumns) == 0 && len(r.KeyColumns) == 0 {
			return errors.New("ROW reversal requires at least one of negate_columns, key_columns, or set_columns")
		}

	case ReversalModeAction:
		if r.ActionType == "" || len(r.ActionType) > 64 {
			return errors.New("action_type (1-64 chars) is required when mode is ACTION")
		}
		if len(r.NegateColumns) > 0 || len(r.KeyColumns) > 0 || len(r.SetColumns) > 0 || r.ReferenceColumn != "" || r.IncidentColumn != "" {
			return errors.New("row reversal fields are not allowed when mode is ACTION")
		}

	default:
		return fmt.Errorf("invalid mode %q (expected ROW or ACTION)", r.Mode)
	}
	return nil
}

func (r *EscrowRouteConfig) normalizeAndValidate() error {
	r.ActionType = strings.TrimSpace(r.ActionType)
	if r.ActionType == "" || len(r.ActionType) > 64 {
		return errors.New("action_type must be 1-64 characters")
	}

	tier := strings.ToUpper(strings.TrimSpace(r.RiskTier))
	if tier == "" {
		tier = store.RiskTierMedium
	}
	if !validRiskTiers[tier] {
		return fmt.Errorf("invalid risk_tier %q (expected LOW, MEDIUM, or HIGH)", r.RiskTier)
	}
	r.RiskTier = tier

	if r.HoldSeconds == nil {
		def := store.DefaultHoldSeconds
		r.HoldSeconds = &def
	} else if *r.HoldSeconds < 0 {
		return fmt.Errorf("hold_seconds must be >= 0 (got %d)", *r.HoldSeconds)
	}

	if r.Sink != nil {
		if err := r.Sink.normalizeAndValidate(); err != nil {
			return fmt.Errorf("sink: %w", err)
		}
	}
	if r.CompensationSink != nil {
		if err := r.CompensationSink.normalizeAndValidate(); err != nil {
			return fmt.Errorf("compensation_sink: %w", err)
		}
	}

	for i := range r.HoldRules {
		if err := r.HoldRules[i].normalizeAndValidate(); err != nil {
			return fmt.Errorf("hold_rules[%d]: %w", i, err)
		}
	}
	return nil
}

func (s *SinkConfig) normalizeAndValidate() error {
	t := strings.ToUpper(strings.TrimSpace(s.Type))
	if t == "WORKFLOWS" {
		t = SinkTypeWorkflow
	}
	s.Type = t
	s.Topic = strings.TrimSpace(s.Topic)
	s.Project = strings.TrimSpace(s.Project)
	s.URL = strings.TrimSpace(s.URL)
	s.Auth = strings.ToLower(strings.TrimSpace(s.Auth))
	s.Audience = strings.TrimSpace(s.Audience)
	s.Secret = strings.TrimSpace(s.Secret)
	s.Workflow = strings.TrimSpace(s.Workflow)
	s.Location = strings.TrimSpace(s.Location)
	s.Region = strings.TrimSpace(s.Region)

	switch s.Type {
	case SinkTypePubSub:
		if s.Topic == "" {
			return errors.New("pubsub sink requires topic")
		}
		if s.URL != "" || s.Auth != "" || s.Audience != "" || s.Secret != "" || len(s.Headers) > 0 || s.Workflow != "" || s.Location != "" || s.Region != "" {
			return errors.New("pubsub sink only allows type, topic, and project")
		}

	case SinkTypeHTTP:
		if s.URL == "" {
			return errors.New("http sink requires url")
		}
		u, err := url.Parse(s.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("invalid http sink url %q", s.URL)
		}
		if s.Auth == "" {
			s.Auth = HTTPAuthNone
		}
		switch s.Auth {
		case HTTPAuthNone:
			if s.Secret != "" || s.Audience != "" {
				return errors.New("http sink with auth=none cannot set audience or secret")
			}
		case HTTPAuthOIDC:
			if s.Secret != "" {
				return errors.New("http sink with auth=oidc cannot set secret")
			}
		case HTTPAuthSecret:
			if s.Secret == "" {
				return errors.New("http sink with auth=secret requires secret")
			}
			if s.Audience != "" {
				return errors.New("http sink with auth=secret cannot set audience")
			}
		default:
			return fmt.Errorf("invalid http sink auth %q (expected none, oidc, or secret)", s.Auth)
		}
		if s.Topic != "" || s.Project != "" || s.Workflow != "" || s.Location != "" || s.Region != "" {
			return errors.New("http sink only allows type, url, auth, audience, secret, and headers")
		}

	case SinkTypeWorkflow:
		if s.Workflow == "" {
			return errors.New("workflow sink requires workflow")
		}
		if s.Location != "" && s.Region != "" && s.Location != s.Region {
			return errors.New("workflow sink cannot set conflicting location and region")
		}
		if s.Location == "" && s.Region != "" {
			s.Location = s.Region
		}
		s.Region = ""
		if s.Topic != "" || s.URL != "" || s.Auth != "" || s.Audience != "" || s.Secret != "" || len(s.Headers) > 0 {
			return errors.New("workflow sink only allows type, workflow, project, and location/region")
		}

	case SinkTypeLog:
		if s.Topic != "" || s.Project != "" || s.URL != "" || s.Auth != "" || s.Audience != "" || s.Secret != "" || len(s.Headers) > 0 || s.Workflow != "" || s.Location != "" || s.Region != "" {
			return errors.New("log sink does not accept extra fields")
		}

	default:
		return fmt.Errorf("invalid sink type %q (expected pubsub, http, workflow, or log)", s.Type)
	}
	return nil
}

// ToConfigMap builds the canonical SinkConfig JSON object stored in
// retcon.EscrowPolicies.SinkConfig / CompensationSinkConfig.
func (s *SinkConfig) ToConfigMap() map[string]any {
	if s == nil {
		return nil
	}
	m := make(map[string]any)
	switch s.Type {
	case SinkTypePubSub:
		m["topic"] = s.Topic
		if s.Project != "" {
			m["project"] = s.Project
		}
	case SinkTypeHTTP:
		m["url"] = s.URL
		if s.Auth != "" && s.Auth != HTTPAuthNone {
			m["auth"] = s.Auth
		}
		if s.Audience != "" {
			m["audience"] = s.Audience
		}
		if s.Secret != "" {
			m["secret"] = s.Secret
		}
		if len(s.Headers) > 0 {
			m["headers"] = s.Headers
		}
	case SinkTypeWorkflow:
		m["workflow"] = s.Workflow
		if s.Project != "" {
			m["project"] = s.Project
		}
		if s.Location != "" {
			m["location"] = s.Location
		}
	case SinkTypeLog:
		// empty object {}
	}
	return m
}

func (h *HoldRuleConfig) normalizeAndValidate() error {
	h.Path = strings.TrimSpace(h.Path)
	h.Op = strings.ToLower(strings.TrimSpace(h.Op))
	if h.Path == "" {
		return errors.New("path is required")
	}
	if !validHoldOps[h.Op] {
		return fmt.Errorf("invalid op %q", h.Op)
	}
	if h.Op != "exists" && h.Value == nil {
		return fmt.Errorf("value is required for op %q", h.Op)
	}
	if h.HoldSeconds < 0 {
		return fmt.Errorf("hold_seconds must be >= 0 (got %d)", h.HoldSeconds)
	}
	// Ensure value is JSON-serializable.
	if _, err := json.Marshal(h.Value); err != nil {
		return fmt.Errorf("value is not JSON-serializable: %w", err)
	}
	return nil
}

func (d *DriftConfig) normalizeAndValidate() error {
	seen := make(map[string]bool)
	addRule := func(table, tag string) error {
		if table != "*" {
			if len(table) > 260 || !store.IsValidTableName(table) {
				return fmt.Errorf("invalid table %q", table)
			}
			if store.IsRetconTable(table) {
				return fmt.Errorf("cannot define drift rule on internal table %q", table)
			}
		}
		if tag == "" || len(tag) > 64 {
			return fmt.Errorf("invalid transaction tag %q (must be 1-64 chars)", tag)
		}
		if idx := strings.IndexByte(tag, '*'); idx != -1 && idx != len(tag)-1 {
			return fmt.Errorf("invalid transaction tag pattern %q ('*' is only allowed as a trailing prefix wildcard)", tag)
		}
		key := table + "\x00" + tag
		if seen[key] {
			return fmt.Errorf("duplicate drift rule for (%q, %q)", table, tag)
		}
		seen[key] = true
		return nil
	}

	for i := range d.TrustedTags {
		tt := &d.TrustedTags[i]
		tt.Tag = strings.TrimSpace(tt.Tag)
		if len(tt.Tables) == 0 {
			return fmt.Errorf("trusted_tags[%d]: tables must contain at least one entry", i)
		}
		for j, tbl := range tt.Tables {
			t := strings.TrimSpace(tbl)
			tt.Tables[j] = t
			if err := addRule(t, tt.Tag); err != nil {
				return fmt.Errorf("trusted_tags[%d]: %w", i, err)
			}
		}
	}

	for i := range d.Rules {
		r := &d.Rules[i]
		r.Table = strings.TrimSpace(r.Table)
		r.Tag = strings.TrimSpace(r.Tag)
		r.Disposition = strings.ToUpper(strings.TrimSpace(r.Disposition))
		if r.Disposition != DriftDispositionTrusted && r.Disposition != DriftDispositionDrift {
			return fmt.Errorf("rules[%d]: invalid disposition %q (expected TRUSTED or DRIFT)", i, r.Disposition)
		}
		if err := addRule(r.Table, r.Tag); err != nil {
			return fmt.Errorf("rules[%d]: %w", i, err)
		}
	}
	return nil
}

func (g *GuardConfig) normalizeAndValidate() error {
	g.Name = strings.TrimSpace(g.Name)
	g.SQL = strings.TrimSpace(g.SQL)
	g.Interval = strings.TrimSpace(g.Interval)
	g.Mode = strings.ToUpper(strings.TrimSpace(g.Mode))

	if g.Name == "" || len(g.Name) > 64 {
		return errors.New("name must be 1-64 characters")
	}
	if g.SQL == "" {
		return errors.New("sql is required")
	}
	if g.Interval == "" {
		return errors.New("interval is required")
	}
	dur, err := time.ParseDuration(g.Interval)
	if err != nil {
		return fmt.Errorf("invalid interval %q: %w", g.Interval, err)
	}
	if dur < time.Second || dur%time.Second != 0 {
		return fmt.Errorf("interval %q must be a positive whole number of seconds", g.Interval)
	}
	g.IntervalSeconds = int64(dur / time.Second)

	if g.Mode != GuardModeContain && g.Mode != GuardModePreview {
		return fmt.Errorf("invalid mode %q (expected contain or preview)", g.Mode)
	}

	if len(g.AlertChannels) > 0 {
		seen := make(map[string]bool, len(g.AlertChannels))
		cleaned := make([]string, 0, len(g.AlertChannels))
		for _, ch := range g.AlertChannels {
			c := strings.TrimSpace(ch)
			if c == "" || len(c) > 64 {
				return fmt.Errorf("invalid alert_channel %q (must be 1-64 chars)", ch)
			}
			if seen[c] {
				continue
			}
			seen[c] = true
			cleaned = append(cleaned, c)
		}
		sort.Strings(cleaned)
		g.AlertChannels = cleaned
	}

	if g.Enabled == nil {
		def := true
		g.Enabled = &def
	}
	return nil
}

func (q *QueryConfig) normalizeAndValidate(tableTracking map[string]string) error {
	q.Name = strings.TrimSpace(q.Name)
	q.Description = strings.TrimSpace(q.Description)
	q.SQL = strings.TrimSpace(q.SQL)

	if !validQueryName.MatchString(q.Name) {
		return fmt.Errorf("invalid name %q (must match ^[A-Za-z][A-Za-z0-9_]{0,47}$)", q.Name)
	}
	if len(q.Description) > 1024 {
		return fmt.Errorf("description must be at most 1024 characters (got %d)", len(q.Description))
	}
	if q.SQL == "" {
		return errors.New("sql is required")
	}

	seenParams := make(map[string]bool, len(q.Params))
	for i := range q.Params {
		p := &q.Params[i]
		p.Name = strings.TrimSpace(p.Name)
		if !validQueryParamName.MatchString(p.Name) {
			return fmt.Errorf("params[%d]: invalid name %q (must match ^[A-Za-z_][A-Za-z0-9_]{0,63}$)", i, p.Name)
		}
		if seenParams[p.Name] {
			return fmt.Errorf("duplicate param name %q", p.Name)
		}
		seenParams[p.Name] = true

		p.Type = strings.ToUpper(strings.TrimSpace(p.Type))
		if !validQueryParamTypes[p.Type] {
			return fmt.Errorf("params[%s]: invalid scalar type %q", p.Name, p.Type)
		}
		if p.Required == nil {
			def := true
			p.Required = &def
		}
	}

	if len(q.Sources) == 0 {
		return errors.New("sources must contain at least one entry")
	}
	for i := range q.Sources {
		s := &q.Sources[i]
		s.Table = strings.TrimSpace(s.Table)
		if s.Table == "" {
			return fmt.Errorf("sources[%d]: table is required", i)
		}
		mode, ok := tableTracking[s.Table]
		if !ok {
			return fmt.Errorf("sources[%d]: table %q is not declared in tables", i, s.Table)
		}
		if len(s.Key) == 0 {
			return fmt.Errorf("sources[%d]: key must contain at least one column", i)
		}
		seenKey := make(map[string]bool, len(s.Key))
		cleanedKey := make([]string, 0, len(s.Key))
		for _, col := range s.Key {
			c := strings.TrimSpace(col)
			if c == "" {
				return fmt.Errorf("sources[%d]: key column name must be non-empty", i)
			}
			if seenKey[c] {
				return fmt.Errorf("sources[%d]: duplicate key column %q", i, c)
			}
			seenKey[c] = true
			cleanedKey = append(cleanedKey, c)
		}
		s.Key = cleanedKey

		if s.Step != nil {
			trimmed := strings.TrimSpace(*s.Step)
			if trimmed == "" {
				s.Step = nil
			} else {
				s.Step = &trimmed
			}
		}
		if mode == store.TrackingModeInline && s.Step == nil {
			return fmt.Errorf("sources[%d]: step is required for INLINE table %q", i, s.Table)
		}
	}

	if q.MaxRows == nil {
		def := DefaultQueryMaxRows
		q.MaxRows = &def
	} else if *q.MaxRows < MinQueryMaxRows || *q.MaxRows > MaxQueryMaxRows {
		return fmt.Errorf("max_rows must be between %d and %d (got %d)", MinQueryMaxRows, MaxQueryMaxRows, *q.MaxRows)
	}

	if q.Enabled == nil {
		def := true
		q.Enabled = &def
	}
	return nil
}
