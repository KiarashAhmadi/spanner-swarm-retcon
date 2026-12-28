package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
)

// DiffOp classifies a single metadata row change.
type DiffOp string

const (
	DiffAdd    DiffOp = "add"
	DiffChange DiffOp = "change"
	DiffRemove DiffOp = "remove"
)

// TrackedTableRow mirrors a row in retcon.TrackedTables.
type TrackedTableRow struct {
	TableName    string
	TrackingMode string
}

// TablePolicyRow mirrors a row in retcon.TablePolicies.
type TablePolicyRow struct {
	TableName      string
	Policy         string
	DeltaColumns   []string
	ReversalConfig string // canonical JSON or "" for NULL
}

// EscrowPolicyRow mirrors a row in retcon.EscrowPolicies.
type EscrowPolicyRow struct {
	ActionType             string
	RiskTier               string
	HoldSeconds            int64
	SinkType               string // "" for NULL
	SinkConfig             string // canonical JSON or "" for NULL
	CompensationSinkType   string // "" for NULL
	CompensationSinkConfig string // canonical JSON or "" for NULL
	HoldRules              string // canonical JSON array or "" for NULL
}

// DriftRuleRow mirrors a row in retcon.DriftRules.
type DriftRuleRow struct {
	TableName      string
	TransactionTag string
	Disposition    string
}

// GuardRuleRow mirrors a row in retcon.GuardRules (excluding LastRunAt, which
// retcon apply never overwrites).
type GuardRuleRow struct {
	RuleName        string
	Query           string
	IntervalSeconds int64
	Mode            string
	AlertChannels   []string
	Enabled         bool
}

// NamedQueryRow mirrors a row in retcon.NamedQueries.
type NamedQueryRow struct {
	QueryName   string
	Description string // "" for NULL
	Statement   string
	ParamsJSON  string // canonical JSON array
	SourcesJSON string // canonical JSON array
	MaxRows     int64
	Enabled     bool
}

type queryParamJSON struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

type querySourceJSON struct {
	Table string   `json:"table"`
	Key   []string `json:"key"`
	Step  *string  `json:"step"`
}

// MetadataState holds the current or desired rows across the six metadata
// tables managed by `retcon apply`.
type MetadataState struct {
	TrackedTables  map[string]TrackedTableRow
	TablePolicies  map[string]TablePolicyRow
	EscrowPolicies map[string]EscrowPolicyRow
	DriftRules     map[DriftRuleKey]DriftRuleRow
	GuardRules     map[string]GuardRuleRow
	NamedQueries   map[string]NamedQueryRow
}

// DriftRuleKey is the composite primary key of retcon.DriftRules.
type DriftRuleKey struct {
	TableName      string
	TransactionTag string
}

// NewMetadataState returns an initialized empty MetadataState.
func NewMetadataState() *MetadataState {
	return &MetadataState{
		TrackedTables:  make(map[string]TrackedTableRow),
		TablePolicies:  make(map[string]TablePolicyRow),
		EscrowPolicies: make(map[string]EscrowPolicyRow),
		DriftRules:     make(map[DriftRuleKey]DriftRuleRow),
		GuardRules:     make(map[string]GuardRuleRow),
		NamedQueries:   make(map[string]NamedQueryRow),
	}
}

// RowChange records one metadata diff entry for human-readable output and execution.
type RowChange struct {
	Table  string // canonical retcon.* table name
	Key    string // human-readable key
	Op     DiffOp
	Detail string
}

// MetadataDiff contains typed mutations and ordered human-readable summaries
// produced by DiffMetadata.
type MetadataDiff struct {
	TrackedUpserts []TrackedTableRow
	TrackedDeletes []string

	PolicyUpserts []TablePolicyRow
	PolicyDeletes []string

	EscrowUpserts []EscrowPolicyRow
	EscrowDeletes []string

	DriftUpserts []DriftRuleRow
	DriftDeletes []DriftRuleKey

	GuardInserts []GuardRuleRow
	GuardUpdates []GuardRuleRow
	GuardDeletes []string

	QueryInserts []NamedQueryRow
	QueryUpdates []NamedQueryRow
	QueryDeletes []string

	// NewlyCompensatedActionTypes lists action types whose CompensationSinkType
	// transitions from empty/NULL to non-empty.
	NewlyCompensatedActionTypes []string

	// Changes is a deterministic, ordered list of all row changes for display.
	Changes []RowChange
}

// IsEmpty reports whether the diff contains zero metadata changes.
func (d *MetadataDiff) IsEmpty() bool {
	return d == nil || len(d.Changes) == 0
}

// DesiredMetadata derives the target metadata rows for a DatabaseConfig.
func DesiredMetadata(db *DatabaseConfig) (*MetadataState, error) {
	st := NewMetadataState()
	if db == nil {
		return st, nil
	}

	for _, t := range db.Tables {
		st.TrackedTables[t.Name] = TrackedTableRow{
			TableName:    t.Name,
			TrackingMode: t.Tracking,
		}

		var deltaCols []string
		if len(t.DeltaColumns) > 0 {
			deltaCols = slices.Clone(t.DeltaColumns)
		}
		var revJSON string
		if t.Reversal != nil {
			s, err := canonicalJSON(t.Reversal)
			if err != nil {
				return nil, fmt.Errorf("table %s reversal json: %w", t.Name, err)
			}
			revJSON = s
		}
		st.TablePolicies[t.Name] = TablePolicyRow{
			TableName:      t.Name,
			Policy:         t.Policy,
			DeltaColumns:   deltaCols,
			ReversalConfig: revJSON,
		}
	}

	if db.Escrow != nil {
		for _, r := range db.Escrow.Routes {
			row := EscrowPolicyRow{
				ActionType:  r.ActionType,
				RiskTier:    r.RiskTier,
				HoldSeconds: *r.HoldSeconds,
			}
			if r.Sink != nil {
				row.SinkType = r.Sink.Type
				s, err := canonicalJSON(r.Sink.ToConfigMap())
				if err != nil {
					return nil, fmt.Errorf("escrow route %s sink json: %w", r.ActionType, err)
				}
				row.SinkConfig = s
			}
			if r.CompensationSink != nil {
				row.CompensationSinkType = r.CompensationSink.Type
				s, err := canonicalJSON(r.CompensationSink.ToConfigMap())
				if err != nil {
					return nil, fmt.Errorf("escrow route %s compensation_sink json: %w", r.ActionType, err)
				}
				row.CompensationSinkConfig = s
			}
			if len(r.HoldRules) > 0 {
				s, err := canonicalJSON(r.HoldRules)
				if err != nil {
					return nil, fmt.Errorf("escrow route %s hold_rules json: %w", r.ActionType, err)
				}
				row.HoldRules = s
			}
			st.EscrowPolicies[r.ActionType] = row
		}
	}

	if db.Drift != nil {
		for _, tt := range db.Drift.TrustedTags {
			for _, tbl := range tt.Tables {
				k := DriftRuleKey{TableName: tbl, TransactionTag: tt.Tag}
				st.DriftRules[k] = DriftRuleRow{
					TableName:      tbl,
					TransactionTag: tt.Tag,
					Disposition:    DriftDispositionTrusted,
				}
			}
		}
		for _, r := range db.Drift.Rules {
			k := DriftRuleKey{TableName: r.Table, TransactionTag: r.Tag}
			st.DriftRules[k] = DriftRuleRow{
				TableName:      r.Table,
				TransactionTag: r.Tag,
				Disposition:    r.Disposition,
			}
		}
	}

	for _, g := range db.Guards {
		enabled := true
		if g.Enabled != nil {
			enabled = *g.Enabled
		}
		var channels []string
		if len(g.AlertChannels) > 0 {
			channels = slices.Clone(g.AlertChannels)
			sort.Strings(channels)
		}
		st.GuardRules[g.Name] = GuardRuleRow{
			RuleName:        g.Name,
			Query:           g.SQL,
			IntervalSeconds: g.IntervalSeconds,
			Mode:            g.Mode,
			AlertChannels:   channels,
			Enabled:         enabled,
		}
	}

	for _, q := range db.Queries {
		maxRows := DefaultQueryMaxRows
		if q.MaxRows != nil {
			maxRows = *q.MaxRows
		}
		enabled := true
		if q.Enabled != nil {
			enabled = *q.Enabled
		}
		params := make([]queryParamJSON, 0, len(q.Params))
		for _, p := range q.Params {
			req := true
			if p.Required != nil {
				req = *p.Required
			}
			params = append(params, queryParamJSON{
				Name:     p.Name,
				Type:     p.Type,
				Required: req,
			})
		}
		paramsJSON, err := canonicalJSON(params)
		if err != nil {
			return nil, fmt.Errorf("query %s params json: %w", q.Name, err)
		}
		sources := make([]querySourceJSON, 0, len(q.Sources))
		for _, s := range q.Sources {
			sources = append(sources, querySourceJSON{
				Table: s.Table,
				Key:   slices.Clone(s.Key),
				Step:  s.Step,
			})
		}
		sourcesJSON, err := canonicalJSON(sources)
		if err != nil {
			return nil, fmt.Errorf("query %s sources json: %w", q.Name, err)
		}
		st.NamedQueries[q.Name] = NamedQueryRow{
			QueryName:   q.Name,
			Description: q.Description,
			Statement:   q.SQL,
			ParamsJSON:  paramsJSON,
			SourcesJSON: sourcesJSON,
			MaxRows:     maxRows,
			Enabled:     enabled,
		}
	}

	return st, nil
}

// DiffMetadata computes the deterministic diff between current Spanner metadata
// and desired manifest metadata. Rows absent from desired are left untouched
// unless prune is true.
func DiffMetadata(current, desired *MetadataState, prune bool) *MetadataDiff {
	if current == nil {
		current = NewMetadataState()
	}
	if desired == nil {
		desired = NewMetadataState()
	}
	diff := &MetadataDiff{}

	// 1. retcon.TrackedTables
	for _, k := range sortedKeys(desired.TrackedTables) {
		want := desired.TrackedTables[k]
		cur, exists := current.TrackedTables[k]
		if !exists {
			diff.TrackedUpserts = append(diff.TrackedUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.TrackedTables",
				Key:    k,
				Op:     DiffAdd,
				Detail: fmt.Sprintf("mode=%s", want.TrackingMode),
			})
		} else if cur.TrackingMode != want.TrackingMode {
			diff.TrackedUpserts = append(diff.TrackedUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.TrackedTables",
				Key:    k,
				Op:     DiffChange,
				Detail: fmt.Sprintf("mode: %s -> %s", cur.TrackingMode, want.TrackingMode),
			})
		}
	}
	if prune {
		for _, k := range sortedKeys(current.TrackedTables) {
			if _, ok := desired.TrackedTables[k]; !ok {
				diff.TrackedDeletes = append(diff.TrackedDeletes, k)
				diff.Changes = append(diff.Changes, RowChange{
					Table:  "retcon.TrackedTables",
					Key:    k,
					Op:     DiffRemove,
					Detail: fmt.Sprintf("mode=%s", current.TrackedTables[k].TrackingMode),
				})
			}
		}
	}

	// 2. retcon.TablePolicies
	for _, k := range sortedKeys(desired.TablePolicies) {
		want := desired.TablePolicies[k]
		cur, exists := current.TablePolicies[k]
		if !exists {
			diff.PolicyUpserts = append(diff.PolicyUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.TablePolicies",
				Key:    k,
				Op:     DiffAdd,
				Detail: formatPolicySummary(want),
			})
		} else if !tablePolicyEqual(cur, want) {
			diff.PolicyUpserts = append(diff.PolicyUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.TablePolicies",
				Key:    k,
				Op:     DiffChange,
				Detail: fmt.Sprintf("%s -> %s", formatPolicySummary(cur), formatPolicySummary(want)),
			})
		}
	}
	if prune {
		for _, k := range sortedKeys(current.TablePolicies) {
			if _, ok := desired.TablePolicies[k]; !ok {
				diff.PolicyDeletes = append(diff.PolicyDeletes, k)
				diff.Changes = append(diff.Changes, RowChange{
					Table:  "retcon.TablePolicies",
					Key:    k,
					Op:     DiffRemove,
					Detail: formatPolicySummary(current.TablePolicies[k]),
				})
			}
		}
	}

	// 3. retcon.EscrowPolicies
	for _, k := range sortedKeys(desired.EscrowPolicies) {
		want := desired.EscrowPolicies[k]
		cur, exists := current.EscrowPolicies[k]
		if !exists {
			diff.EscrowUpserts = append(diff.EscrowUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.EscrowPolicies",
				Key:    k,
				Op:     DiffAdd,
				Detail: formatEscrowSummary(want),
			})
			if want.CompensationSinkType != "" {
				diff.NewlyCompensatedActionTypes = append(diff.NewlyCompensatedActionTypes, k)
			}
		} else if !escrowPolicyEqual(cur, want) {
			diff.EscrowUpserts = append(diff.EscrowUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.EscrowPolicies",
				Key:    k,
				Op:     DiffChange,
				Detail: fmt.Sprintf("%s -> %s", formatEscrowSummary(cur), formatEscrowSummary(want)),
			})
			if cur.CompensationSinkType == "" && want.CompensationSinkType != "" {
				diff.NewlyCompensatedActionTypes = append(diff.NewlyCompensatedActionTypes, k)
			}
		}
	}
	if prune {
		for _, k := range sortedKeys(current.EscrowPolicies) {
			if _, ok := desired.EscrowPolicies[k]; !ok {
				diff.EscrowDeletes = append(diff.EscrowDeletes, k)
				diff.Changes = append(diff.Changes, RowChange{
					Table:  "retcon.EscrowPolicies",
					Key:    k,
					Op:     DiffRemove,
					Detail: formatEscrowSummary(current.EscrowPolicies[k]),
				})
			}
		}
	}

	// 4. retcon.DriftRules
	for _, k := range sortedDriftKeys(desired.DriftRules) {
		want := desired.DriftRules[k]
		cur, exists := current.DriftRules[k]
		keyStr := fmt.Sprintf("(%s, %s)", k.TableName, k.TransactionTag)
		if !exists {
			diff.DriftUpserts = append(diff.DriftUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.DriftRules",
				Key:    keyStr,
				Op:     DiffAdd,
				Detail: fmt.Sprintf("disposition=%s", want.Disposition),
			})
		} else if cur.Disposition != want.Disposition {
			diff.DriftUpserts = append(diff.DriftUpserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.DriftRules",
				Key:    keyStr,
				Op:     DiffChange,
				Detail: fmt.Sprintf("disposition: %s -> %s", cur.Disposition, want.Disposition),
			})
		}
	}
	if prune {
		for _, k := range sortedDriftKeys(current.DriftRules) {
			if _, ok := desired.DriftRules[k]; !ok {
				diff.DriftDeletes = append(diff.DriftDeletes, k)
				diff.Changes = append(diff.Changes, RowChange{
					Table:  "retcon.DriftRules",
					Key:    fmt.Sprintf("(%s, %s)", k.TableName, k.TransactionTag),
					Op:     DiffRemove,
					Detail: fmt.Sprintf("disposition=%s", current.DriftRules[k].Disposition),
				})
			}
		}
	}

	// 5. retcon.GuardRules
	for _, k := range sortedKeys(desired.GuardRules) {
		want := desired.GuardRules[k]
		cur, exists := current.GuardRules[k]
		if !exists {
			diff.GuardInserts = append(diff.GuardInserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.GuardRules",
				Key:    k,
				Op:     DiffAdd,
				Detail: formatGuardSummary(want),
			})
		} else if !guardRuleEqual(cur, want) {
			diff.GuardUpdates = append(diff.GuardUpdates, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.GuardRules",
				Key:    k,
				Op:     DiffChange,
				Detail: fmt.Sprintf("%s -> %s", formatGuardSummary(cur), formatGuardSummary(want)),
			})
		}
	}
	if prune {
		for _, k := range sortedKeys(current.GuardRules) {
			if _, ok := desired.GuardRules[k]; !ok {
				diff.GuardDeletes = append(diff.GuardDeletes, k)
				diff.Changes = append(diff.Changes, RowChange{
					Table:  "retcon.GuardRules",
					Key:    k,
					Op:     DiffRemove,
					Detail: formatGuardSummary(current.GuardRules[k]),
				})
			}
		}
	}

	// 6. retcon.NamedQueries
	for _, k := range sortedKeys(desired.NamedQueries) {
		want := desired.NamedQueries[k]
		cur, exists := current.NamedQueries[k]
		if !exists {
			diff.QueryInserts = append(diff.QueryInserts, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.NamedQueries",
				Key:    k,
				Op:     DiffAdd,
				Detail: formatQuerySummary(want),
			})
		} else if !namedQueryEqual(cur, want) {
			diff.QueryUpdates = append(diff.QueryUpdates, want)
			diff.Changes = append(diff.Changes, RowChange{
				Table:  "retcon.NamedQueries",
				Key:    k,
				Op:     DiffChange,
				Detail: fmt.Sprintf("%s -> %s", formatQuerySummary(cur), formatQuerySummary(want)),
			})
		}
	}
	if prune {
		for _, k := range sortedKeys(current.NamedQueries) {
			if _, ok := desired.NamedQueries[k]; !ok {
				diff.QueryDeletes = append(diff.QueryDeletes, k)
				diff.Changes = append(diff.Changes, RowChange{
					Table:  "retcon.NamedQueries",
					Key:    k,
					Op:     DiffRemove,
					Detail: formatQuerySummary(current.NamedQueries[k]),
				})
			}
		}
	}

	sort.Strings(diff.NewlyCompensatedActionTypes)
	return diff
}

func tablePolicyEqual(a, b TablePolicyRow) bool {
	if a.TableName != b.TableName || a.Policy != b.Policy {
		return false
	}
	if !slicesEqualNilEmpty(a.DeltaColumns, b.DeltaColumns) {
		return false
	}
	return jsonSemanticEqual(a.ReversalConfig, b.ReversalConfig)
}

func escrowPolicyEqual(a, b EscrowPolicyRow) bool {
	return a.ActionType == b.ActionType &&
		strings.EqualFold(a.RiskTier, b.RiskTier) &&
		a.HoldSeconds == b.HoldSeconds &&
		strings.EqualFold(a.SinkType, b.SinkType) &&
		jsonSemanticEqual(a.SinkConfig, b.SinkConfig) &&
		strings.EqualFold(a.CompensationSinkType, b.CompensationSinkType) &&
		jsonSemanticEqual(a.CompensationSinkConfig, b.CompensationSinkConfig) &&
		jsonSemanticEqual(a.HoldRules, b.HoldRules)
}

func guardRuleEqual(a, b GuardRuleRow) bool {
	return a.RuleName == b.RuleName &&
		strings.TrimSpace(a.Query) == strings.TrimSpace(b.Query) &&
		a.IntervalSeconds == b.IntervalSeconds &&
		strings.EqualFold(a.Mode, b.Mode) &&
		a.Enabled == b.Enabled &&
		slicesEqualSorted(a.AlertChannels, b.AlertChannels)
}

func namedQueryEqual(a, b NamedQueryRow) bool {
	return a.QueryName == b.QueryName &&
		strings.TrimSpace(a.Description) == strings.TrimSpace(b.Description) &&
		strings.TrimSpace(a.Statement) == strings.TrimSpace(b.Statement) &&
		jsonSemanticEqual(a.ParamsJSON, b.ParamsJSON) &&
		jsonSemanticEqual(a.SourcesJSON, b.SourcesJSON) &&
		a.MaxRows == b.MaxRows &&
		a.Enabled == b.Enabled
}

func slicesEqualNilEmpty(a, b []string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return slices.Equal(a, b)
}

func slicesEqualSorted(a, b []string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	ac := slices.Clone(a)
	bc := slices.Clone(b)
	sort.Strings(ac)
	sort.Strings(bc)
	return slices.Equal(ac, bc)
}

func canonicalJSON(v any) (string, error) {
	if v == nil {
		return "", nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return normalizeJSONString(string(raw))
}

func normalizeJSONString(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" {
		return "", nil
	}
	var val any
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&val); err != nil {
		return "", err
	}
	val = normalizeJSONNumbers(val)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(val); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeJSONNumbers(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeJSONNumbers(val)
		}
		return out
	default:
		return v
	}
}

func jsonSemanticEqual(a, b string) bool {
	na, errA := normalizeJSONString(a)
	nb, errB := normalizeJSONString(b)
	if errA != nil || errB != nil {
		return strings.TrimSpace(a) == strings.TrimSpace(b)
	}
	if na == nb {
		return true
	}
	if na == "" || nb == "" {
		return false
	}
	var va, vb any
	if err := json.Unmarshal([]byte(na), &va); err != nil {
		return false
	}
	if err := json.Unmarshal([]byte(nb), &vb); err != nil {
		return false
	}
	return reflect.DeepEqual(va, vb)
}

func formatPolicySummary(p TablePolicyRow) string {
	parts := []string{"policy=" + p.Policy}
	if len(p.DeltaColumns) > 0 {
		parts = append(parts, "delta_columns=["+strings.Join(p.DeltaColumns, ",")+"]")
	}
	if p.ReversalConfig != "" {
		parts = append(parts, "reversal="+p.ReversalConfig)
	}
	return strings.Join(parts, " ")
}

func formatEscrowSummary(e EscrowPolicyRow) string {
	parts := []string{
		fmt.Sprintf("risk=%s", e.RiskTier),
		fmt.Sprintf("hold=%ds", e.HoldSeconds),
	}
	if e.SinkType != "" {
		parts = append(parts, "sink="+e.SinkType)
	}
	if e.CompensationSinkType != "" {
		parts = append(parts, "compensation_sink="+e.CompensationSinkType)
	}
	if e.HoldRules != "" {
		parts = append(parts, "hold_rules="+e.HoldRules)
	}
	return strings.Join(parts, " ")
}

func formatGuardSummary(g GuardRuleRow) string {
	parts := []string{
		fmt.Sprintf("mode=%s", g.Mode),
		fmt.Sprintf("interval=%ds", g.IntervalSeconds),
		fmt.Sprintf("enabled=%t", g.Enabled),
	}
	if len(g.AlertChannels) > 0 {
		parts = append(parts, "channels=["+strings.Join(g.AlertChannels, ",")+"]")
	}
	return strings.Join(parts, " ")
}

func formatQuerySummary(q NamedQueryRow) string {
	return fmt.Sprintf("max_rows=%d enabled=%t", q.MaxRows, q.Enabled)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedDriftKeys(m map[DriftRuleKey]DriftRuleRow) []DriftRuleKey {
	keys := make([]DriftRuleKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].TableName != keys[j].TableName {
			return keys[i].TableName < keys[j].TableName
		}
		return keys[i].TransactionTag < keys[j].TransactionTag
	})
	return keys
}

// FormatMetadataDiff renders human-readable added/changed/removed lines for a MetadataDiff.
func FormatMetadataDiff(diff *MetadataDiff) string {
	if diff == nil || len(diff.Changes) == 0 {
		return ""
	}
	var b strings.Builder
	for _, ch := range diff.Changes {
		var sym string
		switch ch.Op {
		case DiffAdd:
			sym = "+"
		case DiffChange:
			sym = "~"
		case DiffRemove:
			sym = "-"
		}
		fmt.Fprintf(&b, "  %s [%s] %s %s (%s)\n", sym, ch.Op, ch.Table, ch.Key, ch.Detail)
	}
	return b.String()
}
