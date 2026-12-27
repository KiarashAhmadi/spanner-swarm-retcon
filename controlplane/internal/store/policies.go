package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
)

// ReversalConfig describes how APPEND_REVERSAL builds a compensating reversal
// row (mode="ROW") or enqueues a compensating external action (mode="ACTION")
// without domain-specific Go code.
type ReversalConfig struct {
	Mode            string            `json:"mode,omitempty"`
	NegateColumns   []string          `json:"negate_columns,omitempty"`
	KeyColumns      map[string]string `json:"key_columns,omitempty"`
	SetColumns      map[string]any    `json:"set_columns,omitempty"`
	ReferenceColumn string            `json:"reference_column,omitempty"`
	IncidentColumn  string            `json:"incident_column,omitempty"`
	ActionType      string            `json:"action_type,omitempty"`
}

// EffectiveMode returns the normalized uppercase mode ("ROW" by default).
func (c *ReversalConfig) EffectiveMode() string {
	if c == nil || strings.TrimSpace(c.Mode) == "" {
		return ReversalModeRow
	}
	return strings.ToUpper(strings.TrimSpace(c.Mode))
}

// TablePolicy describes a row from retcon.TablePolicies (or the default
// MVCC_RESTORE policy when a table has no explicit row).
type TablePolicy struct {
	TableName      string          `json:"table"`
	Policy         string          `json:"policy"`
	DeltaColumns   []string        `json:"delta_columns,omitempty"`
	ReversalConfig *ReversalConfig `json:"reversal_config,omitempty"`
}

// EffectivePolicy returns p.Policy or PolicyMVCCRestore when unset.
func (p TablePolicy) EffectivePolicy() string {
	if strings.TrimSpace(p.Policy) == "" {
		return PolicyMVCCRestore
	}
	return p.Policy
}

// IsValidPolicy reports whether policy is one of the five supported M7.1
// per-table recovery policies.
func IsValidPolicy(policy string) bool {
	switch policy {
	case PolicyMVCCRestore,
		PolicyAppendReversal,
		PolicyDeltaReconcile,
		PolicyReviewAlways,
		PolicyReadOnlyTracked:
		return true
	default:
		return false
	}
}

// LoadPolicies loads all rows from retcon.TablePolicies in a single-use read.
func LoadPolicies(ctx context.Context, client *spanner.Client) (map[string]TablePolicy, error) {
	ro := client.ReadOnlyTransaction()
	defer ro.Close()
	return LoadPoliciesWithTx(ctx, ro)
}

// LoadPoliciesWithTx loads all rows from retcon.TablePolicies using an existing
// ReadOnlyTransaction so previews and catalog reads share one snapshot.
func LoadPoliciesWithTx(ctx context.Context, ro *spanner.ReadOnlyTransaction) (map[string]TablePolicy, error) {
	out := make(map[string]TablePolicy)
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TableName, Policy, DeltaColumns, ReversalConfig
		      FROM ` + TableTablePolicies + `
		      ORDER BY TableName`,
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("load table policies: %w", err)
		}
		var (
			tableName  string
			policyName string
			deltaCols  []spanner.NullString
			revJSON    spanner.NullJSON
		)
		if err := row.Columns(&tableName, &policyName, &deltaCols, &revJSON); err != nil {
			return nil, fmt.Errorf("scan table policy: %w", err)
		}
		tp := TablePolicy{
			TableName: tableName,
			Policy:    policyName,
		}
		if len(deltaCols) > 0 {
			cols := make([]string, 0, len(deltaCols))
			for _, dc := range deltaCols {
				if dc.Valid && dc.StringVal != "" {
					cols = append(cols, dc.StringVal)
				}
			}
			if len(cols) > 0 {
				tp.DeltaColumns = cols
			}
		}
		if revJSON.Valid && revJSON.Value != nil {
			cfg, err := decodeReversalConfig(revJSON.Value)
			if err != nil {
				return nil, fmt.Errorf("decode ReversalConfig for %s: %w", tableName, err)
			}
			tp.ReversalConfig = cfg
		}
		out[tableName] = tp
	}
}

func decodeReversalConfig(raw any) (*ReversalConfig, error) {
	var data []byte
	switch v := raw.(type) {
	case json.RawMessage:
		data = v
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		var err error
		data, err = json.Marshal(v)
		if err != nil {
			return nil, err
		}
	}
	if len(data) == 0 || string(data) == "null" {
		return nil, nil
	}
	var cfg ReversalConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
