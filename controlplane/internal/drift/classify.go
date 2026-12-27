package drift

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// DriftRule mirrors one row in retcon.DriftRules.
type DriftRule struct {
	TableName      string // canonical table name or "*"
	TransactionTag string // exact tag, or prefix ending in "*"
	Disposition    string // TRUSTED | DRIFT
}

// Classification describes how the detector should record an external
// (non-RowWrites) mutation on a tracked business table.
type Classification struct {
	Trusted     bool
	RecordDrift bool
	RecordAlert bool
}

// Alert mirrors one row in retcon.Alerts.
type Alert struct {
	AlertID        string     `json:"alert_id"`
	Kind           string     `json:"kind"`
	Severity       string     `json:"severity"`
	TableName      string     `json:"table,omitempty"`
	RowKey         string     `json:"row_key,omitempty"`
	CommitTs       *time.Time `json:"commit_ts,omitempty"`
	IncidentID     string     `json:"incident_id,omitempty"`
	StepID         string     `json:"step_id,omitempty"`
	TransactionTag string     `json:"transaction_tag,omitempty"`
	Source         string     `json:"source,omitempty"`
	Detail         any        `json:"detail,omitempty"`
	NotifiedAt     *time.Time `json:"notified_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at,omitempty"`
}

// QuarantineEvent is published to -notify-topic whenever a retcon.QuarantinedRows
// change passes through the change stream.
type QuarantineEvent struct {
	Table      string `json:"table"`
	RowKey     string `json:"row_key"`
	IncidentID string `json:"incident_id"`
	State      string `json:"state"` // QUARANTINED | RESTORED
}

const (
	QuarantineStateQuarantined = "QUARANTINED"
	QuarantineStateRestored    = "RESTORED"
)

// ClassifyExternalWrite evaluates retcon.DriftRules for an untracked write on
// tableName carrying txTag, combined with whether the target row was inside an
// active quarantine interval at the write's commit timestamp.
//
// Precedence among matching rules:
//  1. Table-specific rule (TableName == tableName) beats wildcard (TableName == "*").
//  2. Exact tag match beats prefix match (ending in "*").
//  3. Longer prefix beats shorter prefix.
//  4. If rules tie, DRIFT wins over TRUSTED (fail-safe).
//  5. If no rule matches, disposition defaults to DRIFT.
//  6. Untagged writes (txTag == "") never match any TRUSTED rule, including a bare "*".
func ClassifyExternalWrite(rules []DriftRule, tableName, txTag string, quarantined bool) Classification {
	trusted := matchTrustedRule(rules, tableName, txTag)
	return Classification{
		Trusted:     trusted,
		RecordDrift: !trusted,
		RecordAlert: quarantined,
	}
}

func matchTrustedRule(rules []DriftRule, tableName, txTag string) bool {
	if txTag == "" {
		return false
	}

	bestFound := false
	bestTableSpec := -1 // 2 = exact table, 1 = "*"
	bestExactTag := false
	bestPrefixLen := -1
	bestDisposition := store.DriftDispositionDrift

	for _, r := range rules {
		tableSpec := 0
		switch r.TableName {
		case tableName:
			tableSpec = 2
		case "*":
			tableSpec = 1
		default:
			continue
		}

		exactTag := false
		prefixLen := 0
		if strings.HasSuffix(r.TransactionTag, "*") {
			prefix := strings.TrimSuffix(r.TransactionTag, "*")
			if !strings.HasPrefix(txTag, prefix) {
				continue
			}
			prefixLen = len(prefix)
		} else {
			if r.TransactionTag != txTag {
				continue
			}
			exactTag = true
			prefixLen = len(r.TransactionTag)
		}

		disp := strings.ToUpper(strings.TrimSpace(r.Disposition))
		if disp != store.DriftDispositionTrusted && disp != store.DriftDispositionDrift {
			continue
		}

		if !bestFound ||
			tableSpec > bestTableSpec ||
			(tableSpec == bestTableSpec && exactTag && !bestExactTag) ||
			(tableSpec == bestTableSpec && exactTag == bestExactTag && prefixLen > bestPrefixLen) ||
			(tableSpec == bestTableSpec && exactTag == bestExactTag && prefixLen == bestPrefixLen && disp == store.DriftDispositionDrift) {
			bestFound = true
			bestTableSpec = tableSpec
			bestExactTag = exactTag
			bestPrefixLen = prefixLen
			bestDisposition = disp
		}
	}

	return bestFound && bestDisposition == store.DriftDispositionTrusted
}

// DeterministicAlertID produces a stable 64-char hex SHA-256 ID so re-detecting
// the same mutation is idempotent in retcon.Alerts.
func DeterministicAlertID(kind, tableName, rowKey string, commitTs time.Time, incidentID string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%s",
		kind, tableName, rowKey, commitTs.UTC().Format(time.RFC3339Nano), incidentID)
	return hex.EncodeToString(h.Sum(nil))
}

// ParseQuarantineEvents extracts quarantine state transition notifications from
// a change stream DataChangeRecord for retcon.QuarantinedRows.
func ParseQuarantineEvents(dcr DataChangeRecord) ([]QuarantineEvent, error) {
	if dcr.TableName != store.TableQuarantinedRows {
		return nil, nil
	}
	switch dcr.ModType {
	case "INSERT", "UPDATE", "DELETE":
	default:
		return nil, nil
	}

	events := make([]QuarantineEvent, 0, len(dcr.Mods))
	for _, mod := range dcr.Mods {
		var keys struct {
			TableName  string `json:"TableName"`
			RowKey     string `json:"RowKey"`
			IncidentID string `json:"IncidentId"`
		}
		if err := json.Unmarshal(mod.Keys, &keys); err != nil {
			return nil, fmt.Errorf("decode QuarantinedRows mod keys: %w", err)
		}
		if keys.TableName == "" || keys.RowKey == "" || keys.IncidentID == "" {
			return nil, fmt.Errorf("incomplete QuarantinedRows mod keys: %s", string(mod.Keys))
		}

		state := QuarantineStateQuarantined
		if dcr.ModType == "DELETE" {
			state = QuarantineStateRestored
		} else if trimmed := bytes.TrimSpace(mod.NewValues); len(trimmed) > 0 && string(trimmed) != "null" {
			var nv map[string]any
			if err := json.Unmarshal(trimmed, &nv); err != nil {
				return nil, fmt.Errorf("decode QuarantinedRows new_values: %w", err)
			}
			if raw, ok := nv["RestoredTs"]; ok && raw != nil {
				if s, isStr := raw.(string); !isStr || strings.TrimSpace(s) != "" {
					state = QuarantineStateRestored
				}
			}
		}

		events = append(events, QuarantineEvent{
			Table:      keys.TableName,
			RowKey:     keys.RowKey,
			IncidentID: keys.IncidentID,
			State:      state,
		})
	}
	return events, nil
}
