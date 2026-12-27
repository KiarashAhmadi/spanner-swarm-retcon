// Package guard implements Retcon anomaly and guardrail triggers, scheduled
// SQL invariant rule evaluation, and at-least-once alert webhook delivery (M7.4).
package guard

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// Guard trigger modes stored in retcon.GuardRules and retcon.GuardTriggers.
const (
	ModeContain = store.GuardModeContain
	ModePreview = store.GuardModePreview
)

// Alert kind and severities stored in retcon.Alerts (Severity STRING(8)).
const (
	AlertKindGuardBreach = store.AlertKindGuardBreach

	SeverityLow      = store.AlertSeverityLow
	SeverityMedium   = store.AlertSeverityMedium
	SeverityHigh     = store.AlertSeverityHigh
	SeverityCritical = "CRITICAL"
)

// Table names for M7.4 metadata tables.
const (
	tableAlerts        = store.TableAlerts
	tableGuardRules    = store.TableGuardRules
	tableGuardTriggers = store.TableGuardTriggers
)

// Column length limits matching schema/migrations/0001_retcon_core.sql.
const (
	maxSourceLen    = 128
	maxDedupeKeyLen = 256
	maxReasonLen    = 1024
	maxFlaggedByLen = 128
)

var (
	// ErrInvalidInput indicates a malformed trigger request or rule configuration.
	ErrInvalidInput = errors.New("guard: invalid input")
	// ErrStepNotFound indicates the step locator did not resolve to any AgentSteps row.
	ErrStepNotFound = errors.New("guard: step not found")
	// ErrInvalidRuleQuery indicates a GuardRules SQL query did not return a StepId column.
	ErrInvalidRuleQuery = errors.New("guard: invalid rule query")
)

// TriggerRequest is the HTTP JSON body accepted by POST /v1/triggers.
// Exactly one step locator must be provided:
//   - StepID
//   - AgentID + RunID + TurnSeq
//   - Table + RowKey (resolved to the latest writer in retcon.RowWrites)
type TriggerRequest struct {
	Source        string   `json:"source"`
	Mode          string   `json:"mode"`
	StepID        string   `json:"step_id,omitempty"`
	AgentID       string   `json:"agent_id,omitempty"`
	RunID         string   `json:"run_id,omitempty"`
	TurnSeq       *int64   `json:"turn_seq,omitempty"`
	Table         string   `json:"table,omitempty"`
	RowKey        string   `json:"row_key,omitempty"`
	Reason        string   `json:"reason,omitempty"`
	DedupeKey     string   `json:"dedupe_key,omitempty"`
	AlertChannels []string `json:"alert_channels,omitempty"`
}

// TriggerResponse is the HTTP JSON response returned by POST /v1/triggers.
type TriggerResponse struct {
	Source       string                 `json:"source"`
	DedupeKey    string                 `json:"dedupe_key"`
	StepID       string                 `json:"step_id"`
	Mode         string                 `json:"mode"`
	Deduplicated bool                   `json:"deduplicated"`
	AlertID      string                 `json:"alert_id,omitempty"`
	Notified     bool                   `json:"notified"`
	FiredAt      time.Time              `json:"fired_at"`
	Incident     *contain.Incident      `json:"incident,omitempty"`
	Preview      *resolve.PreviewResult `json:"preview,omitempty"`
}

// TriggerRecord represents a row in retcon.GuardTriggers.
type TriggerRecord struct {
	Source     string
	DedupeKey  string
	StepID     string
	Mode       string
	IncidentID string
	FiredAt    time.Time
}

// AlertRecord represents a GUARD_BREACH row in retcon.Alerts.
type AlertRecord struct {
	AlertID    string
	Kind       string
	Severity   string
	TableName  string
	RowKey     string
	IncidentID string
	StepID     string
	Source     string
	Detail     []byte
	NotifiedAt *time.Time
	CreatedAt  time.Time
}

// Rule represents a row in retcon.GuardRules.
type Rule struct {
	RuleName        string
	Query           string
	IntervalSeconds int64
	Mode            string
	AlertChannels   []string
	Enabled         bool
	LastRunAt       *time.Time
}

// RuleMatch is a single breaching step returned by a GuardRules SQL query.
type RuleMatch struct {
	StepID    string
	Reason    string
	DedupeKey string
}

// RunSummary reports the outcome of one guard rule evaluation pass.
type RunSummary struct {
	RulesChecked         int
	RulesEvaluated       int
	RulesSkippedNotDue   int
	TriggersFired        int
	TriggersDeduplicated int
	AlertsSent           int
	Errors               []string
}

// NormalizeMode validates and normalizes a trigger mode to CONTAIN or PREVIEW.
func NormalizeMode(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case ModeContain:
		return ModeContain, nil
	case ModePreview:
		return ModePreview, nil
	default:
		return "", fmt.Errorf("%w: unsupported mode %q (expected contain or preview)", ErrInvalidInput, raw)
	}
}

// ModeLower converts CONTAIN/PREVIEW to the lowercase API representation.
func ModeLower(mode string) string {
	return strings.ToLower(strings.TrimSpace(mode))
}

// DeterministicAlertID returns the stable 64-character hex SHA-256 alert ID
// for a GUARD_BREACH trigger keyed by (source, dedupeKey).
func DeterministicAlertID(source, dedupeKey string) string {
	sum := sha256.Sum256([]byte(AlertKindGuardBreach + "\x00" + source + "\x00" + dedupeKey))
	return hex.EncodeToString(sum[:])
}

func truncateString(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	// Trim cleanly without splitting a UTF-8 rune.
	out := s[:maxBytes]
	for len(out) > 0 && (out[len(out)-1]&0xC0) == 0x80 {
		out = out[:len(out)-1]
	}
	if len(out) > 0 && (out[len(out)-1]&0x80) != 0 {
		// Strip incomplete leading multibyte rune if truncated mid-rune.
		for len(out) > 0 && len(s) > len(out) {
			if len([]rune(out)) > 0 {
				break
			}
			out = out[:len(out)-1]
		}
	}
	return strings.ToValidUTF8(out, "")
}
