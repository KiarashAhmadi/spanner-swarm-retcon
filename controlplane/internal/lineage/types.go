package lineage

import (
	"errors"
	"time"
)

// ErrStepNotFound is returned when the flagged step does not exist in AgentSteps.
var ErrStepNotFound = errors.New("lineage: step not found")

// RowRef uniquely identifies a business-table row by table name and encoded RowKey.
type RowRef struct {
	TableName string `json:"table_name"`
	RowKey    string `json:"row_key"`
}

// Step describes a contaminated step in the lineage graph.
type Step struct {
	StepID     string    `json:"step_id"`
	AgentID    string    `json:"agent_id"`
	RunID      string    `json:"run_id"`
	Kind       string    `json:"kind"`
	Status     string    `json:"status"`
	IncidentID string    `json:"incident_id,omitempty"`
	CommitTs   time.Time `json:"commit_ts"`
}

// RowWrite records one contaminated write to a business-table row.
type RowWrite struct {
	StepID    string    `json:"step_id"`
	TableName string    `json:"table_name"`
	RowKey    string    `json:"row_key"`
	Op        string    `json:"op"`
	CommitTs  time.Time `json:"commit_ts"`
}

// AffectedRow describes a business-table row written by one or more contaminated steps.
type AffectedRow struct {
	TableName string `json:"table_name"`
	RowKey    string `json:"row_key"`
	// CommitTimes holds all contaminated write CommitTs values for this row,
	// sorted ascending and deduplicated.
	CommitTimes []time.Time `json:"commit_times"`
	// Writes holds every contaminated RowWrites entry for this row, sorted by
	// CommitTs ascending, then StepID ascending.
	Writes []RowWrite `json:"writes"`
}

// Ref returns the RowRef key for this affected row.
func (r AffectedRow) Ref() RowRef {
	return RowRef{TableName: r.TableName, RowKey: r.RowKey}
}

// MinPoisonTs returns the earliest contaminated commit timestamp for this row,
// or the zero time if CommitTimes is empty.
func (r AffectedRow) MinPoisonTs() time.Time {
	if len(r.CommitTimes) == 0 {
		return time.Time{}
	}
	return r.CommitTimes[0]
}

// Handoff describes a handoff sent by a contaminated step.
type Handoff struct {
	HandoffID        string    `json:"handoff_id"`
	StepID           string    `json:"step_id"`
	ToAgent          string    `json:"to_agent"`
	Status           string    `json:"status"`
	ConsumedByStepID string    `json:"consumed_by_step_id,omitempty"`
	ReplayOf         string    `json:"replay_of,omitempty"`
	IncidentID       string    `json:"incident_id,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// Action describes an external action queued by a contaminated step.
type Action struct {
	ActionID   string    `json:"action_id"`
	StepID     string    `json:"step_id"`
	ActionType string    `json:"action_type"`
	Status     string    `json:"status"`
	HoldUntil  time.Time `json:"hold_until"`
	SendingAt  time.Time `json:"sending_at,omitempty"`
	SentAt     time.Time `json:"sent_at,omitempty"`
	IncidentID string    `json:"incident_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// Cone is the full forward causal blast radius of a flagged step.
type Cone struct {
	FlaggedStepID string          `json:"flagged_step_id"`
	IncidentID    string          `json:"incident_id,omitempty"`
	Steps         []Step          `json:"steps"`
	StepsByID     map[string]Step `json:"-"`
	Rows          []AffectedRow   `json:"rows"`
	Handoffs      []Handoff       `json:"handoffs"`
	Actions       []Action        `json:"actions"`
}

// StepIDs returns all contaminated step IDs in the cone's deterministic order.
func (c *Cone) StepIDs() []string {
	ids := make([]string, len(c.Steps))
	for i, s := range c.Steps {
		ids[i] = s.StepID
	}
	return ids
}

// HasStep reports whether stepID is inside the contaminated cone.
func (c *Cone) HasStep(stepID string) bool {
	if c == nil || c.StepsByID == nil {
		return false
	}
	_, ok := c.StepsByID[stepID]
	return ok
}

// Row looks up an affected row by table name and encoded row key.
func (c *Cone) Row(tableName, rowKey string) (*AffectedRow, bool) {
	if c == nil {
		return nil, false
	}
	for i := range c.Rows {
		if c.Rows[i].TableName == tableName && c.Rows[i].RowKey == rowKey {
			return &c.Rows[i], true
		}
	}
	return nil, false
}

// WritesByStep groups contaminated RowWrites by the step that produced them.
func (c *Cone) WritesByStep() map[string][]RowWrite {
	out := make(map[string][]RowWrite)
	if c == nil {
		return out
	}
	for _, row := range c.Rows {
		for _, w := range row.Writes {
			out[w.StepID] = append(out[w.StepID], w)
		}
	}
	return out
}
