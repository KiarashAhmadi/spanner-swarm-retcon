package dashboard

import (
	"errors"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
)

var (
	// ErrInvalidInput is returned when caller-supplied query or path parameters are invalid.
	ErrInvalidInput = errors.New("dashboard: invalid input")
	// ErrStepNotFound is returned when a requested step ID does not exist in AgentSteps.
	ErrStepNotFound = errors.New("dashboard: step not found")
	// ErrTableNotFound is returned when a requested table is not a discovered business table.
	ErrTableNotFound = errors.New("dashboard: table not found")
)

// Pagination and lineage traversal bounds.
const (
	DefaultLimit           = 50
	MaxLimit               = 200
	DefaultMaxDepth        = 10
	MaxLineageDepth        = 25
	DefaultMaxNodes        = 200
	MaxLineageNodes        = 500
	OverviewRecentLimit    = 25
	VectorSummaryThreshold = 8
)

// Supported lineage traversal directions.
const (
	DirectionBoth     = "both"
	DirectionForward  = "forward"
	DirectionUpstream = "upstream"
)

// Lineage node relation values.
const (
	RelationRoot       = "root"
	RelationDownstream = "downstream"
	RelationUpstream   = "upstream"
)

// EdgeKindRowCarry marks an inferred causal edge where a step read a row
// previously written by another step at or before its snapshot timestamp.
const EdgeKindRowCarry = "ROW_CARRY"

// VectorSummary replaces large ARRAY<FLOAT32> or ARRAY<FLOAT64> values (length > 8)
// in JSON API responses instead of serializing raw floating-point arrays.
type VectorSummary struct {
	Marker      bool   `json:"__retcon_vector__"`
	Length      int    `json:"length"`
	ElementType string `json:"element_type"`
}

// Page controls offset-based list pagination.
type Page struct {
	Limit  int
	Offset int
}

// Overview is returned by GET /v1/overview.
type Overview struct {
	AsOf                  time.Time         `json:"as_of"`
	IncidentsByPhase      map[string]int64  `json:"incidents_by_phase"`
	OpenReviews           int64             `json:"open_reviews"`
	ActionsByStatus       map[string]int64  `json:"actions_by_status"`
	ActiveQuarantinedRows int64             `json:"active_quarantined_rows"`
	TotalDriftEvents      int64             `json:"total_drift_events"`
	OpenAlerts            int64             `json:"open_alerts"`
	TotalSteps            int64             `json:"total_steps"`
	QuarantinedSteps      int64             `json:"quarantined_steps"`
	CompensationActions   []ActionSummary   `json:"compensation_actions"`
	RecentDrift           []DriftEvent      `json:"recent_drift"`
	Partitions            []PartitionStatus `json:"partitions"`
}

// ActionSummary describes an entry from Actions.
type ActionSummary struct {
	ActionID   string     `json:"action_id"`
	StepID     string     `json:"step_id"`
	ActionType string     `json:"action_type"`
	Payload    any        `json:"payload"`
	Status     string     `json:"status"`
	HoldUntil  time.Time  `json:"hold_until"`
	SendingAt  *time.Time `json:"sending_at,omitempty"`
	SentAt     *time.Time `json:"sent_at,omitempty"`
	IncidentID string     `json:"incident_id,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// HandoffSummary describes an entry from Handoffs.
type HandoffSummary struct {
	HandoffID        string    `json:"handoff_id"`
	StepID           string    `json:"step_id"`
	ToAgent          string    `json:"to_agent"`
	Payload          any       `json:"payload"`
	Status           string    `json:"status"`
	ConsumedByStepID string    `json:"consumed_by_step_id,omitempty"`
	ReplayOf         string    `json:"replay_of,omitempty"`
	IncidentID       string    `json:"incident_id,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// DriftEvent describes an entry from DriftEvents.
type DriftEvent struct {
	Table               string    `json:"table"`
	RowKey              string    `json:"row_key"`
	CommitTs            time.Time `json:"commit_ts"`
	ModType             string    `json:"mod_type"`
	ServerTransactionID string    `json:"server_transaction_id,omitempty"`
	TransactionTag      string    `json:"transaction_tag,omitempty"`
	DetectedAt          time.Time `json:"detected_at"`
}

// PartitionStatus describes an entry from StreamPartitions with computed watermark lag.
type PartitionStatus struct {
	StreamName     string    `json:"stream_name"`
	PartitionToken string    `json:"partition_token"`
	State          string    `json:"state"`
	StartTs        time.Time `json:"start_ts"`
	Watermark      time.Time `json:"watermark"`
	LagSeconds     float64   `json:"lag_seconds"`
}

// IncidentFilter configures GET /v1/incidents.
type IncidentFilter struct {
	Phase string
	Page  Page
}

// IncidentSummary embeds contain.Incident with the count of open human reviews.
type IncidentSummary struct {
	contain.Incident
	OpenReviews int64 `json:"open_reviews"`
}

// IncidentList is returned by GET /v1/incidents.
type IncidentList struct {
	Incidents  []IncidentSummary `json:"incidents"`
	HasMore    bool              `json:"has_more"`
	NextOffset int               `json:"next_offset"`
}

// StepFilter configures GET /v1/steps.
type StepFilter struct {
	AgentID    string
	RunID      string
	Kind       string
	Status     string
	IncidentID string
	Page       Page
}

// StepSummary describes an entry from AgentSteps.
type StepSummary struct {
	StepID        string     `json:"step_id"`
	AgentID       string     `json:"agent_id"`
	RunID         string     `json:"run_id"`
	TurnSeq       int64      `json:"turn_seq"`
	Kind          string     `json:"kind"`
	PrevStepID    string     `json:"prev_step_id,omitempty"`
	SnapshotTs    *time.Time `json:"snapshot_ts,omitempty"`
	CommitTs      time.Time  `json:"commit_ts"`
	Status        string     `json:"status"`
	IncidentID    string     `json:"incident_id,omitempty"`
	QuarantinedAt *time.Time `json:"quarantined_at,omitempty"`
}

// StepList is returned by GET /v1/steps.
type StepList struct {
	Steps      []StepSummary `json:"steps"`
	HasMore    bool          `json:"has_more"`
	NextOffset int           `json:"next_offset"`
}

// StepInput describes an entry from StepInputs for a step.
type StepInput struct {
	SourceStepID string    `json:"source_step_id"`
	Kind         string    `json:"kind"`
	Table        string    `json:"table"`
	RowKey       string    `json:"row_key"`
	SnapshotTs   time.Time `json:"snapshot_ts"`
}

// StepScope describes an entry from StepScopes for a step.
type StepScope struct {
	ScopeSeq   int64     `json:"scope_seq"`
	Table      string    `json:"table"`
	Kind       string    `json:"kind"`
	Filters    any       `json:"filters"`
	RowLimit   *int64    `json:"row_limit,omitempty"`
	SnapshotTs time.Time `json:"snapshot_ts"`
}

// StepWrite describes an entry from RowWrites for a step.
type StepWrite struct {
	Table    string    `json:"table"`
	RowKey   string    `json:"row_key"`
	Op       string    `json:"op"`
	CommitTs time.Time `json:"commit_ts"`
}

// StepDetail is returned by GET /v1/steps/{id}.
type StepDetail struct {
	Step        StepSummary      `json:"step"`
	NextStepIDs []string         `json:"next_step_ids"`
	Inputs      []StepInput      `json:"inputs"`
	Scopes      []StepScope      `json:"scopes"`
	Writes      []StepWrite      `json:"writes"`
	Handoffs    []HandoffSummary `json:"handoffs"`
	Actions     []ActionSummary  `json:"actions"`
}

// LineageOptions configures GET /v1/lineage/{step_id}.
type LineageOptions struct {
	Direction string
	MaxDepth  int
	MaxNodes  int
	// HasMaxDepth allows callers to explicitly request max_depth=0 (root only)
	// without confusing it with an omitted zero value.
	HasMaxDepth bool
}

// LineageNode describes a step node in the lineage graph.
type LineageNode struct {
	StepID     string    `json:"step_id"`
	AgentID    string    `json:"agent_id"`
	RunID      string    `json:"run_id"`
	TurnSeq    int64     `json:"turn_seq"`
	Kind       string    `json:"kind"`
	Status     string    `json:"status"`
	IncidentID string    `json:"incident_id,omitempty"`
	CommitTs   time.Time `json:"commit_ts"`
	Depth      int       `json:"depth"`
	Relation   string    `json:"relation"`
}

// LineageEdge describes a directed causal edge between two step nodes.
type LineageEdge struct {
	ID         string    `json:"id"`
	Source     string    `json:"source"`
	Target     string    `json:"target"`
	Kind       string    `json:"kind"`
	Table      string    `json:"table,omitempty"`
	RowKey     string    `json:"row_key,omitempty"`
	HandoffID  string    `json:"handoff_id,omitempty"`
	SnapshotTs time.Time `json:"snapshot_ts"`
}

// LineageRow describes a business-table row write emitted by a step in the lineage graph.
type LineageRow struct {
	Table        string    `json:"table"`
	RowKey       string    `json:"row_key"`
	WriterStepID string    `json:"writer_step_id"`
	Op           string    `json:"op"`
	CommitTs     time.Time `json:"commit_ts"`
	Quarantined  bool      `json:"quarantined"`
	IncidentID   string    `json:"incident_id,omitempty"`
}

// LineageGraph is returned by GET /v1/lineage/{step_id}.
type LineageGraph struct {
	RootStepID string           `json:"root_step_id"`
	Direction  string           `json:"direction"`
	Truncated  bool             `json:"truncated"`
	Nodes      []LineageNode    `json:"nodes"`
	Edges      []LineageEdge    `json:"edges"`
	Rows       []LineageRow     `json:"rows"`
	Handoffs   []HandoffSummary `json:"handoffs"`
	Actions    []ActionSummary  `json:"actions"`
}

// TableColumn describes a non-generated data column of a business table.
type TableColumn struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
	IsVector bool   `json:"is_vector"`
}

// TableInfo describes a dynamically discovered business table.
type TableInfo struct {
	Name         string        `json:"name"`
	TrackingMode string        `json:"tracking_mode,omitempty"`
	Policy       string        `json:"policy,omitempty"`
	PrimaryKeys  []string      `json:"primary_keys"`
	Columns      []TableColumn `json:"columns"`
}

// TableList is returned by GET /v1/tables.
type TableList struct {
	Tables []TableInfo `json:"tables"`
}

// TableRowFilter configures GET /v1/tables/{table}/rows.
type TableRowFilter struct {
	PK          string
	StepID      string
	Quarantined *bool
	Page        Page
}

// TableRow describes a single business-table row with tracking metadata and quarantine state.
type TableRow struct {
	RowKey         string         `json:"row_key"`
	Values         map[string]any `json:"values"`
	RetconStepID   string         `json:"retcon_step_id,omitempty"`
	RetconCommitTs *time.Time     `json:"retcon_commit_ts,omitempty"`
	Quarantined    bool           `json:"quarantined"`
	IncidentIDs    []string       `json:"incident_ids"`
}

// TableRowList is returned by GET /v1/tables/{table}/rows.
type TableRowList struct {
	Table       string        `json:"table"`
	PrimaryKeys []string      `json:"primary_keys"`
	Columns     []TableColumn `json:"columns"`
	Rows        []TableRow    `json:"rows"`
	HasMore     bool          `json:"has_more"`
	NextOffset  int           `json:"next_offset"`
}

// QuarantineInterval describes one [PoisonTs, RestoredTs) interval in QuarantinedRows.
type QuarantineInterval struct {
	IncidentID string     `json:"incident_id"`
	PoisonTs   time.Time  `json:"poison_ts"`
	RestoredTs *time.Time `json:"restored_ts,omitempty"`
}

// RowWriteHistoryEntry describes one RowWrites entry joined with its authoring step.
type RowWriteHistoryEntry struct {
	StepID     string    `json:"step_id"`
	AgentID    string    `json:"agent_id"`
	Kind       string    `json:"kind"`
	Status     string    `json:"status"`
	IncidentID string    `json:"incident_id,omitempty"`
	Op         string    `json:"op"`
	CommitTs   time.Time `json:"commit_ts"`
}

// RowHistory is returned by GET /v1/tables/{table}/history.
type RowHistory struct {
	Table               string                 `json:"table"`
	RowKey              string                 `json:"row_key"`
	QuarantineIntervals []QuarantineInterval   `json:"quarantine_intervals"`
	Writes              []RowWriteHistoryEntry `json:"writes"`
}

// RowDiff is returned by GET /v1/tables/{table}/diff.
type RowDiff struct {
	Table            string         `json:"table"`
	RowKey           string         `json:"row_key"`
	CommitTs         time.Time      `json:"commit_ts"`
	RetentionExpired bool           `json:"retention_expired"`
	Before           map[string]any `json:"before"`
	After            map[string]any `json:"after"`
	ChangedColumns   []string       `json:"changed_columns"`
}
