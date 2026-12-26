// Package store defines shared Retcon schema constants, row-key encoding,
// dynamic INFORMATION_SCHEMA catalog discovery, and RETCON step builders.
package store

const (
	// Tracking columns carried by every business table (D2).
	ColRetconStepID   = "RetconStepId"
	ColRetconCommitTs = "RetconCommitTs"

	// Reserved identifiers.
	UntrackedSourceStepID = "untracked"
	RetconAgentID         = "retcon"

	// Default escrow hold window for action types without an EscrowPolicies row.
	DefaultHoldSeconds int64 = 900
)

// AgentSteps.Kind values.
const (
	StepKindAgent  = "AGENT"
	StepKindHuman  = "HUMAN"
	StepKindRetcon = "RETCON"
	StepKindImport = "IMPORT"
)

// AgentSteps.Status values.
const (
	StepStatusClean       = "CLEAN"
	StepStatusQuarantined = "QUARANTINED"
)

// RowWrites.Op values.
const (
	OpInsert = "INSERT"
	OpUpdate = "UPDATE"
	OpDelete = "DELETE"
)

// StepInputs.Kind values.
const (
	InputKindRead    = "READ"
	InputKindTurn    = "TURN"
	InputKindHandoff = "HANDOFF"
)

// StepScopes.Kind values.
const (
	ScopeKindGet       = "GET"
	ScopeKindQuery     = "QUERY"
	ScopeKindAggregate = "AGGREGATE"
	ScopeKindVector    = "VECTOR"
	ScopeKindSQL       = "SQL"
)

// Handoffs.Status values.
const (
	HandoffStatusQueued    = "QUEUED"
	HandoffStatusConsumed  = "CONSUMED"
	HandoffStatusCancelled = "CANCELLED"
)

// EscrowPolicies.RiskTier values.
const (
	RiskTierLow    = "LOW"
	RiskTierMedium = "MEDIUM"
	RiskTierHigh   = "HIGH"
)

// Actions.Status values.
const (
	ActionStatusPending              = "PENDING"
	ActionStatusSending              = "SENDING"
	ActionStatusSent                 = "SENT"
	ActionStatusCancelled            = "CANCELLED"
	ActionStatusCompensationRequired = "COMPENSATION_REQUIRED"
)

// Incidents.Phase values.
const (
	IncidentPhaseFlagged    = "FLAGGED"
	IncidentPhaseContaining = "CONTAINING"
	IncidentPhaseContained  = "CONTAINED"
	IncidentPhaseResolving  = "RESOLVING"
	IncidentPhaseReview     = "REVIEW"
	IncidentPhaseResolved   = "RESOLVED"
)

// ReviewItems.Reason values.
const (
	ReviewReasonOverlap             = "OVERLAP"
	ReviewReasonEditedInsert        = "EDITED_INSERT"
	ReviewReasonRetentionExpired    = "RETENTION_EXPIRED"
	ReviewReasonReferentialConflict = "REFERENTIAL_CONFLICT"
)

// ChildRef.Kind values describing parent-child referential relationships.
const (
	ChildRefKindInterleave = "INTERLEAVE"
	ChildRefKindForeignKey = "FOREIGN_KEY"
)

// ReviewItems.Status values.
const (
	ReviewStatusOpen     = "OPEN"
	ReviewStatusResolved = "RESOLVED"
)

// ReviewItems.Choice values.
const (
	ReviewChoiceKeepCurrent = "keep_current"
	ReviewChoiceRestoreBase = "restore_base"
)

// StreamPartitions.State values.
const (
	StreamStateCreated  = "CREATED"
	StreamStateRunning  = "RUNNING"
	StreamStateFinished = "FINISHED"
)
