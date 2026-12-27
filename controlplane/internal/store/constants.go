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
	ReviewReasonPolicyReview        = "POLICY_REVIEW"
	ReviewReasonConstraintViolation = "CONSTRAINT_VIOLATION"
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
	ReviewChoiceApplyPolicy = "apply_policy"
)

// ReversalConfig mode and key_columns directive values (APPEND_REVERSAL).
const (
	ReversalModeRow            = "ROW"
	ReversalModeAction         = "ACTION"
	ReversalKeyGenerateUUID    = "GENERATE_UUID"
	ReversalKeyCommitTimestamp = "COMMIT_TIMESTAMP"
)

// StreamPartitions.State values.
const (
	StreamStateCreated  = "CREATED"
	StreamStateRunning  = "RUNNING"
	StreamStateFinished = "FINISHED"
)

// TablePolicies.Policy values.
const (
	PolicyMVCCRestore     = "MVCC_RESTORE"
	PolicyAppendReversal  = "APPEND_REVERSAL"
	PolicyDeltaReconcile  = "DELTA_RECONCILE"
	PolicyReviewAlways    = "REVIEW_ALWAYS"
	PolicyReadOnlyTracked = "READ_ONLY_TRACKED"
)

// DriftRules.Disposition values.
const (
	DriftDispositionTrusted = "TRUSTED"
	DriftDispositionDrift   = "DRIFT"
)

// Alerts.Kind values.
const (
	AlertKindQuarantinedRowMutated = "QUARANTINED_ROW_MUTATED_EXTERNALLY"
	AlertKindGuardBreach           = "GUARD_BREACH"
)

// Alerts.Severity values.
const (
	AlertSeverityLow    = "LOW"
	AlertSeverityMedium = "MEDIUM"
	AlertSeverityHigh   = "HIGH"
)

// GuardRules.Mode and GuardTriggers.Mode values.
const (
	GuardModeContain = "CONTAIN"
	GuardModePreview = "PREVIEW"
)

// Actions.ApprovalStatus values.
const (
	ApprovalStatusRequired = "REQUIRED"
	ApprovalStatusApproved = "APPROVED"
	ApprovalStatusRejected = "REJECTED"
)
