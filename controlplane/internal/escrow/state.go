package escrow

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	// DefaultStuckThreshold is the default age after which a SENDING action is
	// retried by the crash-recovery sweeper (D10, docs/contracts.md §7).
	DefaultStuckThreshold = 30 * time.Second

	// DefaultSweepInterval is how often the crash-recovery and compensation
	// sweepers scan retcon.Actions.
	DefaultSweepInterval = 10 * time.Second

	// DefaultReceiveDuration is the server-side RECEIVE_retcon_ActionQueue window.
	DefaultReceiveDuration = "20m"

	// DefaultPolicyRefreshInterval is how often the sink router reloads
	// retcon.EscrowPolicies from Spanner.
	DefaultPolicyRefreshInterval = 30 * time.Second
)

// retcon.Actions.ApprovalStatus values (M7.3).
const (
	ApprovalStatusRequired = "REQUIRED"
	ApprovalStatusApproved = "APPROVED"
	ApprovalStatusRejected = "REJECTED"
)

// retcon.Actions.CompensationStatus values (M7.3, D23).
const (
	CompensationStatusSending = "SENDING"
	CompensationStatusSent    = "SENT"
)

// retcon.EscrowPolicies.SinkType / CompensationSinkType values (M7.3).
const (
	SinkTypeLog      = "LOG"
	SinkTypeHTTP     = "HTTP"
	SinkTypePubSub   = "PUBSUB"
	SinkTypeWorkflow = "WORKFLOW"
)

// ClaimDecision captures the transactional gate decision for an action before
// moving it to SENDING (I9, D10).
type ClaimDecision int

const (
	ClaimProceed ClaimDecision = iota
	ClaimSkipNotPending
	ClaimSkipHoldNotExpired
	ClaimSkipQuarantined
	ClaimSkipApprovalRequired
)

// ClaimInput bundles all state evaluated inside the transactional claim gate (I9).
type ClaimInput struct {
	ActionStatus    string
	StepStatus      string
	ApprovalStatus  string
	HoldUntil       time.Time
	CreatedAt       time.Time
	Now             time.Time
	Payload         json.RawMessage
	HasPolicy       bool
	PolicyHoldSec   int64
	PolicyHoldRules []HoldRule
}

// EvaluateClaim checks I9 preconditions: the action must be PENDING, its source
// step must be CLEAN, and its hold window must have elapsed (HoldUntil <= now).
func EvaluateClaim(actionStatus, stepStatus string, holdUntil, now time.Time) ClaimDecision {
	return EvaluateClaimFull(ClaimInput{
		ActionStatus: actionStatus,
		StepStatus:   stepStatus,
		HoldUntil:    holdUntil,
		Now:          now,
	})
}

// EvaluateClaimFull enforces all I9 claim-gate preconditions:
//  1. Action Status must be PENDING.
//  2. Source step Status must be CLEAN.
//  3. ApprovalStatus must not be REQUIRED or REJECTED; if the live policy's
//     HoldRules require approval, ApprovalStatus must be APPROVED.
//  4. Effective hold deadline = max(HoldUntil, CreatedAt + evaluated HoldSeconds)
//     must have elapsed (<= Now), so an out-of-date SDK cannot shorten a hold.
func EvaluateClaimFull(in ClaimInput) ClaimDecision {
	if in.ActionStatus != store.ActionStatusPending {
		return ClaimSkipNotPending
	}
	if in.StepStatus != store.StepStatusClean {
		return ClaimSkipQuarantined
	}

	approval := strings.ToUpper(strings.TrimSpace(in.ApprovalStatus))
	if approval == ApprovalStatusRequired || approval == ApprovalStatusRejected {
		return ClaimSkipApprovalRequired
	}

	effectiveHoldUntil := in.HoldUntil
	if in.HasPolicy {
		eval := EvaluateHoldRules(in.PolicyHoldSec, in.PolicyHoldRules, in.Payload)
		if eval.RequireApproval && approval != ApprovalStatusApproved {
			return ClaimSkipApprovalRequired
		}
		if !in.CreatedAt.IsZero() {
			policyHoldUntil := in.CreatedAt.Add(time.Duration(eval.HoldSeconds) * time.Second)
			if policyHoldUntil.After(effectiveHoldUntil) {
				effectiveHoldUntil = policyHoldUntil
			}
		}
	}

	if effectiveHoldUntil.After(in.Now) {
		return ClaimSkipHoldNotExpired
	}
	return ClaimProceed
}

// CompletionTransition computes the post-send status transition (D10, I9).
// If containment already moved the action to COMPENSATION_REQUIRED while it was
// SENDING, that status is preserved and only SentAt is recorded.
func CompletionTransition(currentStatus string) (nextStatus string, setStatus bool, setSentAt bool) {
	switch currentStatus {
	case store.ActionStatusSending:
		return store.ActionStatusSent, true, true
	case store.ActionStatusCompensationRequired:
		return store.ActionStatusCompensationRequired, false, true
	default:
		return currentStatus, false, false
	}
}

// IsStuckSending returns true when an action has remained in SENDING for at
// least threshold, making it eligible for crash-recovery re-dispatch using the
// same ActionID as Idempotency-Key.
func IsStuckSending(status string, sendingAt, now time.Time, threshold time.Duration) bool {
	if status != store.ActionStatusSending || sendingAt.IsZero() {
		return false
	}
	if threshold <= 0 {
		return true
	}
	return !now.Before(sendingAt.Add(threshold))
}

// CanClaimCompensation reports whether an action is eligible to have its
// compensation event claimed and sent by the dispatcher sweeper (D10, D23, I9).
// An action is claimable only when:
//  1. Status is COMPENSATION_REQUIRED,
//  2. SentAt is set (the original side effect was actually dispatched),
//  3. CompensationSentAt is unset, and
//  4. Either CompensationStatus is unset (NULL/empty), or CompensationStatus is
//     SENDING and CompensationSendingAt is unset (zero) or at least threshold
//     older than now.
func CanClaimCompensation(
	actionStatus string,
	sentAtSet bool,
	compStatus string,
	compSentAtSet bool,
	compSendingAt time.Time,
	now time.Time,
	threshold time.Duration,
) bool {
	if actionStatus != store.ActionStatusCompensationRequired {
		return false
	}
	if !sentAtSet || compSentAtSet {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(compStatus)) {
	case "":
		return true
	case CompensationStatusSending:
		if compSendingAt.IsZero() || threshold <= 0 {
			return true
		}
		return !now.Before(compSendingAt.Add(threshold))
	default:
		return false
	}
}

// CompensationIdempotencyKey returns the stable idempotency key for a
// compensation event (docs/contracts.md §7, D23).
func CompensationIdempotencyKey(actionID string) string {
	return actionID + ":compensation"
}
