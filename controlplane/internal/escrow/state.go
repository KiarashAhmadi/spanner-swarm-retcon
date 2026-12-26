package escrow

import (
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	// DefaultStuckThreshold is the default age after which a SENDING action is
	// retried by the crash-recovery sweeper (D10, docs/contracts.md §7).
	DefaultStuckThreshold = 30 * time.Second

	// DefaultSweepInterval is how often the crash-recovery sweeper scans for
	// stuck SENDING actions.
	DefaultSweepInterval = 10 * time.Second

	// DefaultReceiveDuration is the server-side RECEIVE_retcon_ActionQueue window.
	DefaultReceiveDuration = "20m"
)

// ClaimDecision captures the transactional gate decision for an action before
// moving it to SENDING (I9, D10).
type ClaimDecision int

const (
	ClaimProceed ClaimDecision = iota
	ClaimSkipNotPending
	ClaimSkipHoldNotExpired
	ClaimSkipQuarantined
)

// EvaluateClaim checks I9 preconditions: the action must be PENDING, its source
// step must be CLEAN, and its hold window must have elapsed (HoldUntil <= now).
func EvaluateClaim(actionStatus, stepStatus string, holdUntil, now time.Time) ClaimDecision {
	if actionStatus != store.ActionStatusPending {
		return ClaimSkipNotPending
	}
	if stepStatus != store.StepStatusClean {
		return ClaimSkipQuarantined
	}
	if holdUntil.After(now) {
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
