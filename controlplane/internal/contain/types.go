package contain

import (
	"context"
	"errors"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
)

const (
	// DefaultBatchSize is the maximum number of steps quarantined per
	// ReadWriteTransaction, per docs/contracts.md §6.
	DefaultBatchSize = 25
)

var (
	// ErrStepNotFound is returned when the flagged step does not exist.
	ErrStepNotFound = errors.New("contain: step not found")
	// ErrIncidentNotFound is returned when an incident ID does not exist.
	ErrIncidentNotFound = errors.New("contain: incident not found")
)

// FlagRequest is the input to FlagAndContain.
type FlagRequest struct {
	StepID    string `json:"step_id"`
	Reason    string `json:"reason"`
	FlaggedBy string `json:"flagged_by"`
}

// Incident describes a Retcon incident and its containment progress.
type Incident struct {
	IncidentID    string     `json:"incident_id"`
	FlaggedStepID string     `json:"flagged_step_id"`
	Reason        string     `json:"reason,omitempty"`
	FlaggedBy     string     `json:"flagged_by"`
	Phase         string     `json:"phase"`
	Steps         int        `json:"steps"`
	Sweeps        int64      `json:"sweeps"`
	CreatedAt     time.Time  `json:"created_at"`
	ContainedAt   *time.Time `json:"contained_at,omitempty"`
	ResolvedAt    *time.Time `json:"resolved_at,omitempty"`
}

// ResumeResult reports what ResumeAll resumed.
type ResumeResult struct {
	Resumed   []string          `json:"resumed"`
	Contained []string          `json:"contained"`
	Resolved  []string          `json:"resolved"`
	Errors    map[string]string `json:"errors,omitempty"`
}

// BatchPlan is the deterministic set of steps and row poison timestamps to
// quarantine in a single ReadWriteTransaction.
type BatchPlan struct {
	StepIDs        []string
	RowMinPoisonTs map[lineage.RowRef]time.Time
}

// AfterBatchHook is invoked after a batch commits. Returning a non-nil error
// aborts the containment loop so tests can verify crash/resume behavior (I8).
type AfterBatchHook func(ctx context.Context, sweep int, batch int) error

// Option configures a Runner.
type Option func(*options)

type options struct {
	batchSize      int
	afterBatchHook AfterBatchHook
	idGenerator    func() string
}

// WithBatchSize overrides the maximum number of steps quarantined per batch
// transaction (defaults to DefaultBatchSize = 25).
func WithBatchSize(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.batchSize = n
		}
	}
}

// WithAfterBatchHook registers a hook called after each batch transaction commits.
// Intended for deterministic crash/resume testing (I8).
func WithAfterBatchHook(fn AfterBatchHook) Option {
	return func(o *options) {
		o.afterBatchHook = fn
	}
}

// withIDGenerator overrides UUID generation in offline unit tests.
func withIDGenerator(fn func() string) Option {
	return func(o *options) {
		o.idGenerator = fn
	}
}
