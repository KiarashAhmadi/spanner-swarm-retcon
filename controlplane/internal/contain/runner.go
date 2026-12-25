package contain

import (
	"context"
	"fmt"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
)

// backend abstracts Spanner transactions so the containment state machine can
// be unit-tested offline as well as run against real Cloud Spanner.
type backend interface {
	// FlagStep creates or fetches the incident for req.StepID and atomically
	// quarantines the flagged step alone (including its rows, actions, handoffs,
	// and queue messages per I4).
	FlagStep(ctx context.Context, req FlagRequest, newIncidentID string) (*Incident, error)

	// LoadIncident reads an Incidents row by ID.
	LoadIncident(ctx context.Context, incidentID string) (*Incident, error)

	// StrongSweep executes BlastRadius and reads the incident's existing
	// QuarantinedRows on a single fresh strong ReadOnlyTransaction (I5).
	StrongSweep(ctx context.Context, flaggedStepID, incidentID string) (*lineage.Cone, map[lineage.RowRef]time.Time, error)

	// QuarantineBatch atomically quarantines one batch of steps, upserts their
	// QuarantinedRows with minimum PoisonTs, transitions Actions/Handoffs and
	// deletes cancelled queue messages, and moves Incidents.Phase FLAGGED ->
	// CONTAINING, all in one ReadWriteTransaction (I4).
	QuarantineBatch(ctx context.Context, incidentID string, batch BatchPlan) error

	// RecordSweep increments Incidents.Sweeps after a non-empty sweep.
	RecordSweep(ctx context.Context, incidentID string) error

	// MarkContained increments Incidents.Sweeps for the final confirming clean
	// sweep and sets Phase='CONTAINED' and ContainedAt=PENDING_COMMIT_TIMESTAMP()
	// if still FLAGGED or CONTAINING. Returns the updated Incident.
	MarkContained(ctx context.Context, incidentID string) (*Incident, error)

	// ListIncompleteIncidents returns all incidents in FLAGGED, CONTAINING, or
	// RESOLVING phases.
	ListIncompleteIncidents(ctx context.Context) ([]Incident, error)
}

// Runner executes live containment sweeps and crash-safe resume against Spanner.
type Runner struct {
	backend backend
	opts    options
}

func newRunnerWithBackend(b backend, opts ...Option) *Runner {
	cfg := options{
		batchSize: DefaultBatchSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Runner{
		backend: b,
		opts:    cfg,
	}
}

// FlagAndContain creates (or fetches an existing) incident for req.StepID,
// quarantines the flagged step alone first, and runs strong-read containment
// sweeps until fixed-point convergence (I4, I5, I6, I8).
func (r *Runner) FlagAndContain(ctx context.Context, req FlagRequest) (*Incident, error) {
	if req.StepID == "" {
		return nil, fmt.Errorf("%w: empty step_id", ErrStepNotFound)
	}
	if req.FlaggedBy == "" {
		return nil, fmt.Errorf("contain: flagged_by is required")
	}

	newID := ""
	if r.opts.idGenerator != nil {
		newID = r.opts.idGenerator()
	}

	inc, err := r.backend.FlagStep(ctx, req, newID)
	if err != nil {
		return nil, err
	}

	if IsContainedOrLater(inc.Phase) {
		cone, _, err := r.backend.StrongSweep(ctx, inc.FlaggedStepID, inc.IncidentID)
		if err != nil {
			return nil, fmt.Errorf("contain: count cone steps for existing incident %s: %w", inc.IncidentID, err)
		}
		inc.Steps = len(cone.Steps)
		return inc, nil
	}

	return r.runSweeps(ctx, inc)
}

// ContainIncident resumes containment for an existing incident from Spanner
// state (I8). If the incident is already CONTAINED or later, it returns the
// incident with its current cone step count without mutating state.
func (r *Runner) ContainIncident(ctx context.Context, incidentID string) (*Incident, error) {
	inc, err := r.backend.LoadIncident(ctx, incidentID)
	if err != nil {
		return nil, err
	}
	if IsContainedOrLater(inc.Phase) {
		cone, _, err := r.backend.StrongSweep(ctx, inc.FlaggedStepID, inc.IncidentID)
		if err != nil {
			return nil, fmt.Errorf("contain: count cone steps for incident %s: %w", inc.IncidentID, err)
		}
		inc.Steps = len(cone.Steps)
		return inc, nil
	}
	return r.runSweeps(ctx, inc)
}

// GetIncident fetches an incident and computes its current blast-radius step count.
func (r *Runner) GetIncident(ctx context.Context, incidentID string) (*Incident, error) {
	inc, err := r.backend.LoadIncident(ctx, incidentID)
	if err != nil {
		return nil, err
	}
	cone, _, err := r.backend.StrongSweep(ctx, inc.FlaggedStepID, inc.IncidentID)
	if err != nil {
		return nil, fmt.Errorf("contain: count cone steps for incident %s: %w", inc.IncidentID, err)
	}
	inc.Steps = len(cone.Steps)
	return inc, nil
}

// ResumeAll resumes every incident currently in FLAGGED, CONTAINING, or
// RESOLVING. Incidents in FLAGGED or CONTAINING run containment; incidents in
// RESOLVING invoke resolveFn when provided.
func (r *Runner) ResumeAll(ctx context.Context, resolveFn func(ctx context.Context, incidentID string) error) (*ResumeResult, error) {
	incomplete, err := r.backend.ListIncompleteIncidents(ctx)
	if err != nil {
		return nil, fmt.Errorf("contain: list incomplete incidents: %w", err)
	}

	res := &ResumeResult{
		Resumed:   []string{},
		Contained: []string{},
		Resolved:  []string{},
	}

	for _, inc := range incomplete {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		switch inc.Phase {
		case incidentPhaseFlagged, incidentPhaseContaining:
			if _, err := r.ContainIncident(ctx, inc.IncidentID); err != nil {
				if res.Errors == nil {
					res.Errors = make(map[string]string)
				}
				res.Errors[inc.IncidentID] = err.Error()
				continue
			}
			res.Resumed = append(res.Resumed, inc.IncidentID)
			res.Contained = append(res.Contained, inc.IncidentID)
		case incidentPhaseResolving:
			if resolveFn == nil {
				continue
			}
			if err := resolveFn(ctx, inc.IncidentID); err != nil {
				if res.Errors == nil {
					res.Errors = make(map[string]string)
				}
				res.Errors[inc.IncidentID] = err.Error()
				continue
			}
			res.Resumed = append(res.Resumed, inc.IncidentID)
			res.Resolved = append(res.Resolved, inc.IncidentID)
		}
	}
	return res, nil
}

func (r *Runner) runSweeps(ctx context.Context, inc *Incident) (*Incident, error) {
	sweepNum := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sweepNum++

		cone, existingQuarantined, err := r.backend.StrongSweep(ctx, inc.FlaggedStepID, inc.IncidentID)
		if err != nil {
			return nil, fmt.Errorf("contain: strong sweep %d for incident %s: %w", sweepNum, inc.IncidentID, err)
		}

		batches := PlanSweep(cone, existingQuarantined, r.opts.batchSize)
		if len(batches) == 0 {
			// Confirming strong-read sweep found nothing new (I5).
			updated, err := r.backend.MarkContained(ctx, inc.IncidentID)
			if err != nil {
				return nil, fmt.Errorf("contain: mark contained for incident %s: %w", inc.IncidentID, err)
			}
			updated.Steps = len(cone.Steps)
			return updated, nil
		}

		for batchIdx, batch := range batches {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := r.backend.QuarantineBatch(ctx, inc.IncidentID, batch); err != nil {
				return nil, fmt.Errorf("contain: quarantine batch %d (sweep %d) for incident %s: %w",
					batchIdx+1, sweepNum, inc.IncidentID, err)
			}
			if r.opts.afterBatchHook != nil {
				if err := r.opts.afterBatchHook(ctx, sweepNum, batchIdx+1); err != nil {
					return nil, err
				}
			}
		}

		if err := r.backend.RecordSweep(ctx, inc.IncidentID); err != nil {
			return nil, fmt.Errorf("contain: record sweep %d for incident %s: %w", sweepNum, inc.IncidentID, err)
		}
	}
}
