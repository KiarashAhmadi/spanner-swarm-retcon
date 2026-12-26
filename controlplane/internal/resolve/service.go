package resolve

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// ConeInputFromLineage converts a lineage.Cone into the ConeInput consumed by
// PreviewFromCone and ResolveFromCone.
func ConeInputFromLineage(c *lineage.Cone) ConeInput {
	if c == nil {
		return ConeInput{}
	}
	rows := make([]RowTarget, len(c.Rows))
	for i, r := range c.Rows {
		rows[i] = RowTarget{
			TableName:   r.TableName,
			RowKey:      r.RowKey,
			CommitTimes: append([]time.Time(nil), r.CommitTimes...),
		}
	}
	actions := make([]ActionPreview, len(c.Actions))
	for i, a := range c.Actions {
		actions[i] = ActionPreview{
			ActionID:       a.ActionID,
			StepID:         a.StepID,
			ActionType:     a.ActionType,
			CurrentStatus:  a.Status,
			PlannedOutcome: PlanActionOutcome(a.Status),
		}
	}
	handoffs := make([]HandoffPreview, len(c.Handoffs))
	for i, h := range c.Handoffs {
		handoffs[i] = HandoffPreview{
			HandoffID:      h.HandoffID,
			StepID:         h.StepID,
			ToAgent:        h.ToAgent,
			CurrentStatus:  h.Status,
			PlannedOutcome: PlanHandoffOutcome(h.Status),
		}
	}
	return ConeInput{
		Steps:    c.StepIDs(),
		Rows:     rows,
		Actions:  actions,
		Handoffs: handoffs,
	}
}

// Preview computes the full dry-run blast-radius undo plan for stepID using a single
// strong ReadOnlyTransaction plus immutable MVCC reads, mutating zero rows (M3.1, I12).
func Preview(ctx context.Context, client *spanner.Client, stepID string) (*PreviewResult, error) {
	if stepID == "" {
		return nil, fmt.Errorf("%w: step_id is required", ErrInvalidInput)
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	// If an incident already exists for this step, pass its IncidentId so RestoredTs
	// upper bounds on QuarantinedRows are respected.
	var incidentID string
	incIter := ro.Query(ctx, spanner.Statement{
		SQL:    `SELECT IncidentId FROM retcon.Incidents WHERE FlaggedStepId = @stepID`,
		Params: map[string]any{"stepID": stepID},
	})
	if row, err := incIter.Next(); err == nil {
		_ = row.Columns(&incidentID)
	} else if err != iterator.Done {
		incIter.Stop()
		return nil, fmt.Errorf("lookup incident for step %s: %w", stepID, err)
	}
	incIter.Stop()

	cone, err := lineage.BlastRadius(ctx, ro, stepID, incidentID)
	if err != nil {
		if errors.Is(err, lineage.ErrStepNotFound) {
			return nil, fmt.Errorf("%w: %v", ErrNotFound, err)
		}
		return nil, fmt.Errorf("blast radius for step %s: %w", stepID, err)
	}

	return PreviewFromCone(ctx, client, ro, stepID, ConeInputFromLineage(cone))
}

// Resolve executes surgical MVCC undo for a contained incident with default options (M3.2–M3.3).
func Resolve(ctx context.Context, client *spanner.Client, incidentID string) (*ResolveResult, error) {
	return ResolveWithOptions(ctx, client, incidentID, Options{})
}

// ResolveWithOptions executes surgical MVCC undo for a contained (or mid-resolving) incident.
func ResolveWithOptions(ctx context.Context, client *spanner.Client, incidentID string, opts Options) (*ResolveResult, error) {
	if incidentID == "" {
		return nil, fmt.Errorf("%w: incident_id is required", ErrInvalidInput)
	}

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	incRow, err := ro.ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"FlaggedStepId", "Phase"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, fmt.Errorf("%w: incident %s", ErrNotFound, incidentID)
		}
		return nil, fmt.Errorf("read incident %s: %w", incidentID, err)
	}
	var flaggedStepID, phase string
	if err := incRow.Columns(&flaggedStepID, &phase); err != nil {
		return nil, fmt.Errorf("scan incident %s: %w", incidentID, err)
	}

	switch phase {
	case store.IncidentPhaseResolved, store.IncidentPhaseReview:
		openCount, err := countOpenReviewsReadOnly(ctx, client, incidentID)
		if err != nil {
			return nil, err
		}
		return &ResolveResult{
			IncidentID:   incidentID,
			Phase:        phase,
			Rows:         []RowPlan{},
			OpenReviews:  openCount,
			AlreadyFinal: true,
		}, nil
	case store.IncidentPhaseContained, store.IncidentPhaseResolving:
		// Proceed with blast-radius lookup and resolution.
	default:
		return nil, fmt.Errorf("%w: incident %s is in phase %s", ErrNotContained, incidentID, phase)
	}

	cone, err := lineage.BlastRadius(ctx, ro, flaggedStepID, incidentID)
	if err != nil {
		if errors.Is(err, lineage.ErrStepNotFound) {
			return nil, fmt.Errorf("%w: %v", ErrNotFound, err)
		}
		return nil, fmt.Errorf("blast radius for incident %s: %w", incidentID, err)
	}

	return ResolveFromCone(ctx, client, incidentID, ConeInputFromLineage(cone), opts)
}
