package replay

import (
	"context"
	"errors"
	"fmt"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// Replay performs healing replay (M5.4, D6) for a RESOLVED incident by computing
// its contaminated cone via lineage.BlastRadius and atomically re-queuing legitimate
// external handoffs consumed by contaminated steps.
func Replay(ctx context.Context, client *spanner.Client, incidentID string, includeRoot bool) (*ReplayResult, error) {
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
	if phase != store.IncidentPhaseResolved {
		return nil, fmt.Errorf("%w: incident %s is in phase %s", ErrNotResolved, incidentID, phase)
	}

	cone, err := lineage.BlastRadius(ctx, ro, flaggedStepID, incidentID)
	if err != nil {
		if errors.Is(err, lineage.ErrStepNotFound) {
			return nil, fmt.Errorf("%w: %v", ErrNotFound, err)
		}
		return nil, fmt.Errorf("blast radius for replay of incident %s: %w", incidentID, err)
	}

	coneSteps := make(map[string]bool, len(cone.Steps))
	for _, s := range cone.Steps {
		coneSteps[s.StepID] = true
	}

	return ReplayWithCone(ctx, client, incidentID, flaggedStepID, coneSteps, includeRoot)
}
