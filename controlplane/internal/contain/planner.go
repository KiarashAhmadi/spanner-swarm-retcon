package contain

import (
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// Status and phase aliases referencing store constants (docs/contracts.md §3).
const (
	stepStatusClean       = store.StepStatusClean
	stepStatusQuarantined = store.StepStatusQuarantined

	actionStatusPending              = store.ActionStatusPending
	actionStatusSending              = store.ActionStatusSending
	actionStatusSent                 = store.ActionStatusSent
	actionStatusCancelled            = store.ActionStatusCancelled
	actionStatusCompensationRequired = store.ActionStatusCompensationRequired

	handoffStatusQueued    = store.HandoffStatusQueued
	handoffStatusConsumed  = store.HandoffStatusConsumed
	handoffStatusCancelled = store.HandoffStatusCancelled

	incidentPhaseFlagged    = store.IncidentPhaseFlagged
	incidentPhaseContaining = store.IncidentPhaseContaining
	incidentPhaseContained  = store.IncidentPhaseContained
	incidentPhaseResolving  = store.IncidentPhaseResolving
	incidentPhaseReview     = store.IncidentPhaseReview
	incidentPhaseResolved   = store.IncidentPhaseResolved
)

// PlanSweep inspects a strong-read blast-radius Cone and the incident's current
// QuarantinedRows poison timestamps, returning batches of up to batchSize steps
// that still require quarantine updates. Returning nil/empty means the sweep
// found nothing new and containment has converged (I5).
func PlanSweep(cone *lineage.Cone, existingQuarantined map[lineage.RowRef]time.Time, batchSize int) []BatchPlan {
	if cone == nil || len(cone.Steps) == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	writesByStep := cone.WritesByStep()

	actionNeedsWorkByStep := make(map[string]bool)
	for _, a := range cone.Actions {
		if _, _, changed := NextActionStatus(a.Status); changed {
			actionNeedsWorkByStep[a.StepID] = true
		}
	}

	handoffNeedsWorkByStep := make(map[string]bool)
	for _, h := range cone.Handoffs {
		if _, _, changed := NextHandoffStatus(h.Status); changed {
			handoffNeedsWorkByStep[h.StepID] = true
		}
	}

	var pendingSteps []string
	for _, s := range cone.Steps {
		needsWork := s.Status != stepStatusQuarantined ||
			actionNeedsWorkByStep[s.StepID] ||
			handoffNeedsWorkByStep[s.StepID]

		if !needsWork {
			for _, w := range writesByStep[s.StepID] {
				ref := lineage.RowRef{TableName: w.TableName, RowKey: w.RowKey}
				existingTs, exists := existingQuarantined[ref]
				if ShouldUpsertQuarantinedRow(exists, existingTs, w.CommitTs) {
					needsWork = true
					break
				}
			}
		}

		if needsWork {
			pendingSteps = append(pendingSteps, s.StepID)
		}
	}

	if len(pendingSteps) == 0 {
		return nil
	}

	var batches []BatchPlan
	for start := 0; start < len(pendingSteps); start += batchSize {
		end := start + batchSize
		if end > len(pendingSteps) {
			end = len(pendingSteps)
		}
		stepIDs := append([]string(nil), pendingSteps[start:end]...)
		rowMin := make(map[lineage.RowRef]time.Time)
		for _, sid := range stepIDs {
			for _, w := range writesByStep[sid] {
				ref := lineage.RowRef{TableName: w.TableName, RowKey: w.RowKey}
				if cur, ok := rowMin[ref]; !ok || w.CommitTs.Before(cur) {
					rowMin[ref] = w.CommitTs
				}
			}
		}
		batches = append(batches, BatchPlan{
			StepIDs:        stepIDs,
			RowMinPoisonTs: rowMin,
		})
	}
	return batches
}

// ShouldUpdateStep reports whether an AgentSteps row needs to be updated to
// QUARANTINED and whether its IncidentId should be populated.
// An existing non-empty IncidentId (belonging to an overlapping incident) is
// never overwritten.
func ShouldUpdateStep(currentStatus, existingIncidentID string) (needUpdate bool, setIncidentID bool) {
	if currentStatus == stepStatusQuarantined {
		if existingIncidentID == "" {
			return true, true
		}
		return false, false
	}
	return true, existingIncidentID == ""
}

// ShouldUpsertQuarantinedRow reports whether QuarantinedRows for this incident
// needs to be inserted or lowered to newPoisonTs.
func ShouldUpsertQuarantinedRow(exists bool, existingPoisonTs, newPoisonTs time.Time) bool {
	if !exists {
		return true
	}
	return newPoisonTs.Before(existingPoisonTs)
}

// NextActionStatus computes the containment transition for an Actions row.
// PENDING -> CANCELLED (and delete ActionQueue message in the same txn, I4).
// SENDING / SENT -> COMPENSATION_REQUIRED.
// CANCELLED / COMPENSATION_REQUIRED -> no-op.
func NextActionStatus(currentStatus string) (nextStatus string, deleteQueue bool, changed bool) {
	switch currentStatus {
	case actionStatusPending:
		return actionStatusCancelled, true, true
	case actionStatusSending, actionStatusSent:
		return actionStatusCompensationRequired, false, true
	default:
		return currentStatus, false, false
	}
}

// NextHandoffStatus computes the containment transition for a Handoffs row.
// QUEUED -> CANCELLED (and delete HandoffQueue message in the same txn, I4).
// CONSUMED / CANCELLED -> no-op.
func NextHandoffStatus(currentStatus string) (nextStatus string, deleteQueue bool, changed bool) {
	if currentStatus == handoffStatusQueued {
		return handoffStatusCancelled, true, true
	}
	return currentStatus, false, false
}

// IsContainedOrLater reports whether an incident has already completed containment.
func IsContainedOrLater(phase string) bool {
	switch phase {
	case incidentPhaseContained, incidentPhaseResolving, incidentPhaseReview, incidentPhaseResolved:
		return true
	default:
		return false
	}
}
