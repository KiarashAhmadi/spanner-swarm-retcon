package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var (
	// ErrNotFound indicates the requested incident was not found.
	ErrNotFound = errors.New("not found")
	// ErrNotResolved indicates healing replay was requested before the incident reached RESOLVED.
	ErrNotResolved = errors.New("incident is not resolved")
	// ErrInvalidInput indicates malformed request parameters.
	ErrInvalidInput = errors.New("invalid input")
)

// ReplayWithCone re-queues legitimate handoffs consumed by contaminated steps in coneSteps
// for a RESOLVED incident (docs/contracts.md, "Healing replay").
//
// In a single transaction it creates a RETCON step, inserts new Handoffs rows with
// ReplayOf = <original HandoffId>, and sends corresponding HandoffQueue messages.
// The unique index HandoffsByReplayOf makes replay idempotent across retries and re-runs.
func ReplayWithCone(
	ctx context.Context,
	client *spanner.Client,
	incidentID string,
	flaggedStepID string,
	coneSteps map[string]bool,
	includeRoot bool,
) (*ReplayResult, error) {
	if incidentID == "" {
		return nil, fmt.Errorf("%w: incident_id is required", ErrInvalidInput)
	}

	stepIDList := make([]string, 0, len(coneSteps))
	for s := range coneSteps {
		stepIDList = append(stepIDList, s)
	}

	var result ReplayResult
	txFn := func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		result = ReplayResult{
			IncidentID: incidentID,
			Replayed:   []ReplayedHandoff{},
		}

		// 1. All reads BEFORE buffering PENDING_COMMIT_TIMESTAMP() mutations.
		incRow, err := txn.ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"Phase", "FlaggedStepId"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return fmt.Errorf("%w: incident %s", ErrNotFound, incidentID)
			}
			return fmt.Errorf("read incident %s: %w", incidentID, err)
		}
		var phase, dbFlaggedStepID string
		if err := incRow.Columns(&phase, &dbFlaggedStepID); err != nil {
			return fmt.Errorf("scan incident %s: %w", incidentID, err)
		}
		if phase != store.IncidentPhaseResolved {
			return fmt.Errorf("%w: incident %s is in phase %s", ErrNotResolved, incidentID, phase)
		}
		if flaggedStepID == "" {
			flaggedStepID = dbFlaggedStepID
		}

		if len(stepIDList) == 0 {
			return nil
		}

		// Find handoffs consumed by any contaminated step using HandoffsByConsumer.
		consumedStmt := spanner.Statement{
			SQL: `SELECT HandoffId, StepId, ConsumedByStepId, ToAgent, Payload
			      FROM retcon.Handoffs
			      WHERE ConsumedByStepId IN UNNEST(@stepIDs)`,
			Params: map[string]any{"stepIDs": stepIDList},
		}
		consumedIter := txn.Query(ctx, consumedStmt)
		var consumed []HandoffCandidate
		payloadByID := make(map[string]spanner.NullJSON)
		for {
			row, err := consumedIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				consumedIter.Stop()
				return fmt.Errorf("query consumed handoffs: %w", err)
			}
			var hid, senderStep, consumerStep, toAgent string
			var payload spanner.NullJSON
			if err := row.Columns(&hid, &senderStep, &consumerStep, &toAgent, &payload); err != nil {
				consumedIter.Stop()
				return fmt.Errorf("scan consumed handoff: %w", err)
			}
			payloadStr := "{}"
			if payload.Valid {
				if b, err := json.Marshal(payload.Value); err == nil {
					payloadStr = string(b)
				}
			}
			consumed = append(consumed, HandoffCandidate{
				HandoffID:        hid,
				SenderStepID:     senderStep,
				ConsumedByStepID: consumerStep,
				ToAgent:          toAgent,
				PayloadJSON:      payloadStr,
			})
			payloadByID[hid] = payload
		}
		consumedIter.Stop()

		candidates := SelectReplayCandidates(flaggedStepID, coneSteps, consumed, includeRoot)
		if len(candidates) == 0 {
			return nil
		}

		// Check which candidates already have a replay handoff via HandoffsByReplayOf.
		candidateIDs := make([]string, len(candidates))
		for i, c := range candidates {
			candidateIDs[i] = c.HandoffID
		}
		existingByOrig := make(map[string]string)
		existStmt := spanner.Statement{
			SQL: `SELECT ReplayOf, HandoffId
			      FROM retcon.Handoffs
			      WHERE ReplayOf IN UNNEST(@origIDs)`,
			Params: map[string]any{"origIDs": candidateIDs},
		}
		existIter := txn.Query(ctx, existStmt)
		for {
			row, err := existIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				existIter.Stop()
				return fmt.Errorf("query existing replays: %w", err)
			}
			var origID, existingID string
			if err := row.Columns(&origID, &existingID); err != nil {
				existIter.Stop()
				return fmt.Errorf("scan existing replay: %w", err)
			}
			existingByOrig[origID] = existingID
		}
		existIter.Stop()

		// Separate already-replayed from new candidates.
		var toCreate []HandoffCandidate
		for _, c := range candidates {
			if existingID, ok := existingByOrig[c.HandoffID]; ok {
				result.Replayed = append(result.Replayed, ReplayedHandoff{
					OriginalHandoffID: c.HandoffID,
					NewHandoffID:      existingID,
					ToAgent:           c.ToAgent,
					AlreadyExisted:    true,
				})
				continue
			}
			toCreate = append(toCreate, c)
		}

		if len(toCreate) == 0 {
			return nil
		}

		// 2. Buffer RETCON step + new Handoffs (parent) + HandoffQueue sends (interleaved child).
		retconStepID := uuid.NewString()
		result.StepID = retconStepID

		var muts []*spanner.Mutation
		muts = append(muts, store.RetconStep(retconStepID, incidentID, nil)...)

		for _, c := range toCreate {
			newHandoffID := uuid.NewString()
			payload := payloadByID[c.HandoffID]
			if !payload.Valid {
				payload = spanner.NullJSON{Value: map[string]any{}, Valid: true}
			}

			muts = append(muts, spanner.Insert(
				store.TableHandoffs,
				[]string{"HandoffId", "StepId", "ToAgent", "Payload", "Status", "ReplayOf", "IncidentId", "CreatedAt"},
				[]any{
					newHandoffID,
					retconStepID,
					c.ToAgent,
					payload,
					store.HandoffStatusQueued,
					c.HandoffID,
					incidentID,
					spanner.CommitTimestamp,
				},
			))
			muts = append(muts, spanner.Send(
				store.QueueHandoff,
				spanner.Key{newHandoffID},
				spanner.NullJSON{Value: map[string]any{"to_agent": c.ToAgent}, Valid: true},
			))

			result.Replayed = append(result.Replayed, ReplayedHandoff{
				OriginalHandoffID: c.HandoffID,
				NewHandoffID:      newHandoffID,
				ToAgent:           c.ToAgent,
				AlreadyExisted:    false,
			})
		}

		return txn.BufferWrite(muts)
	}

	_, err := client.ReadWriteTransaction(ctx, txFn)
	if err != nil {
		// Handle rare concurrent replay racing on unique HandoffsByReplayOf index by retrying once.
		if spanner.ErrCode(err) == codes.AlreadyExists {
			if _, retryErr := client.ReadWriteTransaction(ctx, txFn); retryErr == nil {
				return &result, nil
			}
		}
		return nil, err
	}
	return &result, nil
}
