package escrow

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var validReceiveDurationRe = regexp.MustCompile(`^[0-9]+(ms|s|m|h)$`)

// SpannerStore implements Store backed by Cloud Spanner Actions, AgentSteps,
// and ActionQueue.
type SpannerStore struct {
	client *spanner.Client
}

// NewSpannerStore constructs a SpannerStore using client.
func NewSpannerStore(client *spanner.Client) (*SpannerStore, error) {
	if client == nil {
		return nil, fmt.Errorf("spanner client is required")
	}
	return &SpannerStore{client: client}, nil
}

// Receive streams ready messages from retcon_ActionQueue using RECEIVE_retcon_ActionQueue on
// a strong single-use read.
func (s *SpannerStore) Receive(ctx context.Context, maxDuration string, onAction func(ctx context.Context, actionID string) error) error {
	if maxDuration == "" {
		maxDuration = DefaultReceiveDuration
	}
	if !validReceiveDurationRe.MatchString(maxDuration) {
		return fmt.Errorf("invalid receive max_duration %q", maxDuration)
	}
	stmt := spanner.Statement{
		SQL: fmt.Sprintf("SELECT ActionId FROM RECEIVE_%s(max_duration => '%s')", store.QueueAction, maxDuration),
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return nil
		}
		if err != nil {
			return fmt.Errorf("receive %s: %w", store.QueueAction, err)
		}
		var actionID string
		if err := row.Columns(&actionID); err != nil {
			return fmt.Errorf("scan %s row: %w", store.QueueAction, err)
		}
		if err := onAction(ctx, actionID); err != nil {
			return err
		}
	}
}

// ClaimAction atomically checks action/step eligibility (I9) and transitions an
// eligible PENDING action to SENDING while acking its ActionQueue message (D10).
func (s *SpannerStore) ClaimAction(ctx context.Context, actionID string) (*ClaimedAction, ClaimDecision, error) {
	var (
		claimed  *ClaimedAction
		decision ClaimDecision
	)

	commitTs, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		// Reset outputs on Spanner retry.
		claimed = nil
		decision = ClaimSkipNotPending

		stmt := spanner.Statement{
			SQL: `SELECT a.ActionId, a.StepId, a.ActionType, a.Payload, a.Status, a.HoldUntil,
			             s.Status AS StepStatus, CURRENT_TIMESTAMP() AS NowTs
			      FROM retcon.Actions a
			      JOIN retcon.AgentSteps s ON a.StepId = s.StepId
			      WHERE a.ActionId = @action_id`,
			Params: map[string]any{"action_id": actionID},
		}
		iter := txn.Query(ctx, stmt)
		defer iter.Stop()

		row, err := iter.Next()
		if err == iterator.Done {
			decision = ClaimSkipNotPending
			return nil
		}
		if err != nil {
			return fmt.Errorf("query action %s: %w", actionID, err)
		}

		var (
			id, stepID, actionType, actionStatus, stepStatus string
			payload                                          spanner.NullJSON
			holdUntil, nowTs                                 time.Time
		)
		if err := row.Columns(&id, &stepID, &actionType, &payload, &actionStatus, &holdUntil, &stepStatus, &nowTs); err != nil {
			return fmt.Errorf("scan action %s: %w", actionID, err)
		}

		decision = EvaluateClaim(actionStatus, stepStatus, holdUntil, nowTs)
		if decision != ClaimProceed {
			return nil
		}

		rawPayload, err := nullJSONToRaw(payload)
		if err != nil {
			return fmt.Errorf("encode payload for action %s: %w", actionID, err)
		}

		muts := []*spanner.Mutation{
			spanner.Update(
				store.TableActions,
				[]string{"ActionId", "Status", "SendingAt"},
				[]any{actionID, store.ActionStatusSending, spanner.CommitTimestamp},
			),
			spanner.Ack(
				store.QueueAction,
				spanner.Key{actionID},
				spanner.WithIgnoreNotFound(true),
			),
		}
		if err := txn.BufferWrite(muts); err != nil {
			return err
		}

		claimed = &ClaimedAction{
			ActionID:   id,
			StepID:     stepID,
			ActionType: actionType,
			Payload:    rawPayload,
		}
		return nil
	})
	if err != nil {
		return nil, decision, err
	}
	if claimed != nil {
		claimed.SendingAt = commitTs
	}
	return claimed, decision, nil
}

// MarkSent records SentAt and transitions SENDING -> SENT, while preserving
// COMPENSATION_REQUIRED if containment landed during external delivery (D10, I9).
func (s *SpannerStore) MarkSent(ctx context.Context, actionID string) error {
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		row, err := txn.ReadRow(ctx, store.TableActions, spanner.Key{actionID}, []string{"Status"})
		if err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return nil
			}
			return fmt.Errorf("read action %s status: %w", actionID, err)
		}
		var currentStatus string
		if err := row.Columns(&currentStatus); err != nil {
			return fmt.Errorf("scan action %s status: %w", actionID, err)
		}

		nextStatus, setStatus, setSentAt := CompletionTransition(currentStatus)
		if !setSentAt {
			return nil
		}

		var mut *spanner.Mutation
		if setStatus {
			mut = spanner.Update(
				store.TableActions,
				[]string{"ActionId", "Status", "SentAt"},
				[]any{actionID, nextStatus, spanner.CommitTimestamp},
			)
		} else {
			mut = spanner.Update(
				store.TableActions,
				[]string{"ActionId", "SentAt"},
				[]any{actionID, spanner.CommitTimestamp},
			)
		}
		return txn.BufferWrite([]*spanner.Mutation{mut})
	})
	return err
}

// ListStuckSending returns actions still in SENDING whose SendingAt is older
// than olderThan relative to Spanner CURRENT_TIMESTAMP().
func (s *SpannerStore) ListStuckSending(ctx context.Context, olderThan time.Duration) ([]ClaimedAction, error) {
	thresholdMicros := olderThan.Microseconds()
	if thresholdMicros < 0 {
		thresholdMicros = 0
	}
	stmt := spanner.Statement{
		SQL: `SELECT ActionId, StepId, ActionType, Payload, SendingAt
		      FROM retcon.Actions
		      WHERE Status = @status
		        AND SendingAt IS NOT NULL
		        AND SendingAt <= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @threshold_us MICROSECOND)
		      ORDER BY SendingAt ASC`,
		Params: map[string]any{
			"status":       store.ActionStatusSending,
			"threshold_us": thresholdMicros,
		},
	}

	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	var out []ClaimedAction
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query stuck sending actions: %w", err)
		}
		var (
			id, stepID, actionType string
			payload                spanner.NullJSON
			sendingAt              time.Time
		)
		if err := row.Columns(&id, &stepID, &actionType, &payload, &sendingAt); err != nil {
			return nil, fmt.Errorf("scan stuck sending action: %w", err)
		}
		rawPayload, err := nullJSONToRaw(payload)
		if err != nil {
			return nil, fmt.Errorf("encode stuck action %s payload: %w", id, err)
		}
		out = append(out, ClaimedAction{
			ActionID:   id,
			StepID:     stepID,
			ActionType: actionType,
			Payload:    rawPayload,
			SendingAt:  sendingAt,
		})
	}
}

func nullJSONToRaw(v spanner.NullJSON) (json.RawMessage, error) {
	if !v.Valid || v.Value == nil {
		return json.RawMessage(`{}`), nil
	}
	b, err := json.Marshal(v.Value)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}
