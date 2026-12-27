package escrow

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var validReceiveDurationRe = regexp.MustCompile(`^[0-9]+(ms|s|m|h)$`)

// SpannerStore implements Store, PolicyLoader, and CompensationStore backed by
// Cloud Spanner retcon.Actions, retcon.AgentSteps, retcon.EscrowPolicies, and
// retcon_ActionQueue.
type SpannerStore struct {
	client *spanner.Client
}

var (
	_ Store             = (*SpannerStore)(nil)
	_ PolicyLoader      = (*SpannerStore)(nil)
	_ CompensationStore = (*SpannerStore)(nil)
)

// NewSpannerStore constructs a SpannerStore using client.
func NewSpannerStore(client *spanner.Client) (*SpannerStore, error) {
	if client == nil {
		return nil, fmt.Errorf("spanner client is required")
	}
	return &SpannerStore{client: client}, nil
}

// Receive streams ready messages from retcon_ActionQueue using
// RECEIVE_retcon_ActionQueue on a strong single-use read.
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

// ClaimAction atomically checks action/step/approval/dynamic-hold eligibility
// (I9) and transitions an eligible PENDING action to SENDING while acking its
// retcon_ActionQueue message (D10).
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
			SQL: `SELECT a.ActionId, a.StepId, a.ActionType, a.Payload, a.Status,
			             a.HoldUntil, a.CreatedAt, a.ApprovalStatus,
			             s.Status AS StepStatus,
			             p.ActionType AS PolicyActionType, p.HoldSeconds, p.HoldRules,
			             CURRENT_TIMESTAMP() AS NowTs
			      FROM retcon.Actions a
			      JOIN retcon.AgentSteps s ON a.StepId = s.StepId
			      LEFT JOIN retcon.EscrowPolicies p ON a.ActionType = p.ActionType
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
			holdUntil, createdAt, nowTs                      time.Time
			approvalStatus                                   spanner.NullString
			policyActionType                                 spanner.NullString
			policyHoldSec                                    spanner.NullInt64
			policyHoldRules                                  spanner.NullJSON
		)
		if err := row.Columns(
			&id, &stepID, &actionType, &payload, &actionStatus,
			&holdUntil, &createdAt, &approvalStatus,
			&stepStatus,
			&policyActionType, &policyHoldSec, &policyHoldRules,
			&nowTs,
		); err != nil {
			return fmt.Errorf("scan action %s: %w", actionID, err)
		}

		rawPayload, err := nullJSONToRaw(payload)
		if err != nil {
			return fmt.Errorf("encode payload for action %s: %w", actionID, err)
		}

		var parsedRules []HoldRule
		if policyActionType.Valid && policyHoldRules.Valid {
			rawRules, err := nullJSONToRawOptional(policyHoldRules)
			if err != nil {
				return fmt.Errorf("encode hold_rules for action %s: %w", actionID, err)
			}
			parsedRules, err = ParseHoldRules(rawRules)
			if err != nil {
				return fmt.Errorf("parse hold_rules for action %s: %w", actionID, err)
			}
		}

		decision = EvaluateClaimFull(ClaimInput{
			ActionStatus:    actionStatus,
			StepStatus:      stepStatus,
			ApprovalStatus:  approvalStatus.StringVal,
			HoldUntil:       holdUntil,
			CreatedAt:       createdAt,
			Now:             nowTs,
			Payload:         rawPayload,
			HasPolicy:       policyActionType.Valid,
			PolicyHoldSec:   policyHoldSec.Int64,
			PolicyHoldRules: parsedRules,
		})
		if decision == ClaimSkipApprovalRequired {
			var muts []*spanner.Mutation
			if !approvalStatus.Valid || strings.TrimSpace(approvalStatus.StringVal) == "" {
				muts = append(muts, spanner.Update(
					store.TableActions,
					[]string{"ActionId", "ApprovalStatus"},
					[]any{actionID, ApprovalStatusRequired},
				))
			}
			muts = append(muts, spanner.Ack(
				store.QueueAction,
				spanner.Key{actionID},
				spanner.WithIgnoreNotFound(true),
			))
			return txn.BufferWrite(muts)
		}
		if decision != ClaimProceed {
			return nil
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

// LoadEscrowPolicies reads all rows from retcon.EscrowPolicies using a strong
// single-use read.
func (s *SpannerStore) LoadEscrowPolicies(ctx context.Context) (map[string]EscrowPolicy, error) {
	stmt := spanner.Statement{
		SQL: `SELECT ActionType, RiskTier, HoldSeconds,
		             SinkType, SinkConfig,
		             CompensationSinkType, CompensationSinkConfig,
		             HoldRules
		      FROM retcon.EscrowPolicies`,
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	out := make(map[string]EscrowPolicy)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query retcon.EscrowPolicies: %w", err)
		}
		var (
			actionType, riskTier   string
			holdSeconds            int64
			sinkType, compSinkType spanner.NullString
			sinkCfg, compSinkCfg   spanner.NullJSON
			holdRulesJSON          spanner.NullJSON
		)
		if err := row.Columns(
			&actionType, &riskTier, &holdSeconds,
			&sinkType, &sinkCfg,
			&compSinkType, &compSinkCfg,
			&holdRulesJSON,
		); err != nil {
			return nil, fmt.Errorf("scan retcon.EscrowPolicies: %w", err)
		}
		rawSinkCfg, err := nullJSONToRawOptional(sinkCfg)
		if err != nil {
			return nil, fmt.Errorf("encode sink_config for %s: %w", actionType, err)
		}
		rawCompCfg, err := nullJSONToRawOptional(compSinkCfg)
		if err != nil {
			return nil, fmt.Errorf("encode compensation_sink_config for %s: %w", actionType, err)
		}
		rawRules, err := nullJSONToRawOptional(holdRulesJSON)
		if err != nil {
			return nil, fmt.Errorf("encode hold_rules for %s: %w", actionType, err)
		}
		rules, err := ParseHoldRules(rawRules)
		if err != nil {
			return nil, fmt.Errorf("parse hold_rules for %s: %w", actionType, err)
		}
		out[actionType] = EscrowPolicy{
			ActionType:             actionType,
			RiskTier:               riskTier,
			HoldSeconds:            holdSeconds,
			SinkType:               sinkType.StringVal,
			SinkConfig:             rawSinkCfg,
			CompensationSinkType:   compSinkType.StringVal,
			CompensationSinkConfig: rawCompCfg,
			HoldRules:              rules,
		}
	}
}

// ListPendingCompensations returns actions in COMPENSATION_REQUIRED whose
// original side effect was dispatched (SentAt IS NOT NULL), whose compensation
// has not yet been recorded (CompensationSentAt IS NULL), and which are either
// unclaimed (CompensationStatus IS NULL) or stuck in SENDING beyond
// stuckThreshold relative to Spanner CURRENT_TIMESTAMP() (D10, D23, I9).
func (s *SpannerStore) ListPendingCompensations(ctx context.Context, stuckThreshold time.Duration) ([]CompensationAction, error) {
	thresholdMicros := stuckThreshold.Microseconds()
	if thresholdMicros < 0 {
		thresholdMicros = 0
	}
	stmt := spanner.Statement{
		SQL: `SELECT ActionId, StepId, ActionType, IncidentId, Payload, SentAt
		      FROM retcon.Actions
		      WHERE Status = @status
		        AND SentAt IS NOT NULL
		        AND CompensationSentAt IS NULL
		        AND (
		          CompensationStatus IS NULL
		          OR (
		            CompensationStatus = @comp_sending
		            AND (
		              CompensationSendingAt IS NULL
		              OR CompensationSendingAt <= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @threshold_us MICROSECOND)
		            )
		          )
		        )
		      ORDER BY SentAt ASC`,
		Params: map[string]any{
			"status":       store.ActionStatusCompensationRequired,
			"comp_sending": CompensationStatusSending,
			"threshold_us": thresholdMicros,
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	var out []CompensationAction
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query pending compensations: %w", err)
		}
		var (
			actionID, stepID, actionType string
			incidentID                   spanner.NullString
			payload                      spanner.NullJSON
			sentAt                       time.Time
		)
		if err := row.Columns(&actionID, &stepID, &actionType, &incidentID, &payload, &sentAt); err != nil {
			return nil, fmt.Errorf("scan pending compensation: %w", err)
		}
		rawPayload, err := nullJSONToRaw(payload)
		if err != nil {
			return nil, fmt.Errorf("encode compensation payload for %s: %w", actionID, err)
		}
		out = append(out, CompensationAction{
			ActionID:   actionID,
			StepID:     stepID,
			ActionType: actionType,
			IncidentID: incidentID.StringVal,
			Payload:    rawPayload,
			SentAt:     sentAt.UTC(),
		})
	}
}

// ClaimCompensation verifies in a read-write transaction (measuring
// stuckThreshold against Spanner CURRENT_TIMESTAMP()) that actionID is still
// eligible for compensation delivery (D10, D23, I9) and atomically marks
// CompensationStatus='SENDING' and CompensationSendingAt=PENDING_COMMIT_TIMESTAMP().
func (s *SpannerStore) ClaimCompensation(ctx context.Context, actionID string, stuckThreshold time.Duration) (*CompensationAction, bool, error) {
	var (
		claimed *CompensationAction
		ok      bool
	)

	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		claimed = nil
		ok = false

		stmt := spanner.Statement{
			SQL: `SELECT StepId, ActionType, IncidentId, Payload, Status,
			             SentAt, CompensationStatus, CompensationSentAt,
			             CompensationSendingAt, CURRENT_TIMESTAMP() AS NowTs
			      FROM retcon.Actions
			      WHERE ActionId = @action_id`,
			Params: map[string]any{"action_id": actionID},
		}
		iter := txn.Query(ctx, stmt)
		defer iter.Stop()

		row, err := iter.Next()
		if err == iterator.Done {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read action %s for compensation: %w", actionID, err)
		}

		var (
			stepID, actionType, status            string
			incidentID, compStatus                spanner.NullString
			payload                               spanner.NullJSON
			sentAt, compSentAt, compSendingAtNull spanner.NullTime
			nowTs                                 time.Time
		)
		if err := row.Columns(
			&stepID, &actionType, &incidentID, &payload, &status,
			&sentAt, &compStatus, &compSentAt,
			&compSendingAtNull, &nowTs,
		); err != nil {
			return fmt.Errorf("scan action %s for compensation: %w", actionID, err)
		}

		var compSendingAt time.Time
		if compSendingAtNull.Valid {
			compSendingAt = compSendingAtNull.Time
		}
		if !CanClaimCompensation(status, sentAt.Valid, compStatus.StringVal, compSentAt.Valid, compSendingAt, nowTs, stuckThreshold) {
			return nil
		}

		rawPayload, err := nullJSONToRaw(payload)
		if err != nil {
			return fmt.Errorf("encode compensation payload for %s: %w", actionID, err)
		}

		if err := txn.BufferWrite([]*spanner.Mutation{
			spanner.Update(
				store.TableActions,
				[]string{"ActionId", "CompensationStatus", "CompensationSendingAt"},
				[]any{actionID, CompensationStatusSending, spanner.CommitTimestamp},
			),
		}); err != nil {
			return err
		}

		claimed = &CompensationAction{
			ActionID:   actionID,
			StepID:     stepID,
			ActionType: actionType,
			IncidentID: incidentID.StringVal,
			Payload:    rawPayload,
			SentAt:     sentAt.Time.UTC(),
		}
		ok = true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return claimed, ok, nil
}

// MarkCompensationSent records CompensationStatus='SENT' and CompensationSentAt
// after the compensation sink acknowledges delivery (D23).
func (s *SpannerStore) MarkCompensationSent(ctx context.Context, actionID string) error {
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		stmt := spanner.Statement{
			SQL: `SELECT CompensationSentAt, CURRENT_TIMESTAMP() AS NowTs
			      FROM retcon.Actions
			      WHERE ActionId = @action_id`,
			Params: map[string]any{"action_id": actionID},
		}
		iter := txn.Query(ctx, stmt)
		defer iter.Stop()

		row, err := iter.Next()
		if err == iterator.Done {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read action %s compensation state: %w", actionID, err)
		}
		var (
			compSentAt spanner.NullTime
			nowTs      time.Time
		)
		if err := row.Columns(&compSentAt, &nowTs); err != nil {
			return fmt.Errorf("scan action %s compensation state: %w", actionID, err)
		}
		if compSentAt.Valid {
			return nil
		}
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.Update(
				store.TableActions,
				[]string{"ActionId", "CompensationStatus", "CompensationSentAt"},
				[]any{actionID, CompensationStatusSent, nowTs.UTC()},
			),
		})
	})
	return err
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

func nullJSONToRawOptional(v spanner.NullJSON) (json.RawMessage, error) {
	if !v.Valid || v.Value == nil {
		return nil, nil
	}
	b, err := json.Marshal(v.Value)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}
