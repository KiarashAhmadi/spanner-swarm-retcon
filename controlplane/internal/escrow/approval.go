package escrow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var (
	// ErrInvalidInput is returned when query or request fields fail validation.
	ErrInvalidInput = errors.New("escrow: invalid input")
	// ErrActionNotFound is returned when an action ID does not exist in retcon.Actions.
	ErrActionNotFound = errors.New("escrow: action not found")
	// ErrActionConflict is returned when an approval decision cannot be applied
	// in the action's or source step's current state (e.g. already decided,
	// cancelled, or source step quarantined).
	ErrActionConflict = errors.New("escrow: action conflict")
)

const (
	// ApprovalDecisionApprove releases an approval-gated action to retcon_ActionQueue.
	ApprovalDecisionApprove = "approve"
	// ApprovalDecisionReject cancels an approval-gated action.
	ApprovalDecisionReject = "reject"

	defaultActionsLimit = 50
	maxActionsLimit     = 200
)

// ActionRecord is the JSON representation returned by GET /v1/actions and
// POST /v1/actions/{id}/approval.
type ActionRecord struct {
	ActionID           string     `json:"action_id"`
	StepID             string     `json:"step_id"`
	ActionType         string     `json:"action_type"`
	Status             string     `json:"status"`
	ApprovalStatus     string     `json:"approval_status"`
	ApprovedBy         string     `json:"approved_by"`
	ApprovedAt         *time.Time `json:"approved_at,omitempty"`
	HoldUntil          time.Time  `json:"hold_until"`
	CreatedAt          time.Time  `json:"created_at"`
	SendingAt          *time.Time `json:"sending_at,omitempty"`
	SentAt             *time.Time `json:"sent_at,omitempty"`
	IncidentID         string     `json:"incident_id,omitempty"`
	CompensationStatus string     `json:"compensation_status,omitempty"`
	CompensationSentAt *time.Time `json:"compensation_sent_at,omitempty"`
	Payload            any        `json:"payload"`
}

// ActionFilter configures GET /v1/actions.
type ActionFilter struct {
	ApprovalStatus string
	Status         string
	Limit          int
	Offset         int
}

// ActionList is the paginated response returned by GET /v1/actions.
type ActionList struct {
	Actions    []ActionRecord `json:"actions"`
	HasMore    bool           `json:"has_more"`
	NextOffset int            `json:"next_offset"`
}

// ApprovalDecisionRequest is the body of POST /v1/actions/{id}/approval.
type ApprovalDecisionRequest struct {
	Decision  string `json:"decision"`
	DecidedBy string `json:"decided_by"`
}

// ApprovalService implements listing actions and deciding operator approvals
// against Cloud Spanner (M7.3, I9).
type ApprovalService struct {
	client *spanner.Client
}

// NewApprovalService creates an ApprovalService backed by client.
func NewApprovalService(client *spanner.Client) *ApprovalService {
	return &ApprovalService{client: client}
}

// ValidateActionFilter normalizes and validates filter values.
func ValidateActionFilter(f ActionFilter) (ActionFilter, error) {
	out := f
	if out.Limit == 0 {
		out.Limit = defaultActionsLimit
	}
	if out.Limit < 0 {
		return ActionFilter{}, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	if out.Limit > maxActionsLimit {
		out.Limit = maxActionsLimit
	}
	if out.Offset < 0 {
		return ActionFilter{}, fmt.Errorf("%w: offset must be non-negative", ErrInvalidInput)
	}

	out.ApprovalStatus = strings.ToUpper(strings.TrimSpace(out.ApprovalStatus))
	if out.ApprovalStatus != "" {
		switch out.ApprovalStatus {
		case ApprovalStatusRequired, ApprovalStatusApproved, ApprovalStatusRejected:
		default:
			return ActionFilter{}, fmt.Errorf("%w: invalid approval_status %q", ErrInvalidInput, f.ApprovalStatus)
		}
	}

	out.Status = strings.ToUpper(strings.TrimSpace(out.Status))
	if out.Status != "" {
		switch out.Status {
		case store.ActionStatusPending, store.ActionStatusSending, store.ActionStatusSent,
			store.ActionStatusCancelled, store.ActionStatusCompensationRequired:
		default:
			return ActionFilter{}, fmt.Errorf("%w: invalid status %q", ErrInvalidInput, f.Status)
		}
	}
	return out, nil
}

// ListActions queries retcon.Actions via a strong read-only single-use read.
func (s *ApprovalService) ListActions(ctx context.Context, filter ActionFilter) (*ActionList, error) {
	norm, err := ValidateActionFilter(filter)
	if err != nil {
		return nil, err
	}

	var (
		clauses []string
		params  = map[string]any{
			"limit_plus_one": int64(norm.Limit + 1),
			"offset":         int64(norm.Offset),
		}
	)
	if norm.ApprovalStatus != "" {
		clauses = append(clauses, "ApprovalStatus = @approval_status")
		params["approval_status"] = norm.ApprovalStatus
	}
	if norm.Status != "" {
		clauses = append(clauses, "Status = @status")
		params["status"] = norm.Status
	}

	sql := `SELECT ActionId, StepId, ActionType, Payload, Status,
	               ApprovalStatus, ApprovedBy, ApprovedAt,
	               HoldUntil, SendingAt, SentAt, IncidentId,
	               CompensationStatus, CompensationSentAt, CreatedAt
	        FROM retcon.Actions`
	if len(clauses) > 0 {
		sql += " WHERE " + strings.Join(clauses, " AND ")
	}
	sql += " ORDER BY CreatedAt DESC, ActionId DESC LIMIT @limit_plus_one OFFSET @offset"

	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL:    sql,
		Params: params,
	})
	defer iter.Stop()

	actions := make([]ActionRecord, 0)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query retcon.Actions: %w", err)
		}
		rec, err := scanActionRecord(row)
		if err != nil {
			return nil, err
		}
		actions = append(actions, rec)
	}

	hasMore := false
	nextOffset := norm.Offset + len(actions)
	if len(actions) > norm.Limit {
		hasMore = true
		actions = actions[:norm.Limit]
		nextOffset = norm.Offset + norm.Limit
	}
	return &ActionList{
		Actions:    actions,
		HasMore:    hasMore,
		NextOffset: nextOffset,
	}, nil
}

// DecideApproval approves or rejects an approval-gated action atomically in one
// Spanner read-write transaction (I9, D23):
//   - approve: sets ApprovalStatus='APPROVED', ApprovedBy, ApprovedAt and sends
//     the retcon_ActionQueue message with deliver_time=HoldUntil. Rejects with
//     ErrActionConflict if the source step is quarantined.
//   - reject: sets ApprovalStatus='REJECTED', ApprovedBy, ApprovedAt,
//     Status='CANCELLED', and acks any queue message with ignore_not_found.
func (s *ApprovalService) DecideApproval(ctx context.Context, actionID string, req ApprovalDecisionRequest) (*ActionRecord, error) {
	actionID = strings.TrimSpace(actionID)
	if actionID == "" {
		return nil, fmt.Errorf("%w: action id is required", ErrInvalidInput)
	}
	decision := strings.ToLower(strings.TrimSpace(req.Decision))
	if decision != ApprovalDecisionApprove && decision != ApprovalDecisionReject {
		return nil, fmt.Errorf("%w: decision must be %q or %q", ErrInvalidInput, ApprovalDecisionApprove, ApprovalDecisionReject)
	}
	decidedBy := strings.TrimSpace(req.DecidedBy)
	if decidedBy == "" {
		return nil, fmt.Errorf("%w: decided_by is required", ErrInvalidInput)
	}

	var updated *ActionRecord
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		updated = nil

		stmt := spanner.Statement{
			SQL: `SELECT a.ActionId, a.StepId, a.ActionType, a.Payload, a.Status,
			             a.ApprovalStatus, a.ApprovedBy, a.ApprovedAt,
			             a.HoldUntil, a.SendingAt, a.SentAt, a.IncidentId,
			             a.CompensationStatus, a.CompensationSentAt, a.CreatedAt,
			             s.Status AS StepStatus,
			             CURRENT_TIMESTAMP() AS NowTs
			      FROM retcon.Actions a
			      JOIN retcon.AgentSteps s ON a.StepId = s.StepId
			      WHERE a.ActionId = @action_id`,
			Params: map[string]any{"action_id": actionID},
		}
		iter := txn.Query(ctx, stmt)
		defer iter.Stop()

		row, err := iter.Next()
		if err == iterator.Done {
			return fmt.Errorf("%w: %s", ErrActionNotFound, actionID)
		}
		if err != nil {
			return fmt.Errorf("query action %s: %w", actionID, err)
		}

		rec, stepStatus, nowTs, err := scanActionRecordWithStepStatus(row)
		if err != nil {
			return err
		}
		approvedAtUTC := nowTs.UTC()

		if rec.ApprovalStatus != ApprovalStatusRequired {
			return fmt.Errorf("%w: action %s has approval_status=%q (expected %q)",
				ErrActionConflict, actionID, rec.ApprovalStatus, ApprovalStatusRequired)
		}
		if rec.Status != store.ActionStatusPending {
			return fmt.Errorf("%w: action %s has status=%q (expected %q)",
				ErrActionConflict, actionID, rec.Status, store.ActionStatusPending)
		}

		var muts []*spanner.Mutation
		switch decision {
		case ApprovalDecisionApprove:
			if stepStatus != store.StepStatusClean {
				return fmt.Errorf("%w: cannot approve action %s because source step %s is %s",
					ErrActionConflict, actionID, rec.StepID, stepStatus)
			}
			muts = []*spanner.Mutation{
				spanner.Update(
					store.TableActions,
					[]string{"ActionId", "ApprovalStatus", "ApprovedBy", "ApprovedAt"},
					[]any{actionID, ApprovalStatusApproved, decidedBy, approvedAtUTC},
				),
				spanner.Send(
					store.QueueAction,
					spanner.Key{actionID},
					spanner.NullJSON{Value: map[string]any{"action_type": rec.ActionType}, Valid: true},
					spanner.WithDeliveryTime(rec.HoldUntil),
				),
			}
			rec.ApprovalStatus = ApprovalStatusApproved
			rec.ApprovedBy = decidedBy
			rec.ApprovedAt = &approvedAtUTC
		case ApprovalDecisionReject:
			muts = []*spanner.Mutation{
				spanner.Update(
					store.TableActions,
					[]string{"ActionId", "Status", "ApprovalStatus", "ApprovedBy", "ApprovedAt"},
					[]any{actionID, store.ActionStatusCancelled, ApprovalStatusRejected, decidedBy, approvedAtUTC},
				),
				spanner.Ack(
					store.QueueAction,
					spanner.Key{actionID},
					spanner.WithIgnoreNotFound(true),
				),
			}
			rec.Status = store.ActionStatusCancelled
			rec.ApprovalStatus = ApprovalStatusRejected
			rec.ApprovedBy = decidedBy
			rec.ApprovedAt = &approvedAtUTC
		}

		if err := txn.BufferWrite(muts); err != nil {
			return err
		}
		updated = &rec
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func scanActionRecord(row *spanner.Row) (ActionRecord, error) {
	var (
		rec                                     ActionRecord
		payload                                 spanner.NullJSON
		approvalStatus, approvedBy              spanner.NullString
		incidentID, compStatus                  spanner.NullString
		approvedAt, sendingAt, sentAt, compSent spanner.NullTime
	)
	if err := row.Columns(
		&rec.ActionID, &rec.StepID, &rec.ActionType, &payload, &rec.Status,
		&approvalStatus, &approvedBy, &approvedAt,
		&rec.HoldUntil, &sendingAt, &sentAt, &incidentID,
		&compStatus, &compSent, &rec.CreatedAt,
	); err != nil {
		return ActionRecord{}, fmt.Errorf("scan retcon.Actions row: %w", err)
	}
	populateActionRecord(&rec, payload, approvalStatus, approvedBy, approvedAt, sendingAt, sentAt, incidentID, compStatus, compSent)
	return rec, nil
}

func scanActionRecordWithStepStatus(row *spanner.Row) (ActionRecord, string, time.Time, error) {
	var (
		rec                                     ActionRecord
		payload                                 spanner.NullJSON
		approvalStatus, approvedBy              spanner.NullString
		incidentID, compStatus                  spanner.NullString
		approvedAt, sendingAt, sentAt, compSent spanner.NullTime
		stepStatus                              string
		nowTs                                   time.Time
	)
	if err := row.Columns(
		&rec.ActionID, &rec.StepID, &rec.ActionType, &payload, &rec.Status,
		&approvalStatus, &approvedBy, &approvedAt,
		&rec.HoldUntil, &sendingAt, &sentAt, &incidentID,
		&compStatus, &compSent, &rec.CreatedAt,
		&stepStatus, &nowTs,
	); err != nil {
		return ActionRecord{}, "", time.Time{}, fmt.Errorf("scan retcon.Actions row: %w", err)
	}
	populateActionRecord(&rec, payload, approvalStatus, approvedBy, approvedAt, sendingAt, sentAt, incidentID, compStatus, compSent)
	return rec, stepStatus, nowTs, nil
}

func populateActionRecord(
	rec *ActionRecord,
	payload spanner.NullJSON,
	approvalStatus, approvedBy spanner.NullString,
	approvedAt, sendingAt, sentAt spanner.NullTime,
	incidentID, compStatus spanner.NullString,
	compSent spanner.NullTime,
) {
	rec.ApprovalStatus = approvalStatus.StringVal
	rec.ApprovedBy = approvedBy.StringVal
	rec.IncidentID = incidentID.StringVal
	rec.CompensationStatus = compStatus.StringVal
	rec.HoldUntil = rec.HoldUntil.UTC()
	rec.CreatedAt = rec.CreatedAt.UTC()
	if approvedAt.Valid {
		t := approvedAt.Time.UTC()
		rec.ApprovedAt = &t
	}
	if sendingAt.Valid {
		t := sendingAt.Time.UTC()
		rec.SendingAt = &t
	}
	if sentAt.Valid {
		t := sentAt.Time.UTC()
		rec.SentAt = &t
	}
	if compSent.Valid {
		t := compSent.Time.UTC()
		rec.CompensationSentAt = &t
	}
	if payload.Valid && payload.Value != nil {
		rec.Payload = payload.Value
	} else {
		rec.Payload = map[string]any{}
	}
}
