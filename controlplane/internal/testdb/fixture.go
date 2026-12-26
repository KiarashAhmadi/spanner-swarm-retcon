package testdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// ReadInput records a READ causal edge in StepInputs.
type ReadInput struct {
	SourceStepID string    // defaults to store.UntrackedSourceStepID
	TableName    string    // business table name
	RowKey       string    // encoded store.RowKey
	SnapshotTs   time.Time // defaults to StepSpec.SnapshotTs
}

// ScopeSpec records a queried scope in StepScopes.
type ScopeSpec struct {
	TableName  string
	Kind       string         // GET | QUERY | AGGREGATE | VECTOR | SQL
	Filters    map[string]any // equality filters JSON
	RowLimit   *int64
	SnapshotTs time.Time // defaults to StepSpec.SnapshotTs
}

// RowMutation describes a business-table write performed by a fixture step.
// RetconStepId and RetconCommitTs are injected automatically for INSERT/UPDATE
// unless Sidecar is true, in which case tracking metadata is written to retcon.RowHeads.
type RowMutation struct {
	TableName string
	Op        string         // store.OpInsert | store.OpUpdate | store.OpDelete
	RowKey    string         // encoded store.RowKey
	Key       spanner.Key    // required for DELETE
	Columns   map[string]any // required for INSERT/UPDATE
	Sidecar   bool           // omit inline tracking cols and sync retcon.RowHeads
}

// HandoffSpec describes an outgoing handoff written to Handoffs + HandoffQueue.
type HandoffSpec struct {
	HandoffID string // auto-generated UUID if empty
	ToAgent   string
	Payload   map[string]any
}

// ActionSpec describes an outgoing external action written to Actions (+ ActionQueue when PENDING).
type ActionSpec struct {
	ActionID    string // auto-generated UUID if empty
	ActionType  string
	Payload     map[string]any
	Status      string     // defaults to store.ActionStatusPending
	HoldSeconds *int64     // overrides EscrowPolicies lookup when HoldUntil is nil
	HoldUntil   *time.Time // overrides computed HoldUntil when set
}

// StepSpec describes a single agent/human/import/retcon step to commit transactionally.
type StepSpec struct {
	StepID          string    // auto-generated UUID if empty
	AgentID         string    // defaults to "test-agent"
	RunID           string    // defaults to "test-run-<stepID>"
	TurnSeq         int64     // defaults to 1
	Kind            string    // defaults to store.StepKindAgent
	PrevStepID      string    // if set, also writes a TURN edge in StepInputs
	ConsumedHandoff string    // if set, marks Handoffs CONSUMED, acks HandoffQueue, and writes a HANDOFF edge
	SnapshotTs      time.Time // defaults to Spanner CURRENT_TIMESTAMP() inside txn
	Status          string    // defaults to store.StepStatusClean
	Reads           []ReadInput
	Scopes          []ScopeSpec
	Writes          []RowMutation
	Handoffs        []HandoffSpec
	Actions         []ActionSpec
}

// CommitResult returns identifiers and commit timestamp for a committed fixture step.
type CommitResult struct {
	StepID     string
	CommitTs   time.Time
	HandoffIDs []string
	ActionIDs  []string
}

// Commit writes a fixture step transactionally matching the SDK schema contract,
// failing t on any error.
func Commit(t testing.TB, client *spanner.Client, spec StepSpec) CommitResult {
	t.Helper()
	res, err := CommitStep(context.Background(), client, spec)
	if err != nil {
		t.Fatalf("testdb.Commit: %v", err)
	}
	return res
}

// CommitStep writes a fixture step transactionally matching the SDK schema contract.
func CommitStep(ctx context.Context, client *spanner.Client, spec StepSpec) (CommitResult, error) {
	stepID := spec.StepID
	if stepID == "" {
		stepID = uuid.NewString()
	}
	agentID := spec.AgentID
	if agentID == "" {
		agentID = "test-agent"
	}
	runID := spec.RunID
	if runID == "" {
		runID = "run-" + stepID
	}
	turnSeq := spec.TurnSeq
	if turnSeq == 0 {
		turnSeq = 1
	}
	kind := spec.Kind
	if kind == "" {
		kind = store.StepKindAgent
	}
	status := spec.Status
	if status == "" {
		status = store.StepStatusClean
	}

	handoffIDs := make([]string, len(spec.Handoffs))
	for i, h := range spec.Handoffs {
		if h.HandoffID != "" {
			handoffIDs[i] = h.HandoffID
		} else {
			handoffIDs[i] = uuid.NewString()
		}
	}

	actionIDs := make([]string, len(spec.Actions))
	for i, a := range spec.Actions {
		if a.ActionID != "" {
			actionIDs[i] = a.ActionID
		} else {
			actionIDs[i] = uuid.NewString()
		}
	}

	commitTs, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		// 1. Perform all reads before buffering any PENDING_COMMIT_TIMESTAMP() mutations.
		var now time.Time
		needNow := spec.SnapshotTs.IsZero()
		if !needNow {
			for _, a := range spec.Actions {
				if a.HoldUntil == nil {
					needNow = true
					break
				}
			}
		}
		if needNow {
			row, err := txn.Query(ctx, spanner.Statement{SQL: "SELECT CURRENT_TIMESTAMP()"}).Next()
			if err != nil {
				return fmt.Errorf("read CURRENT_TIMESTAMP: %w", err)
			}
			if err := row.Columns(&now); err != nil {
				return fmt.Errorf("scan CURRENT_TIMESTAMP: %w", err)
			}
		}

		snapTs := spec.SnapshotTs
		if snapTs.IsZero() {
			snapTs = now
		}

		var handoffSenderStepID string
		if spec.ConsumedHandoff != "" {
			row, err := txn.ReadRow(ctx, store.TableHandoffs, spanner.Key{spec.ConsumedHandoff}, []string{"StepId"})
			if err != nil {
				return fmt.Errorf("read consumed handoff %s: %w", spec.ConsumedHandoff, err)
			}
			if err := row.Columns(&handoffSenderStepID); err != nil {
				return fmt.Errorf("scan consumed handoff %s: %w", spec.ConsumedHandoff, err)
			}
		}

		holdByType := make(map[string]int64)
		for _, a := range spec.Actions {
			if a.HoldUntil != nil || a.HoldSeconds != nil {
				continue
			}
			if _, ok := holdByType[a.ActionType]; ok {
				continue
			}
			row, err := txn.ReadRow(ctx, store.TableEscrowPolicies, spanner.Key{a.ActionType}, []string{"HoldSeconds"})
			if err != nil {
				if spanner.ErrCode(err) == codes.NotFound {
					holdByType[a.ActionType] = store.DefaultHoldSeconds
					continue
				}
				return fmt.Errorf("read EscrowPolicies(%s): %w", a.ActionType, err)
			}
			var holdSec int64
			if err := row.Columns(&holdSec); err != nil {
				return fmt.Errorf("scan EscrowPolicies(%s): %w", a.ActionType, err)
			}
			holdByType[a.ActionType] = holdSec
		}

		// 2. Buffer mutations: parent tables before interleaved children / queues.
		var muts []*spanner.Mutation

		stepCols := map[string]any{
			"StepId":     stepID,
			"AgentId":    agentID,
			"RunId":      runID,
			"TurnSeq":    turnSeq,
			"Kind":       kind,
			"SnapshotTs": snapTs,
			"CommitTs":   spanner.CommitTimestamp,
			"Status":     status,
		}
		if spec.PrevStepID != "" {
			stepCols["PrevStepId"] = spec.PrevStepID
		}
		muts = append(muts, spanner.InsertMap(store.TableAgentSteps, stepCols))

		// RowWrites + business table mutations.
		for _, w := range spec.Writes {
			if w.TableName == "" || w.RowKey == "" || w.Op == "" {
				return fmt.Errorf("invalid RowMutation %+v: TableName, RowKey, and Op are required", w)
			}
			muts = append(muts, spanner.Insert(
				store.TableRowWrites,
				[]string{"StepId", "TableName", "RowKey", "Op", "CommitTs"},
				[]any{stepID, w.TableName, w.RowKey, w.Op, spanner.CommitTimestamp},
			))

			switch w.Op {
			case store.OpInsert:
				if w.Sidecar {
					muts = append(muts,
						spanner.InsertMap(w.TableName, copyMap(w.Columns)),
						store.RowHeadUpsert(w.TableName, w.RowKey, stepID),
					)
				} else {
					cols := copyWithTracking(w.Columns, stepID)
					muts = append(muts, spanner.InsertMap(w.TableName, cols))
				}
			case store.OpUpdate:
				if w.Sidecar {
					muts = append(muts,
						spanner.UpdateMap(w.TableName, copyMap(w.Columns)),
						store.RowHeadUpsert(w.TableName, w.RowKey, stepID),
					)
				} else {
					cols := copyWithTracking(w.Columns, stepID)
					muts = append(muts, spanner.UpdateMap(w.TableName, cols))
				}
			case store.OpDelete:
				if len(w.Key) == 0 {
					return fmt.Errorf("DELETE mutation on %s (%s) requires Key", w.TableName, w.RowKey)
				}
				muts = append(muts, spanner.Delete(w.TableName, w.Key))
				if w.Sidecar {
					muts = append(muts, store.RowHeadDelete(w.TableName, w.RowKey))
				}
			default:
				return fmt.Errorf("unsupported RowMutation Op %q", w.Op)
			}
		}

		// StepInputs (deduplicated by PK).
		type inputPK struct {
			src, kind, table, rk string
		}
		seenInputs := make(map[inputPK]bool)
		addInput := func(src, inKind, table, rk string, ts time.Time) {
			if src == "" {
				src = store.UntrackedSourceStepID
			}
			if ts.IsZero() {
				ts = snapTs
			}
			pk := inputPK{src: src, kind: inKind, table: table, rk: rk}
			if seenInputs[pk] {
				return
			}
			seenInputs[pk] = true
			muts = append(muts, spanner.Insert(
				store.TableStepInputs,
				[]string{"SourceStepId", "StepId", "Kind", "TableName", "RowKey", "SnapshotTs"},
				[]any{src, stepID, inKind, table, rk, ts},
			))
		}

		for _, r := range spec.Reads {
			addInput(r.SourceStepID, store.InputKindRead, r.TableName, r.RowKey, r.SnapshotTs)
		}
		if spec.PrevStepID != "" {
			addInput(spec.PrevStepID, store.InputKindTurn, "", stepID, snapTs)
		}
		if spec.ConsumedHandoff != "" {
			addInput(handoffSenderStepID, store.InputKindHandoff, "", spec.ConsumedHandoff, snapTs)
		}

		// StepScopes (interleaved in AgentSteps).
		for i, sc := range spec.Scopes {
			ts := sc.SnapshotTs
			if ts.IsZero() {
				ts = snapTs
			}
			filters := sc.Filters
			if filters == nil {
				filters = map[string]any{}
			}
			var rowLimit spanner.NullInt64
			if sc.RowLimit != nil {
				rowLimit = spanner.NullInt64{Int64: *sc.RowLimit, Valid: true}
			}
			muts = append(muts, spanner.Insert(
				store.TableStepScopes,
				[]string{"StepId", "ScopeSeq", "TableName", "Kind", "Filters", "RowLimit", "SnapshotTs"},
				[]any{
					stepID,
					int64(i + 1),
					sc.TableName,
					sc.Kind,
					spanner.NullJSON{Value: filters, Valid: true},
					rowLimit,
					ts,
				},
			))
		}

		// Outgoing Handoffs + HandoffQueue (parent before queue send).
		for i, h := range spec.Handoffs {
			hid := handoffIDs[i]
			payload := h.Payload
			if payload == nil {
				payload = map[string]any{}
			}
			muts = append(muts, spanner.Insert(
				store.TableHandoffs,
				[]string{"HandoffId", "StepId", "ToAgent", "Payload", "Status", "CreatedAt"},
				[]any{
					hid,
					stepID,
					h.ToAgent,
					spanner.NullJSON{Value: payload, Valid: true},
					store.HandoffStatusQueued,
					spanner.CommitTimestamp,
				},
			))
			muts = append(muts, spanner.Send(
				store.QueueHandoff,
				spanner.Key{hid},
				spanner.NullJSON{Value: map[string]any{"to_agent": h.ToAgent}, Valid: true},
			))
		}

		// Consumed handoff update + HandoffQueue ack.
		if spec.ConsumedHandoff != "" {
			muts = append(muts, spanner.Update(
				store.TableHandoffs,
				[]string{"HandoffId", "Status", "ConsumedByStepId"},
				[]any{spec.ConsumedHandoff, store.HandoffStatusConsumed, stepID},
			))
			muts = append(muts, spanner.Ack(
				store.QueueHandoff,
				spanner.Key{spec.ConsumedHandoff},
				spanner.WithIgnoreNotFound(true),
			))
		}

		// Outgoing Actions + ActionQueue (parent before queue send).
		for i, a := range spec.Actions {
			aid := actionIDs[i]
			payload := a.Payload
			if payload == nil {
				payload = map[string]any{}
			}
			actionStatus := a.Status
			if actionStatus == "" {
				actionStatus = store.ActionStatusPending
			}

			var holdUntil time.Time
			switch {
			case a.HoldUntil != nil:
				holdUntil = *a.HoldUntil
			case a.HoldSeconds != nil:
				holdUntil = now.Add(time.Duration(*a.HoldSeconds) * time.Second)
			default:
				holdUntil = now.Add(time.Duration(holdByType[a.ActionType]) * time.Second)
			}

			actionCols := map[string]any{
				"ActionId":   aid,
				"StepId":     stepID,
				"ActionType": a.ActionType,
				"Payload":    spanner.NullJSON{Value: payload, Valid: true},
				"Status":     actionStatus,
				"HoldUntil":  holdUntil,
				"CreatedAt":  spanner.CommitTimestamp,
			}
			switch actionStatus {
			case store.ActionStatusSending:
				actionCols["SendingAt"] = spanner.CommitTimestamp
			case store.ActionStatusSent:
				actionCols["SendingAt"] = spanner.CommitTimestamp
				actionCols["SentAt"] = spanner.CommitTimestamp
			}

			muts = append(muts, spanner.InsertMap(store.TableActions, actionCols))
			if actionStatus == store.ActionStatusPending {
				muts = append(muts, spanner.Send(
					store.QueueAction,
					spanner.Key{aid},
					spanner.NullJSON{Value: map[string]any{"action_type": a.ActionType}, Valid: true},
					spanner.WithDeliveryTime(holdUntil),
				))
			}
		}

		return txn.BufferWrite(muts)
	})
	if err != nil {
		return CommitResult{}, err
	}

	return CommitResult{
		StepID:     stepID,
		CommitTs:   commitTs,
		HandoffIDs: handoffIDs,
		ActionIDs:  actionIDs,
	}, nil
}

func copyMap(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func copyWithTracking(src map[string]any, stepID string) map[string]any {
	out := make(map[string]any, len(src)+2)
	for k, v := range src {
		out[k] = v
	}
	out[store.ColRetconStepID] = stepID
	out[store.ColRetconCommitTs] = spanner.CommitTimestamp
	return out
}
