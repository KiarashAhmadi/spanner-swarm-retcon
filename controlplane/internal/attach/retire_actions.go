package attach

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	legacyTableActions         = "retcon.Actions"
	legacyTableEscrowPolicies  = "retcon.EscrowPolicies"
	legacyIndexActionsByStep   = "retcon.ActionsByStep"
	legacyIndexActionsByStatus = "retcon.ActionsByStatus"
	legacyQueueAction          = "retcon_ActionQueue"

	legacyActionUpgradeWarning = "legacy external-action objects detected; retcon upgrade stays additive and leaves them untouched — run 'retcon retire-actions' to inspect and drop them (D35)"
	retireActionsExportWarning = "Export retcon.Actions and retcon.EscrowPolicies before --apply if you need an audit record."
)

var reCreatePropertyGraphPrefix = regexp.MustCompile(`(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?PROPERTY\s+GRAPH\b`)

// LegacyActionObjectsError formats the refusal error returned when an operation
// targets a database that still contains pre-M11.5 external-action objects.
func LegacyActionObjectsError(legacy *LegacyActionObjects) error {
	return fmt.Errorf(
		"database contains legacy external-action objects (%s); run 'retcon retire-actions' first — see infra/README.md, \"Removing external actions (M11 cutover runbook)\"",
		legacy.Summary(),
	)
}

type propertyGraphElementTable struct {
	BaseSchemaName string   `json:"baseSchemaName"`
	BaseTableName  string   `json:"baseTableName"`
	LabelNames     []string `json:"labelNames"`
}

type propertyGraphMetadata struct {
	NodeTables []propertyGraphElementTable `json:"nodeTables"`
	EdgeTables []propertyGraphElementTable `json:"edgeTables"`
}

func nullJSONBytes(raw any) ([]byte, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case json.RawMessage:
		return v, nil
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	default:
		return json.Marshal(v)
	}
}

func graphMetadataHasAction(meta spanner.NullJSON) (bool, error) {
	if !meta.Valid || meta.Value == nil {
		return false, nil
	}
	data, err := nullJSONBytes(meta.Value)
	if err != nil {
		return false, err
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false, nil
	}
	var parsed propertyGraphMetadata
	if err := json.Unmarshal(trimmed, &parsed); err != nil {
		return false, err
	}
	check := func(tables []propertyGraphElementTable) bool {
		for _, el := range tables {
			if el.BaseTableName == legacyTableActions ||
				(el.BaseSchemaName == store.SchemaRetcon && el.BaseTableName == "Actions") {
				return true
			}
			for _, lbl := range el.LabelNames {
				if lbl == "Action" || lbl == "QueuedAction" {
					return true
				}
			}
		}
		return false
	}
	return check(parsed.NodeTables) || check(parsed.EdgeTables), nil
}

// ActionAckEntry records operator reconciliation evidence for one blocking
// legacy action in a `retcon retire-actions --ack-file` manifest.
type ActionAckEntry struct {
	ActionID       string `json:"action_id"`
	ReconciledWith string `json:"reconciled_with"`
	Note           string `json:"note"`
}

// RetireActionsAck is the operator-supplied JSON file acknowledging the exact
// set of blocking legacy actions before retiring action storage (D35).
type RetireActionsAck struct {
	AcknowledgedBy string           `json:"acknowledged_by"`
	Note           string           `json:"note"`
	Actions        []ActionAckEntry `json:"actions"`
}

// LoadRetireActionsAck reads, parses, and validates a RetireActionsAck JSON file.
func LoadRetireActionsAck(path string) (*RetireActionsAck, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read ack file %q: %w", path, err)
	}
	var ack RetireActionsAck
	if err := json.Unmarshal(raw, &ack); err != nil {
		return nil, fmt.Errorf("parse ack file %q: %w", path, err)
	}
	if err := ValidateRetireActionsAck(&ack); err != nil {
		return nil, err
	}
	return &ack, nil
}

// ValidateRetireActionsAck checks that ack has all required non-empty fields
// and no duplicate action_id entries.
func ValidateRetireActionsAck(ack *RetireActionsAck) error {
	if ack == nil {
		return nil
	}
	if strings.TrimSpace(ack.AcknowledgedBy) == "" {
		return fmt.Errorf("ack file: acknowledged_by is required")
	}
	if strings.TrimSpace(ack.Note) == "" {
		return fmt.Errorf("ack file: note is required")
	}
	seen := make(map[string]bool, len(ack.Actions))
	for i, entry := range ack.Actions {
		id := strings.TrimSpace(entry.ActionID)
		if id == "" {
			return fmt.Errorf("ack file: actions[%d].action_id is required", i)
		}
		if strings.TrimSpace(entry.ReconciledWith) == "" {
			return fmt.Errorf("ack file: actions[%d] (%s) reconciled_with is required", i, id)
		}
		if strings.TrimSpace(entry.Note) == "" {
			return fmt.Errorf("ack file: actions[%d] (%s) note is required", i, id)
		}
		if seen[id] {
			return fmt.Errorf("ack file: duplicate action_id %q", id)
		}
		seen[id] = true
	}
	return nil
}

// ActiveIncidentRef identifies an in-flight incident blocking action retirement.
type ActiveIncidentRef struct {
	IncidentID string `json:"incident_id"`
	Phase      string `json:"phase"`
}

// RetireActionsState captures the read-only snapshot of legacy action row
// counts, change-stream watch sets, and stop/go check findings.
type RetireActionsState struct {
	ActionsCount                 int64               `json:"actions_count"`
	EscrowPoliciesCount          int64               `json:"escrow_policies_count"`
	ActionQueueCount             int64               `json:"action_queue_count"`
	StreamWatchedTables          map[string][]string `json:"stream_watched_tables,omitempty"`
	PendingActionIDs             []string            `json:"pending_action_ids,omitempty"`
	PendingAwaitingApprovalCount int64               `json:"pending_awaiting_approval_count,omitempty"`
	SendingActionIDs             []string            `json:"sending_action_ids,omitempty"`
	UncompensatedActionIDs       []string            `json:"uncompensated_action_ids,omitempty"`
	UncompensatedSentCount       int64               `json:"uncompensated_sent_count,omitempty"`
	UncompensatedUnsentCount     int64               `json:"uncompensated_unsent_count,omitempty"`
	QueuedActionIDs              []string            `json:"queued_action_ids,omitempty"`
	PendingTurnIDs               []string            `json:"pending_turn_ids,omitempty"`
	ActionModePolicyTables       []string            `json:"action_mode_policy_tables,omitempty"`
	ActiveIncidents              []ActiveIncidentRef `json:"active_incidents,omitempty"`
}

// RetireActionsPlan is the deterministic plan and evidence report produced by
// BuildRetireActionsPlan.
type RetireActionsPlan struct {
	Database         string               `json:"database"`
	HasLegacyObjects bool                 `json:"has_legacy_objects"`
	Legacy           *LegacyActionObjects `json:"legacy,omitempty"`
	State            *RetireActionsState  `json:"state,omitempty"`
	Ack              *RetireActionsAck    `json:"ack,omitempty"`
	Blocked          bool                 `json:"blocked"`
	Blockers         []string             `json:"blockers,omitempty"`
	DDL              []string             `json:"ddl"`
}

// IsNoop reports whether the database has no legacy external-action objects to retire.
func (p *RetireActionsPlan) IsNoop() bool {
	return p == nil || (!p.HasLegacyObjects && !p.Blocked && len(p.DDL) == 0)
}

func countTableRowsRO(ctx context.Context, ro *spanner.ReadOnlyTransaction, tableName string) (int64, error) {
	quoted, err := store.QuoteTableName(tableName)
	if err != nil {
		return 0, err
	}
	iter := ro.Query(ctx, spanner.Statement{SQL: "SELECT COUNT(*) FROM " + quoted})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		return 0, fmt.Errorf("count %s: %w", tableName, err)
	}
	var n int64
	if err := row.Columns(&n); err != nil {
		return 0, fmt.Errorf("scan %s count: %w", tableName, err)
	}
	return n, nil
}

func reportHasTableColumn(report *InspectReport, tableName, colName string) bool {
	if report == nil {
		return false
	}
	if defs := report.Retcon.ExistingColumnDefs[tableName]; len(defs) > 0 {
		if _, ok := defs[colName]; ok {
			return true
		}
		for k := range defs {
			if strings.EqualFold(k, colName) {
				return true
			}
		}
		return false
	}
	for _, c := range report.Retcon.ExistingColumns[tableName] {
		if strings.EqualFold(c, colName) {
			return true
		}
	}
	return false
}

// InspectRetireActionsState reads legacy action row counts, change-stream watch
// sets, and all seven M11 cutover stop/go checks in a single strong
// ReadOnlyTransaction. It never modifies any table.
func InspectRetireActionsState(ctx context.Context, client *spanner.Client, report *InspectReport) (*RetireActionsState, error) {
	if report == nil {
		return nil, fmt.Errorf("retire-actions: inspect report is required")
	}
	state := &RetireActionsState{
		StreamWatchedTables: make(map[string][]string),
	}
	if !report.Retcon.HasLegacyActionObjects() {
		return state, nil
	}
	if client == nil {
		return nil, fmt.Errorf("retire-actions: spanner client is required")
	}

	existingTables := toStringSet(report.Retcon.ExistingTables)
	legacyQueues := toStringSet(report.Retcon.LegacyActionObjects.Queues)
	hasActions := existingTables[legacyTableActions]
	hasEscrow := existingTables[legacyTableEscrowPolicies]
	hasActionQueue := legacyQueues[legacyQueueAction]

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	var err error
	if hasActions {
		if state.ActionsCount, err = countTableRowsRO(ctx, ro, legacyTableActions); err != nil {
			return nil, fmt.Errorf("retire-actions: %w", err)
		}
	}
	if hasEscrow {
		if state.EscrowPoliciesCount, err = countTableRowsRO(ctx, ro, legacyTableEscrowPolicies); err != nil {
			return nil, fmt.Errorf("retire-actions: %w", err)
		}
	}
	if hasActionQueue {
		if state.ActionQueueCount, err = countTableRowsRO(ctx, ro, legacyQueueAction); err != nil {
			return nil, fmt.Errorf("retire-actions: %w", err)
		}
	}

	// Collect watched tables for every stream watching retcon.Actions.
	for _, streamName := range report.Retcon.LegacyActionObjects.ChangeStreams {
		var watched []string
		iter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME
			      FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES
			      WHERE CHANGE_STREAM_NAME = @stream
			      ORDER BY TABLE_SCHEMA, TABLE_NAME`,
			Params: map[string]any{"stream": streamName},
		})
		if err := iter.Do(func(r *spanner.Row) error {
			var schema, name string
			if err := r.Columns(&schema, &name); err != nil {
				return err
			}
			watched = append(watched, store.CanonicalTableName(schema, name))
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: read change stream %s tables: %w", streamName, err)
		}
		sort.Strings(watched)
		state.StreamWatchedTables[streamName] = watched
	}

	// Checks 1–3: PENDING, SENDING, and uncompensated COMPENSATION_REQUIRED actions.
	if hasActions {
		hasApproval := reportHasTableColumn(report, legacyTableActions, "ApprovalStatus")
		hasCompSentAt := reportHasTableColumn(report, legacyTableActions, "CompensationSentAt")

		if hasApproval {
			iter := ro.Query(ctx, spanner.Statement{
				SQL: `SELECT ActionId, ApprovalStatus FROM ` + legacyTableActions + ` WHERE Status = 'PENDING' ORDER BY ActionId`,
			})
			if err := iter.Do(func(r *spanner.Row) error {
				var id string
				var approval spanner.NullString
				if err := r.Columns(&id, &approval); err != nil {
					return err
				}
				state.PendingActionIDs = append(state.PendingActionIDs, id)
				if approval.Valid && approval.StringVal == "REQUIRED" {
					state.PendingAwaitingApprovalCount++
				}
				return nil
			}); err != nil {
				return nil, fmt.Errorf("retire-actions: check pending actions: %w", err)
			}
		} else {
			iter := ro.Query(ctx, spanner.Statement{
				SQL: `SELECT ActionId FROM ` + legacyTableActions + ` WHERE Status = 'PENDING' ORDER BY ActionId`,
			})
			if err := iter.Do(func(r *spanner.Row) error {
				var id string
				if err := r.Columns(&id); err != nil {
					return err
				}
				state.PendingActionIDs = append(state.PendingActionIDs, id)
				return nil
			}); err != nil {
				return nil, fmt.Errorf("retire-actions: check pending actions: %w", err)
			}
		}

		sendIter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT ActionId FROM ` + legacyTableActions + ` WHERE Status = 'SENDING' ORDER BY ActionId`,
		})
		if err := sendIter.Do(func(r *spanner.Row) error {
			var id string
			if err := r.Columns(&id); err != nil {
				return err
			}
			state.SendingActionIDs = append(state.SendingActionIDs, id)
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: check sending actions: %w", err)
		}

		compSQL := `SELECT ActionId, SentAt FROM ` + legacyTableActions + ` WHERE Status = 'COMPENSATION_REQUIRED' ORDER BY ActionId`
		if hasCompSentAt {
			compSQL = `SELECT ActionId, SentAt FROM ` + legacyTableActions + ` WHERE Status = 'COMPENSATION_REQUIRED' AND CompensationSentAt IS NULL ORDER BY ActionId`
		}
		compIter := ro.Query(ctx, spanner.Statement{SQL: compSQL})
		if err := compIter.Do(func(r *spanner.Row) error {
			var id string
			var sentAt spanner.NullTime
			if err := r.Columns(&id, &sentAt); err != nil {
				return err
			}
			state.UncompensatedActionIDs = append(state.UncompensatedActionIDs, id)
			if sentAt.Valid {
				state.UncompensatedSentCount++
			} else {
				state.UncompensatedUnsentCount++
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: check uncompensated actions: %w", err)
		}
	}

	// Check 4: queued messages in retcon_ActionQueue.
	if hasActionQueue {
		qIter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT ActionId FROM ` + legacyQueueAction + ` ORDER BY ActionId`,
		})
		if err := qIter.Do(func(r *spanner.Row) error {
			var id string
			if err := r.Columns(&id); err != nil {
				return err
			}
			state.QueuedActionIDs = append(state.QueuedActionIDs, id)
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: check %s messages: %w", legacyQueueAction, err)
		}
	}

	// Check 5: open, unexpired retcon.PendingTurns containing a staged action op.
	if existingTables[store.TablePendingTurns] {
		ptIter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TurnId, State FROM ` + store.TablePendingTurns + ` WHERE Status = 'OPEN' AND ExpiresAt > CURRENT_TIMESTAMP() ORDER BY TurnId`,
		})
		if err := ptIter.Do(func(r *spanner.Row) error {
			var turnID, rawState string
			if err := r.Columns(&turnID, &rawState); err != nil {
				return err
			}
			var parsed struct {
				StagedOps []struct {
					Op string `json:"op"`
				} `json:"staged_ops"`
			}
			if err := json.Unmarshal([]byte(rawState), &parsed); err != nil {
				return fmt.Errorf("parse %s.State for %s: %w", store.TablePendingTurns, turnID, err)
			}
			for _, op := range parsed.StagedOps {
				if op.Op == "action" {
					state.PendingTurnIDs = append(state.PendingTurnIDs, turnID)
					break
				}
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: check pending turns: %w", err)
		}
	}

	// Check 6: retcon.TablePolicies with APPEND_REVERSAL mode ACTION.
	if existingTables[store.TableTablePolicies] {
		tpIter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TableName, ReversalConfig FROM ` + store.TableTablePolicies + ` WHERE Policy = 'APPEND_REVERSAL' ORDER BY TableName`,
		})
		if err := tpIter.Do(func(r *spanner.Row) error {
			var tableName string
			var revJSON spanner.NullJSON
			if err := r.Columns(&tableName, &revJSON); err != nil {
				return err
			}
			mode := store.ReversalModeRow
			if revJSON.Valid && revJSON.Value != nil {
				data, err := nullJSONBytes(revJSON.Value)
				if err != nil {
					return fmt.Errorf("encode %s.ReversalConfig for %s: %w", store.TableTablePolicies, tableName, err)
				}
				trimmed := bytes.TrimSpace(data)
				if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
					var cfg struct {
						Mode string `json:"mode"`
					}
					if err := json.Unmarshal(trimmed, &cfg); err != nil {
						return fmt.Errorf("parse %s.ReversalConfig for %s: %w", store.TableTablePolicies, tableName, err)
					}
					if strings.TrimSpace(cfg.Mode) != "" {
						mode = strings.TrimSpace(cfg.Mode)
					}
				}
			}
			if strings.EqualFold(mode, store.ReversalModeAction) {
				state.ActionModePolicyTables = append(state.ActionModePolicyTables, tableName)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: check table policies: %w", err)
		}
	}

	// Check 7: active incidents in FLAGGED, CONTAINING, or RESOLVING.
	if existingTables[store.TableIncidents] {
		incIter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT IncidentId, Phase FROM ` + store.TableIncidents + ` WHERE Phase IN ('FLAGGED', 'CONTAINING', 'RESOLVING') ORDER BY IncidentId`,
		})
		if err := incIter.Do(func(r *spanner.Row) error {
			var id, phase string
			if err := r.Columns(&id, &phase); err != nil {
				return err
			}
			state.ActiveIncidents = append(state.ActiveIncidents, ActiveIncidentRef{
				IncidentID: id,
				Phase:      phase,
			})
			return nil
		}); err != nil {
			return nil, fmt.Errorf("retire-actions: check active incidents: %w", err)
		}
	}

	sort.Strings(state.PendingActionIDs)
	sort.Strings(state.SendingActionIDs)
	sort.Strings(state.UncompensatedActionIDs)
	sort.Strings(state.QueuedActionIDs)
	sort.Strings(state.PendingTurnIDs)
	sort.Strings(state.ActionModePolicyTables)
	return state, nil
}

// BuildRetireActionsPlan evaluates all seven stop/go checks (plus empty-stream
// safety) and computes the single-batch DDL required to drop all legacy
// external-action objects offline.
func BuildRetireActionsPlan(report *InspectReport, state *RetireActionsState, ack *RetireActionsAck, databaseID string) (*RetireActionsPlan, error) {
	if report == nil {
		return nil, fmt.Errorf("retire-actions: inspect report is required")
	}
	dbID := strings.TrimSpace(databaseID)
	if dbID == "" {
		dbID = report.Database
	}
	return buildRetireActionsPlanFromStatements(report, state, ack, dbID, migrate.EmbeddedCoreStatements(dbID))
}

func buildRetireActionsPlanFromStatements(report *InspectReport, state *RetireActionsState, ack *RetireActionsAck, dbID string, coreStmts []string) (*RetireActionsPlan, error) {
	if ack != nil {
		if err := ValidateRetireActionsAck(ack); err != nil {
			return nil, err
		}
	}

	plan := &RetireActionsPlan{
		Database: dbID,
		Ack:      ack,
		DDL:      []string{},
	}
	if !report.Retcon.HasLegacyActionObjects() {
		return plan, nil
	}

	if state == nil {
		state = &RetireActionsState{}
	}
	legacy := report.Retcon.LegacyActionObjects
	plan.HasLegacyObjects = true
	plan.Legacy = legacy
	plan.State = state

	// Compute the exact union of blocking action IDs (checks 1–3).
	blockingActionSet := make(map[string]bool)
	for _, id := range state.PendingActionIDs {
		blockingActionSet[id] = true
	}
	for _, id := range state.SendingActionIDs {
		blockingActionSet[id] = true
	}
	for _, id := range state.UncompensatedActionIDs {
		blockingActionSet[id] = true
	}

	ackSet := make(map[string]bool)
	if ack != nil {
		for _, entry := range ack.Actions {
			ackSet[strings.TrimSpace(entry.ActionID)] = true
		}
		var missing, extra []string
		for _, id := range sortedStringKeys(blockingActionSet) {
			if !ackSet[id] {
				missing = append(missing, id)
			}
		}
		for _, id := range sortedStringKeys(ackSet) {
			if !blockingActionSet[id] {
				extra = append(extra, id)
			}
		}
		if len(missing) > 0 || len(extra) > 0 {
			var diffParts []string
			if len(missing) > 0 {
				diffParts = append(diffParts, "missing: ["+strings.Join(missing, ", ")+"]")
			}
			if len(extra) > 0 {
				diffParts = append(diffParts, "extra: ["+strings.Join(extra, ", ")+"]")
			}
			plan.Blockers = append(plan.Blockers, fmt.Sprintf("ack file does not match blocking action IDs exactly (%s)", strings.Join(diffParts, "; ")))
		}
	}

	unacked := func(ids []string) []string {
		var out []string
		for _, id := range ids {
			if !ackSet[id] {
				out = append(out, id)
			}
		}
		sort.Strings(out)
		return out
	}

	// Check 1: PENDING actions.
	if rem := unacked(state.PendingActionIDs); len(rem) > 0 {
		detail := ""
		if state.PendingAwaitingApprovalCount > 0 {
			detail = fmt.Sprintf(" (%d awaiting approval)", state.PendingAwaitingApprovalCount)
		}
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 1: %d unacknowledged PENDING action(s)%s: %s",
			len(rem), detail, strings.Join(rem, ", "),
		))
	}

	// Check 2: SENDING actions.
	if rem := unacked(state.SendingActionIDs); len(rem) > 0 {
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 2: %d unacknowledged SENDING action(s): %s",
			len(rem), strings.Join(rem, ", "),
		))
	}

	// Check 3: COMPENSATION_REQUIRED actions without CompensationSentAt.
	if rem := unacked(state.UncompensatedActionIDs); len(rem) > 0 {
		detail := ""
		if state.UncompensatedSentCount > 0 || state.UncompensatedUnsentCount > 0 {
			detail = fmt.Sprintf(" (sent=%d, unsent=%d)", state.UncompensatedSentCount, state.UncompensatedUnsentCount)
		}
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 3: %d unacknowledged COMPENSATION_REQUIRED action(s) without CompensationSentAt%s: %s",
			len(rem), detail, strings.Join(rem, ", "),
		))
	}

	// Check 4: retcon_ActionQueue messages not in validated ack set.
	if rem := unacked(state.QueuedActionIDs); len(rem) > 0 {
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 4: %d unacknowledged queued message(s) in %s: %s",
			len(rem), legacyQueueAction, strings.Join(rem, ", "),
		))
	}

	// Check 5: open, unexpired PendingTurns with staged action op (cannot be ack-bypassed).
	if len(state.PendingTurnIDs) > 0 {
		turns := slices.Clone(state.PendingTurnIDs)
		sort.Strings(turns)
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 5: %d open unexpired %s row(s) contain staged action ops: %s",
			len(turns), store.TablePendingTurns, strings.Join(turns, ", "),
		))
	}

	// Check 6: APPEND_REVERSAL policies with mode ACTION (cannot be ack-bypassed).
	if len(state.ActionModePolicyTables) > 0 {
		tbls := slices.Clone(state.ActionModePolicyTables)
		sort.Strings(tbls)
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 6: %d %s row(s) use APPEND_REVERSAL mode ACTION: %s",
			len(tbls), store.TableTablePolicies, strings.Join(tbls, ", "),
		))
	}

	// Check 7: active incidents (cannot be ack-bypassed).
	if len(state.ActiveIncidents) > 0 {
		incs := slices.Clone(state.ActiveIncidents)
		sort.Slice(incs, func(i, j int) bool { return incs[i].IncidentID < incs[j].IncidentID })
		parts := make([]string, len(incs))
		for i, inc := range incs {
			parts[i] = fmt.Sprintf("%s (%s)", inc.IncidentID, inc.Phase)
		}
		plan.Blockers = append(plan.Blockers, fmt.Sprintf(
			"check 7: %d active incident(s) in FLAGGED/CONTAINING/RESOLVING: %s",
			len(incs), strings.Join(parts, ", "),
		))
	}

	// Build single-batch DDL in real-Spanner-verified order:
	// 1. ALTER CHANGE STREAM for every stream watching retcon.Actions.
	streams := slices.Clone(legacy.ChangeStreams)
	sort.Strings(streams)
	for _, streamName := range streams {
		remSet := make(map[string]bool)
		for _, tbl := range state.StreamWatchedTables[streamName] {
			if tbl == legacyTableActions {
				continue
			}
			remSet[tbl] = true
		}
		remaining := sortedStringKeys(remSet)
		if len(remaining) == 0 {
			plan.Blockers = append(plan.Blockers, fmt.Sprintf(
				"change stream %s watches only %s; drop or alter it to watch at least one other table before retiring actions",
				streamName, legacyTableActions,
			))
			continue
		}
		quotedStream, err := store.QuoteIdent(streamName)
		if err != nil {
			return nil, fmt.Errorf("retire-actions: invalid change stream name %q: %w", streamName, err)
		}
		quotedTables := make([]string, len(remaining))
		for i, tbl := range remaining {
			qt, err := store.QuoteTableName(tbl)
			if err != nil {
				return nil, fmt.Errorf("retire-actions: invalid watched table %q: %w", tbl, err)
			}
			quotedTables[i] = qt
		}
		plan.DDL = append(plan.DDL, fmt.Sprintf("ALTER CHANGE STREAM %s SET FOR %s", quotedStream, strings.Join(quotedTables, ", ")))
	}

	// 2. CREATE OR REPLACE PROPERTY GRAPH retcon.RetconGraph.
	if legacy.GraphHasAction {
		var graphStmt string
		for _, stmt := range coreStmts {
			kind, name := classifyCoreStatement(stmt)
			if kind == "PROPERTY_GRAPH" && name == store.GraphRetcon {
				graphStmt = reCreatePropertyGraphPrefix.ReplaceAllString(strings.TrimSpace(stmt), "CREATE OR REPLACE PROPERTY GRAPH")
				break
			}
		}
		if graphStmt == "" {
			return nil, fmt.Errorf("retire-actions: embedded core schema missing property graph %s", store.GraphRetcon)
		}
		plan.DDL = append(plan.DDL, graphStmt)
	}

	// 3. DROP QUEUE retcon_ActionQueue.
	legacyQueues := toStringSet(legacy.Queues)
	if legacyQueues[legacyQueueAction] {
		plan.DDL = append(plan.DDL, fmt.Sprintf("DROP QUEUE %s", legacyQueueAction))
	}

	// 4. DROP INDEX for each legacy index (sorted).
	indexes := slices.Clone(legacy.Indexes)
	sort.Strings(indexes)
	for _, idx := range indexes {
		if !store.IsValidTableName(idx) {
			return nil, fmt.Errorf("retire-actions: invalid index name %q", idx)
		}
		plan.DDL = append(plan.DDL, fmt.Sprintf("DROP INDEX %s", idx))
	}

	// 5. DROP TABLE retcon.Actions.
	legacyTables := toStringSet(legacy.Tables)
	if legacyTables[legacyTableActions] {
		plan.DDL = append(plan.DDL, fmt.Sprintf("DROP TABLE %s", legacyTableActions))
	}

	// 6. DROP TABLE retcon.EscrowPolicies.
	if legacyTables[legacyTableEscrowPolicies] {
		plan.DDL = append(plan.DDL, fmt.Sprintf("DROP TABLE %s", legacyTableEscrowPolicies))
	}

	plan.Blocked = len(plan.Blockers) > 0
	return plan, nil
}

// FormatRetireActionsPlan renders a RetireActionsPlan as a human-readable
// status, evidence, and DDL report.
func FormatRetireActionsPlan(plan *RetireActionsPlan) string {
	var b strings.Builder
	if plan == nil || plan.IsNoop() {
		if plan != nil && plan.Database != "" {
			fmt.Fprintf(&b, "Database: %s\n", plan.Database)
		}
		b.WriteString("Status:   NO-OP\n\nNo legacy external-action objects detected.\n")
		return b.String()
	}

	statusStr := "READY"
	if plan.Blocked {
		statusStr = "BLOCKED"
	}
	if plan.Database != "" {
		fmt.Fprintf(&b, "Database: %s\n", plan.Database)
	}
	fmt.Fprintf(&b, "Status:   %s\n", statusStr)
	fmt.Fprintf(&b, "WARNING:  %s\n", retireActionsExportWarning)

	b.WriteString("\nLegacy action objects:\n")
	leg := plan.Legacy
	st := plan.State
	if st == nil {
		st = &RetireActionsState{}
	}
	if leg != nil {
		for _, tbl := range leg.Tables {
			switch tbl {
			case legacyTableActions:
				fmt.Fprintf(&b, "  - table %s (%d row(s))\n", tbl, st.ActionsCount)
			case legacyTableEscrowPolicies:
				fmt.Fprintf(&b, "  - table %s (%d row(s))\n", tbl, st.EscrowPoliciesCount)
			default:
				fmt.Fprintf(&b, "  - table %s\n", tbl)
			}
		}
		for _, idx := range leg.Indexes {
			fmt.Fprintf(&b, "  - index %s\n", idx)
		}
		for _, q := range leg.Queues {
			if q == legacyQueueAction {
				fmt.Fprintf(&b, "  - queue %s (%d message(s))\n", q, st.ActionQueueCount)
			} else {
				fmt.Fprintf(&b, "  - queue %s\n", q)
			}
		}
		if leg.GraphHasAction {
			fmt.Fprintf(&b, "  - property graph %s (Action/QueuedAction)\n", store.GraphRetcon)
		}
		for _, cs := range leg.ChangeStreams {
			fmt.Fprintf(&b, "  - change stream %s (watching %s)\n", cs, legacyTableActions)
		}
	}

	b.WriteString("\nStop/go checks:\n")
	fmt.Fprintf(&b, "  1. PENDING actions: %d (awaiting_approval=%d)\n", len(st.PendingActionIDs), st.PendingAwaitingApprovalCount)
	fmt.Fprintf(&b, "  2. SENDING actions: %d\n", len(st.SendingActionIDs))
	fmt.Fprintf(&b, "  3. Uncompensated COMPENSATION_REQUIRED actions: %d (sent=%d, unsent=%d)\n",
		len(st.UncompensatedActionIDs), st.UncompensatedSentCount, st.UncompensatedUnsentCount)
	fmt.Fprintf(&b, "  4. %s messages: %d\n", legacyQueueAction, len(st.QueuedActionIDs))
	fmt.Fprintf(&b, "  5. Open unexpired %s with staged action ops: %d\n", store.TablePendingTurns, len(st.PendingTurnIDs))
	fmt.Fprintf(&b, "  6. %s with APPEND_REVERSAL mode ACTION: %d\n", store.TableTablePolicies, len(st.ActionModePolicyTables))
	fmt.Fprintf(&b, "  7. Active incidents (FLAGGED/CONTAINING/RESOLVING): %d\n", len(st.ActiveIncidents))

	if plan.Ack != nil {
		b.WriteString("\nAcknowledgment evidence:\n")
		fmt.Fprintf(&b, "  acknowledged_by: %s\n", strings.TrimSpace(plan.Ack.AcknowledgedBy))
		fmt.Fprintf(&b, "  note: %s\n", strings.TrimSpace(plan.Ack.Note))
		fmt.Fprintf(&b, "  actions (%d):\n", len(plan.Ack.Actions))
		entries := slices.Clone(plan.Ack.Actions)
		sort.Slice(entries, func(i, j int) bool { return entries[i].ActionID < entries[j].ActionID })
		for _, e := range entries {
			fmt.Fprintf(&b, "    - %s | reconciled_with=%s | note=%s\n",
				strings.TrimSpace(e.ActionID),
				strings.TrimSpace(e.ReconciledWith),
				strings.TrimSpace(e.Note),
			)
		}
	}

	if len(plan.Blockers) > 0 {
		fmt.Fprintf(&b, "\nBlockers (%d):\n", len(plan.Blockers))
		for _, bl := range plan.Blockers {
			fmt.Fprintf(&b, "  - %s\n", bl)
		}
	}

	b.WriteString("\nPlanned DDL:\n")
	b.WriteString(FormatPlanSQL(plan.DDL, nil))
	return b.String()
}

// ApplyRetireActions re-inspects the database and re-runs all stop/go checks
// right before executing the single-batch drop DDL via UpdateDatabaseDdl.
// If any blocker remains, it returns the populated plan and a non-nil error
// without executing any DDL.
func ApplyRetireActions(ctx context.Context, project, instanceID, databaseID string, ack *RetireActionsAck) (*RetireActionsPlan, error) {
	if ack != nil {
		if err := ValidateRetireActionsAck(ack); err != nil {
			return nil, err
		}
	}
	report, err := Inspect(ctx, project, instanceID, databaseID)
	if err != nil {
		return nil, err
	}
	if !report.Retcon.HasLegacyActionObjects() {
		return BuildRetireActionsPlan(report, nil, ack, databaseID)
	}

	dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instanceID, databaseID)
	client, err := spanner.NewClient(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("retire-actions: open spanner client: %w", err)
	}
	state, err := InspectRetireActionsState(ctx, client, report)
	client.Close()
	if err != nil {
		return nil, err
	}

	plan, err := BuildRetireActionsPlan(report, state, ack, databaseID)
	if err != nil {
		return nil, err
	}
	if plan.Blocked {
		return plan, fmt.Errorf("retire-actions: blocked by %d unresolved check(s); no schema changes were applied", len(plan.Blockers))
	}
	if plan.IsNoop() {
		return plan, nil
	}

	if err := migrate.UpdateDatabaseDDL(ctx, project, instanceID, databaseID, plan.DDL); err != nil {
		return plan, fmt.Errorf("apply retire-actions ddl: %w", err)
	}
	return plan, nil
}
