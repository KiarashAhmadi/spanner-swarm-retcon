package guard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/lineage"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// ContainmentRunner is the subset of containment operations needed by TriggerService.
type ContainmentRunner interface {
	FlagAndContain(ctx context.Context, req contain.FlagRequest) (*contain.Incident, error)
	ContainIncident(ctx context.Context, incidentID string) (*contain.Incident, error)
	GetIncident(ctx context.Context, incidentID string) (*contain.Incident, error)
}

// PreviewFunc runs a read-only dry-run blast-radius preview for a step (I12).
type PreviewFunc func(ctx context.Context, stepID string) (*resolve.PreviewResult, error)

// TriggerStore abstracts Spanner persistence for POST /v1/triggers so business
// logic and locator resolution can be tested offline as well as on real Spanner.
type TriggerStore interface {
	FindStepByConversation(ctx context.Context, agentID, runID string, turnSeq int64) (string, error)
	FindLastWriterStep(ctx context.Context, tableName, rowKey string) (string, error)
	GetTrigger(ctx context.Context, source, dedupeKey string) (*TriggerRecord, error)
	GetAlert(ctx context.Context, alertID string) (*AlertRecord, error)
	RecordTriggerAndAlert(ctx context.Context, trig TriggerRecord, alert AlertRecord) (existing *TriggerRecord, existingAlert *AlertRecord, created bool, err error)
	MarkAlertNotified(ctx context.Context, alertID string, notifiedAt time.Time) error
}

// TriggerService executes guardrail and anomaly triggers for POST /v1/triggers.
type TriggerService struct {
	store       TriggerStore
	containment ContainmentRunner
	previewFn   PreviewFunc
	notifier    *Notifier
	nowFn       func() time.Time
}

// TriggerOption configures a TriggerService.
type TriggerOption func(*TriggerService)

// WithTriggerNotifier attaches an optional Notifier used when callers pass
// alert_channels directly on POST /v1/triggers.
func WithTriggerNotifier(n *Notifier) TriggerOption {
	return func(s *TriggerService) {
		s.notifier = n
	}
}

// WithPreviewFunc overrides the dry-run preview function (for unit tests).
func WithPreviewFunc(fn PreviewFunc) TriggerOption {
	return func(s *TriggerService) {
		if fn != nil {
			s.previewFn = fn
		}
	}
}

// NewTriggerService creates a Spanner-backed TriggerService for the coordinator API.
func NewTriggerService(client *spanner.Client, containment ContainmentRunner, opts ...TriggerOption) *TriggerService {
	var st TriggerStore
	var previewFn PreviewFunc
	if client != nil {
		st = NewSpannerTriggerStore(client)
		previewFn = func(ctx context.Context, stepID string) (*resolve.PreviewResult, error) {
			return resolve.Preview(ctx, client, stepID)
		}
	}
	return NewTriggerServiceWithStore(st, containment, previewFn, opts...)
}

// NewTriggerServiceWithStore creates a TriggerService with injected dependencies.
func NewTriggerServiceWithStore(st TriggerStore, containment ContainmentRunner, previewFn PreviewFunc, opts ...TriggerOption) *TriggerService {
	s := &TriggerService{
		store:       st,
		containment: containment,
		previewFn:   previewFn,
		nowFn:       func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

type alertDetailPayload struct {
	Mode       string                 `json:"mode"`
	Reason     string                 `json:"reason,omitempty"`
	DedupeKey  string                 `json:"dedupe_key"`
	IncidentID string                 `json:"incident_id,omitempty"`
	Phase      string                 `json:"phase,omitempty"`
	Steps      int                    `json:"steps,omitempty"`
	Preview    *resolve.PreviewResult `json:"preview,omitempty"`
}

// Trigger validates the request, resolves its step locator, executes contain or
// preview idempotently keyed by (source, dedupe_key), and records retcon.GuardTriggers
// and retcon.Alerts.
func (s *TriggerService) Trigger(ctx context.Context, req TriggerRequest) (*TriggerResponse, error) {
	if s.store == nil {
		return nil, errors.New("guard: trigger store not configured")
	}

	source := strings.TrimSpace(req.Source)
	if source == "" {
		return nil, fmt.Errorf("%w: source is required", ErrInvalidInput)
	}
	if len(source) > maxSourceLen {
		return nil, fmt.Errorf("%w: source exceeds %d bytes", ErrInvalidInput, maxSourceLen)
	}

	mode, err := NormalizeMode(req.Mode)
	if err != nil {
		return nil, err
	}

	dedupeKey := strings.TrimSpace(req.DedupeKey)
	if len(dedupeKey) > maxDedupeKeyLen {
		return nil, fmt.Errorf("%w: dedupe_key exceeds %d bytes", ErrInvalidInput, maxDedupeKeyLen)
	}

	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "guard trigger: " + source
	}
	reason = truncateString(reason, maxReasonLen)

	stepID, tableName, rowKey, err := s.resolveLocator(ctx, req)
	if err != nil {
		return nil, err
	}
	if dedupeKey == "" {
		dedupeKey = stepID
	}
	alertID := DeterministicAlertID(source, dedupeKey)

	// Fast-path idempotency check before invoking contain or preview.
	existing, err := s.store.GetTrigger(ctx, source, dedupeKey)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		existingAlert, err := s.store.GetAlert(ctx, DeterministicAlertID(existing.Source, existing.DedupeKey))
		if err != nil {
			return nil, err
		}
		return s.buildExistingResponse(ctx, existing, existingAlert)
	}

	switch mode {
	case ModeContain:
		return s.executeContain(ctx, source, dedupeKey, alertID, stepID, tableName, rowKey, reason, req.AlertChannels)
	case ModePreview:
		return s.executePreview(ctx, source, dedupeKey, alertID, stepID, tableName, rowKey, reason, req.AlertChannels)
	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrInvalidInput, mode)
	}
}

func (s *TriggerService) resolveLocator(ctx context.Context, req TriggerRequest) (stepID, tableName, rowKey string, err error) {
	hasStep := strings.TrimSpace(req.StepID) != ""
	hasConv := strings.TrimSpace(req.AgentID) != "" || strings.TrimSpace(req.RunID) != "" || req.TurnSeq != nil
	hasRow := strings.TrimSpace(req.Table) != "" || strings.TrimSpace(req.RowKey) != ""

	count := 0
	if hasStep {
		count++
	}
	if hasConv {
		count++
	}
	if hasRow {
		count++
	}
	if count == 0 {
		return "", "", "", fmt.Errorf("%w: one step locator is required (step_id, agent_id/run_id/turn_seq, or table/row_key)", ErrInvalidInput)
	}
	if count > 1 {
		return "", "", "", fmt.Errorf("%w: ambiguous step locator: specify only one of step_id, agent_id/run_id/turn_seq, or table/row_key", ErrInvalidInput)
	}

	switch {
	case hasStep:
		return strings.TrimSpace(req.StepID), "", "", nil

	case hasConv:
		agentID := strings.TrimSpace(req.AgentID)
		runID := strings.TrimSpace(req.RunID)
		if agentID == "" || runID == "" || req.TurnSeq == nil {
			return "", "", "", fmt.Errorf("%w: agent_id, run_id, and turn_seq are all required for conversation lookup", ErrInvalidInput)
		}
		id, err := s.store.FindStepByConversation(ctx, agentID, runID, *req.TurnSeq)
		if err != nil {
			return "", "", "", err
		}
		return id, "", "", nil

	default:
		tbl := strings.TrimSpace(req.Table)
		rk := strings.TrimSpace(req.RowKey)
		if tbl == "" || rk == "" {
			return "", "", "", fmt.Errorf("%w: both table and row_key are required for row lookup", ErrInvalidInput)
		}
		if !store.IsValidTableName(tbl) {
			return "", "", "", fmt.Errorf("%w: invalid table name %q", ErrInvalidInput, tbl)
		}
		id, err := s.store.FindLastWriterStep(ctx, tbl, rk)
		if err != nil {
			return "", "", "", err
		}
		return id, tbl, rk, nil
	}
}

func (s *TriggerService) executeContain(
	ctx context.Context,
	source, dedupeKey, alertID, stepID, tableName, rowKey, reason string,
	alertChannels []string,
) (*TriggerResponse, error) {
	if s.containment == nil {
		return nil, errors.New("guard: containment service not configured")
	}

	flaggedBy := truncateString("guard:"+source, maxFlaggedByLen)
	inc, err := s.containment.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    stepID,
		Reason:    reason,
		FlaggedBy: flaggedBy,
	})
	if err != nil {
		if errors.Is(err, contain.ErrStepNotFound) || errors.Is(err, lineage.ErrStepNotFound) {
			return nil, fmt.Errorf("%w: %v", ErrStepNotFound, err)
		}
		return nil, err
	}

	detailBytes, err := json.Marshal(alertDetailPayload{
		Mode:       ModeLower(ModeContain),
		Reason:     reason,
		DedupeKey:  dedupeKey,
		IncidentID: inc.IncidentID,
		Phase:      inc.Phase,
		Steps:      inc.Steps,
	})
	if err != nil {
		return nil, fmt.Errorf("guard: marshal contain alert detail: %w", err)
	}

	trig := TriggerRecord{
		Source:     source,
		DedupeKey:  dedupeKey,
		StepID:     stepID,
		Mode:       ModeContain,
		IncidentID: inc.IncidentID,
	}
	alert := AlertRecord{
		AlertID:    alertID,
		Kind:       AlertKindGuardBreach,
		Severity:   SeverityHigh,
		TableName:  tableName,
		RowKey:     rowKey,
		IncidentID: inc.IncidentID,
		StepID:     stepID,
		Source:     source,
		Detail:     detailBytes,
	}

	existing, existingAlert, created, err := s.store.RecordTriggerAndAlert(ctx, trig, alert)
	if err != nil {
		return nil, err
	}
	if !created && existing != nil {
		return s.buildExistingResponse(ctx, existing, existingAlert)
	}

	firedAt := s.nowFn()
	if existing != nil && !existing.FiredAt.IsZero() {
		firedAt = existing.FiredAt.UTC()
	}

	resp := &TriggerResponse{
		Source:       source,
		DedupeKey:    dedupeKey,
		StepID:       stepID,
		Mode:         ModeLower(ModeContain),
		Deduplicated: false,
		AlertID:      alertID,
		Notified:     false,
		FiredAt:      firedAt,
		Incident:     inc,
	}

	s.maybeDeliverChannels(ctx, resp, reason, SeverityHigh, alertChannels)
	return resp, nil
}

func (s *TriggerService) executePreview(
	ctx context.Context,
	source, dedupeKey, alertID, stepID, tableName, rowKey, reason string,
	alertChannels []string,
) (*TriggerResponse, error) {
	if s.previewFn == nil {
		return nil, errors.New("guard: preview function not configured")
	}

	preview, err := s.previewFn(ctx, stepID)
	if err != nil {
		if errors.Is(err, lineage.ErrStepNotFound) || errors.Is(err, resolve.ErrNotFound) {
			return nil, fmt.Errorf("%w: %v", ErrStepNotFound, err)
		}
		return nil, err
	}

	detailBytes, err := json.Marshal(alertDetailPayload{
		Mode:      ModeLower(ModePreview),
		Reason:    reason,
		DedupeKey: dedupeKey,
		Preview:   preview,
	})
	if err != nil {
		return nil, fmt.Errorf("guard: marshal preview alert detail: %w", err)
	}

	trig := TriggerRecord{
		Source:    source,
		DedupeKey: dedupeKey,
		StepID:    stepID,
		Mode:      ModePreview,
	}
	alert := AlertRecord{
		AlertID:   alertID,
		Kind:      AlertKindGuardBreach,
		Severity:  SeverityMedium,
		TableName: tableName,
		RowKey:    rowKey,
		StepID:    stepID,
		Source:    source,
		Detail:    detailBytes,
	}

	existing, existingAlert, created, err := s.store.RecordTriggerAndAlert(ctx, trig, alert)
	if err != nil {
		return nil, err
	}
	if !created && existing != nil {
		return s.buildExistingResponse(ctx, existing, existingAlert)
	}

	firedAt := s.nowFn()
	if existing != nil && !existing.FiredAt.IsZero() {
		firedAt = existing.FiredAt.UTC()
	}

	resp := &TriggerResponse{
		Source:       source,
		DedupeKey:    dedupeKey,
		StepID:       stepID,
		Mode:         ModeLower(ModePreview),
		Deduplicated: false,
		AlertID:      alertID,
		Notified:     false,
		FiredAt:      firedAt,
		Preview:      preview,
	}

	s.maybeDeliverChannels(ctx, resp, reason, SeverityMedium, alertChannels)
	return resp, nil
}

func (s *TriggerService) buildExistingResponse(ctx context.Context, existing *TriggerRecord, existingAlert *AlertRecord) (*TriggerResponse, error) {
	alertID := DeterministicAlertID(existing.Source, existing.DedupeKey)
	notified := false
	if existingAlert != nil {
		if existingAlert.AlertID != "" {
			alertID = existingAlert.AlertID
		}
		notified = existingAlert.NotifiedAt != nil
	}

	resp := &TriggerResponse{
		Source:       existing.Source,
		DedupeKey:    existing.DedupeKey,
		StepID:       existing.StepID,
		Mode:         ModeLower(existing.Mode),
		Deduplicated: true,
		AlertID:      alertID,
		Notified:     notified,
		FiredAt:      existing.FiredAt.UTC(),
	}

	switch strings.ToUpper(existing.Mode) {
	case ModeContain:
		if s.containment != nil && existing.IncidentID != "" {
			inc, err := s.containment.GetIncident(ctx, existing.IncidentID)
			if err != nil {
				return nil, err
			}
			// Resume containment if a prior coordinator crashed mid-containment (I8).
			if inc.Phase == store.IncidentPhaseFlagged || inc.Phase == store.IncidentPhaseContaining {
				inc, err = s.containment.ContainIncident(ctx, inc.IncidentID)
				if err != nil {
					return nil, err
				}
			}
			resp.Incident = inc
		}
	case ModePreview:
		if existingAlert != nil && len(existingAlert.Detail) > 0 {
			var dp alertDetailPayload
			if err := json.Unmarshal(existingAlert.Detail, &dp); err == nil && dp.Preview != nil {
				resp.Preview = dp.Preview
			}
		}
		if resp.Preview == nil && s.previewFn != nil {
			preview, err := s.previewFn(ctx, existing.StepID)
			if err != nil {
				return nil, err
			}
			resp.Preview = preview
		}
	}

	return resp, nil
}

func (s *TriggerService) maybeDeliverChannels(ctx context.Context, resp *TriggerResponse, reason, severity string, channels []string) {
	if s.notifier == nil || len(channels) == 0 || resp.Notified {
		return
	}
	payload := AlertPayloadFromTrigger(resp, reason, severity)
	if err := s.notifier.Notify(ctx, channels, payload); err == nil {
		if err := s.store.MarkAlertNotified(ctx, resp.AlertID, s.nowFn()); err == nil {
			resp.Notified = true
		}
	}
}

// SpannerTriggerStore implements TriggerStore against Cloud Spanner.
type SpannerTriggerStore struct {
	client *spanner.Client
}

// NewSpannerTriggerStore constructs a Spanner-backed TriggerStore.
func NewSpannerTriggerStore(client *spanner.Client) *SpannerTriggerStore {
	return &SpannerTriggerStore{client: client}
}

func (s *SpannerTriggerStore) FindStepByConversation(ctx context.Context, agentID, runID string, turnSeq int64) (string, error) {
	stmt := spanner.Statement{
		SQL: fmt.Sprintf(
			"SELECT StepId FROM %s@{FORCE_INDEX=`%s`} WHERE AgentId = @agentId AND RunId = @runId AND TurnSeq = @turnSeq LIMIT 1",
			store.TableAgentSteps,
			store.IndexAgentStepsByConversation,
		),
		Params: map[string]any{
			"agentId": agentID,
			"runId":   runID,
			"turnSeq": turnSeq,
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return "", fmt.Errorf("%w: no step for agent_id=%q run_id=%q turn_seq=%d", ErrStepNotFound, agentID, runID, turnSeq)
	}
	if err != nil {
		return "", fmt.Errorf("guard: lookup step by conversation: %w", err)
	}
	var stepID string
	if err := row.Columns(&stepID); err != nil {
		return "", fmt.Errorf("guard: scan step by conversation: %w", err)
	}
	return stepID, nil
}

func (s *SpannerTriggerStore) FindLastWriterStep(ctx context.Context, tableName, rowKey string) (string, error) {
	stmt := spanner.Statement{
		SQL: fmt.Sprintf(
			"SELECT StepId FROM %s@{FORCE_INDEX=`%s`} WHERE TableName = @tableName AND RowKey = @rowKey ORDER BY CommitTs DESC LIMIT 1",
			store.TableRowWrites,
			store.IndexRowWritesByRow,
		),
		Params: map[string]any{
			"tableName": tableName,
			"rowKey":    rowKey,
		},
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return "", fmt.Errorf("%w: no recorded writer for table=%q row_key=%q", ErrStepNotFound, tableName, rowKey)
	}
	if err != nil {
		return "", fmt.Errorf("guard: lookup last writer: %w", err)
	}
	var stepID string
	if err := row.Columns(&stepID); err != nil {
		return "", fmt.Errorf("guard: scan last writer: %w", err)
	}
	return stepID, nil
}

func (s *SpannerTriggerStore) GetTrigger(ctx context.Context, source, dedupeKey string) (*TriggerRecord, error) {
	row, err := s.client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		ctx,
		tableGuardTriggers,
		spanner.Key{source, dedupeKey},
		[]string{"Source", "DedupeKey", "StepId", "Mode", "IncidentId", "FiredAt"},
	)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, nil
		}
		return nil, fmt.Errorf("guard: read GuardTriggers: %w", err)
	}
	return scanTriggerRow(row)
}

func (s *SpannerTriggerStore) GetAlert(ctx context.Context, alertID string) (*AlertRecord, error) {
	row, err := s.client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		ctx,
		tableAlerts,
		spanner.Key{alertID},
		[]string{"AlertId", "Kind", "Severity", "TableName", "RowKey", "IncidentId", "StepId", "Source", "Detail", "NotifiedAt", "CreatedAt"},
	)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, nil
		}
		return nil, fmt.Errorf("guard: read Alerts: %w", err)
	}
	return scanAlertRow(row)
}

func (s *SpannerTriggerStore) RecordTriggerAndAlert(ctx context.Context, trig TriggerRecord, alert AlertRecord) (*TriggerRecord, *AlertRecord, bool, error) {
	var (
		existing      *TriggerRecord
		existingAlert *AlertRecord
		created       bool
	)

	commitTs, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		existing = nil
		existingAlert = nil
		created = false

		row, err := txn.ReadRow(
			ctx,
			tableGuardTriggers,
			spanner.Key{trig.Source, trig.DedupeKey},
			[]string{"Source", "DedupeKey", "StepId", "Mode", "IncidentId", "FiredAt"},
		)
		if err == nil {
			rec, scanErr := scanTriggerRow(row)
			if scanErr != nil {
				return scanErr
			}
			existing = rec
			aRow, aErr := txn.ReadRow(
				ctx,
				tableAlerts,
				spanner.Key{DeterministicAlertID(rec.Source, rec.DedupeKey)},
				[]string{"AlertId", "Kind", "Severity", "TableName", "RowKey", "IncidentId", "StepId", "Source", "Detail", "NotifiedAt", "CreatedAt"},
			)
			if aErr == nil {
				existingAlert, err = scanAlertRow(aRow)
				return err
			}
			if spanner.ErrCode(aErr) != codes.NotFound {
				return aErr
			}
			return nil
		}
		if spanner.ErrCode(err) != codes.NotFound {
			return err
		}

		var muts []*spanner.Mutation
		trigCols := map[string]any{
			"Source":    trig.Source,
			"DedupeKey": trig.DedupeKey,
			"StepId":    trig.StepID,
			"Mode":      trig.Mode,
			"FiredAt":   spanner.CommitTimestamp,
		}
		if trig.IncidentID != "" {
			trigCols["IncidentId"] = trig.IncidentID
		}
		muts = append(muts, spanner.InsertMap(tableGuardTriggers, trigCols))

		// Insert Alerts row idempotently (skip if deterministic AlertId already exists).
		_, aErr := txn.ReadRow(ctx, tableAlerts, spanner.Key{alert.AlertID}, []string{"AlertId"})
		if spanner.ErrCode(aErr) == codes.NotFound {
			alertCols := map[string]any{
				"AlertId":   alert.AlertID,
				"Kind":      alert.Kind,
				"Severity":  alert.Severity,
				"StepId":    alert.StepID,
				"Source":    alert.Source,
				"CreatedAt": spanner.CommitTimestamp,
			}
			if alert.TableName != "" {
				alertCols["TableName"] = alert.TableName
			}
			if alert.RowKey != "" {
				alertCols["RowKey"] = alert.RowKey
			}
			if alert.IncidentID != "" {
				alertCols["IncidentId"] = alert.IncidentID
			}
			if len(alert.Detail) > 0 {
				var detailVal any
				if err := json.Unmarshal(alert.Detail, &detailVal); err == nil {
					alertCols["Detail"] = spanner.NullJSON{Value: detailVal, Valid: true}
				}
			}
			muts = append(muts, spanner.InsertMap(tableAlerts, alertCols))
		} else if aErr != nil {
			return aErr
		}

		if err := txn.BufferWrite(muts); err != nil {
			return err
		}
		created = true
		return nil
	})
	if err != nil {
		return nil, nil, false, fmt.Errorf("guard: record trigger and alert: %w", err)
	}
	if created {
		trig.FiredAt = commitTs.UTC()
		return &trig, &alert, true, nil
	}
	return existing, existingAlert, false, nil
}

func (s *SpannerTriggerStore) MarkAlertNotified(ctx context.Context, alertID string, notifiedAt time.Time) error {
	if alertID == "" {
		return nil
	}
	ts := notifiedAt.UTC()
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.UpdateMap(tableAlerts, map[string]any{
				"AlertId":    alertID,
				"NotifiedAt": ts,
			}),
		})
	})
	if err != nil {
		return fmt.Errorf("guard: mark alert %s notified: %w", alertID, err)
	}
	return nil
}

func scanTriggerRow(row *spanner.Row) (*TriggerRecord, error) {
	var (
		rec        TriggerRecord
		incidentID spanner.NullString
	)
	if err := row.Columns(&rec.Source, &rec.DedupeKey, &rec.StepID, &rec.Mode, &incidentID, &rec.FiredAt); err != nil {
		return nil, fmt.Errorf("guard: scan GuardTriggers row: %w", err)
	}
	if incidentID.Valid {
		rec.IncidentID = incidentID.StringVal
	}
	rec.FiredAt = rec.FiredAt.UTC()
	return &rec, nil
}

func scanAlertRow(row *spanner.Row) (*AlertRecord, error) {
	var (
		rec        AlertRecord
		tableName  spanner.NullString
		rowKey     spanner.NullString
		incidentID spanner.NullString
		stepID     spanner.NullString
		source     spanner.NullString
		detail     spanner.NullJSON
		notifiedAt spanner.NullTime
	)
	if err := row.Columns(
		&rec.AlertID,
		&rec.Kind,
		&rec.Severity,
		&tableName,
		&rowKey,
		&incidentID,
		&stepID,
		&source,
		&detail,
		&notifiedAt,
		&rec.CreatedAt,
	); err != nil {
		return nil, fmt.Errorf("guard: scan Alerts row: %w", err)
	}
	if tableName.Valid {
		rec.TableName = tableName.StringVal
	}
	if rowKey.Valid {
		rec.RowKey = rowKey.StringVal
	}
	if incidentID.Valid {
		rec.IncidentID = incidentID.StringVal
	}
	if stepID.Valid {
		rec.StepID = stepID.StringVal
	}
	if source.Valid {
		rec.Source = source.StringVal
	}
	if detail.Valid {
		if raw, err := json.Marshal(detail.Value); err == nil {
			rec.Detail = raw
		}
	}
	if notifiedAt.Valid {
		t := notifiedAt.Time.UTC()
		rec.NotifiedAt = &t
	}
	rec.CreatedAt = rec.CreatedAt.UTC()
	return &rec, nil
}
