package guard

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/auth"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

type fakeTriggerStore struct {
	mu           sync.Mutex
	byConv       map[string]string
	byRow        map[string]string
	triggers     map[string]*TriggerRecord
	alerts       map[string]*AlertRecord
	notifiedCall int
}

func newFakeTriggerStore() *fakeTriggerStore {
	return &fakeTriggerStore{
		byConv:   make(map[string]string),
		byRow:    make(map[string]string),
		triggers: make(map[string]*TriggerRecord),
		alerts:   make(map[string]*AlertRecord),
	}
}

func (f *fakeTriggerStore) FindStepByConversation(_ context.Context, agentID, runID string, turnSeq int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := agentID + "|" + runID + "|" + string(rune('0'+turnSeq))
	if id, ok := f.byConv[key]; ok {
		return id, nil
	}
	return "", ErrStepNotFound
}

func (f *fakeTriggerStore) FindLastWriterStep(_ context.Context, tableName, rowKey string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if id, ok := f.byRow[tableName+"|"+rowKey]; ok {
		return id, nil
	}
	return "", ErrStepNotFound
}

func (f *fakeTriggerStore) GetTrigger(_ context.Context, source, dedupeKey string) (*TriggerRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.triggers[source+"\x00"+dedupeKey]
	if !ok {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func (f *fakeTriggerStore) GetAlert(_ context.Context, alertID string) (*AlertRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.alerts[alertID]
	if !ok {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func (f *fakeTriggerStore) RecordTriggerAndAlert(_ context.Context, trig TriggerRecord, alert AlertRecord) (*TriggerRecord, *AlertRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := trig.Source + "\x00" + trig.DedupeKey
	if ex, ok := f.triggers[k]; ok {
		cp := *ex
		var aCopy *AlertRecord
		if a, ok := f.alerts[DeterministicAlertID(ex.Source, ex.DedupeKey)]; ok {
			ac := *a
			aCopy = &ac
		}
		return &cp, aCopy, false, nil
	}
	now := time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC)
	trig.FiredAt = now
	alert.CreatedAt = now
	tCopy := trig
	aCopy := alert
	f.triggers[k] = &tCopy
	f.alerts[alert.AlertID] = &aCopy
	return &trig, &alert, true, nil
}

func (f *fakeTriggerStore) MarkAlertNotified(_ context.Context, alertID string, notifiedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notifiedCall++
	if a, ok := f.alerts[alertID]; ok {
		t := notifiedAt.UTC()
		a.NotifiedAt = &t
	}
	return nil
}

type fakeContainmentRunner struct {
	mu        sync.Mutex
	flagCalls int
	incidents map[string]*contain.Incident
	byStep    map[string]string
}

func newFakeContainmentRunner() *fakeContainmentRunner {
	return &fakeContainmentRunner{
		incidents: make(map[string]*contain.Incident),
		byStep:    make(map[string]string),
	}
}

func (f *fakeContainmentRunner) FlagAndContain(_ context.Context, req contain.FlagRequest) (*contain.Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.flagCalls++
	if req.StepID == "missing-step" {
		return nil, contain.ErrStepNotFound
	}
	if id, ok := f.byStep[req.StepID]; ok {
		return f.incidents[id], nil
	}
	now := time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC)
	inc := &contain.Incident{
		IncidentID:    "inc-" + req.StepID,
		FlaggedStepID: req.StepID,
		Reason:        req.Reason,
		FlaggedBy:     req.FlaggedBy,
		Phase:         store.IncidentPhaseContained,
		Steps:         3,
		Sweeps:        2,
		CreatedAt:     now,
		ContainedAt:   &now,
	}
	f.incidents[inc.IncidentID] = inc
	f.byStep[req.StepID] = inc.IncidentID
	return inc, nil
}

func (f *fakeContainmentRunner) ContainIncident(_ context.Context, incidentID string) (*contain.Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, contain.ErrIncidentNotFound
	}
	inc.Phase = store.IncidentPhaseContained
	return inc, nil
}

func (f *fakeContainmentRunner) GetIncident(_ context.Context, incidentID string) (*contain.Incident, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	inc, ok := f.incidents[incidentID]
	if !ok {
		return nil, contain.ErrIncidentNotFound
	}
	return inc, nil
}

func TestM7_4_I4_I6_I12_TriggerService_LocatorsModesAndIdempotency(t *testing.T) {
	st := newFakeTriggerStore()
	st.byConv["agent-a|run-1|0"] = "step-conv-0"
	st.byRow[`Orders|["o1"]`] = "step-row-1"

	cont := newFakeContainmentRunner()
	previewCalls := 0
	previewFn := func(_ context.Context, stepID string) (*resolve.PreviewResult, error) {
		previewCalls++
		return &resolve.PreviewResult{
			StepID: stepID,
			Steps:  []string{stepID, stepID + "-child"},
			Summary: resolve.PlanSummary{
				RowsToRestore:   1,
				ActionsToCancel: 1,
			},
		}, nil
	}

	svc := NewTriggerServiceWithStore(st, cont, previewFn)
	ctx := context.Background()

	// 1. Direct step_id in contain mode + repeat deduplication.
	resp1, err := svc.Trigger(ctx, TriggerRequest{
		Source:    "refund-velocity",
		Mode:      "contain",
		StepID:    "step-1",
		Reason:    "too many refunds",
		DedupeKey: "dk-1",
	})
	if err != nil {
		t.Fatalf("contain trigger failed: %v", err)
	}
	if resp1.Deduplicated || resp1.Mode != "contain" || resp1.StepID != "step-1" {
		t.Fatalf("unexpected resp1: %+v", resp1)
	}
	if resp1.Incident == nil || resp1.Incident.IncidentID != "inc-step-1" || resp1.Incident.FlaggedBy != "guard:refund-velocity" {
		t.Fatalf("unexpected incident in resp1: %+v", resp1.Incident)
	}
	if resp1.AlertID != DeterministicAlertID("refund-velocity", "dk-1") {
		t.Fatalf("alert_id = %q, want deterministic hash", resp1.AlertID)
	}

	// Duplicate returns identical incident without calling FlagAndContain again.
	resp1Dup, err := svc.Trigger(ctx, TriggerRequest{
		Source:    "refund-velocity",
		Mode:      "contain",
		StepID:    "step-1",
		DedupeKey: "dk-1",
	})
	if err != nil {
		t.Fatalf("duplicate contain trigger failed: %v", err)
	}
	if !resp1Dup.Deduplicated || resp1Dup.Incident == nil || resp1Dup.Incident.IncidentID != resp1.Incident.IncidentID {
		t.Fatalf("expected deduplicated contain response, got %+v", resp1Dup)
	}
	if cont.flagCalls != 1 {
		t.Fatalf("flagCalls = %d, want 1", cont.flagCalls)
	}

	// 2. Conversation locator with turn_seq = 0 in preview mode (I12: no containment).
	zero := int64(0)
	resp2, err := svc.Trigger(ctx, TriggerRequest{
		Source:  "model-armor",
		Mode:    "preview",
		AgentID: "agent-a",
		RunID:   "run-1",
		TurnSeq: &zero,
		Reason:  "prompt injection",
	})
	if err != nil {
		t.Fatalf("conversation preview trigger failed: %v", err)
	}
	if resp2.Deduplicated || resp2.StepID != "step-conv-0" || resp2.DedupeKey != "step-conv-0" {
		t.Fatalf("unexpected resp2: %+v", resp2)
	}
	if resp2.Incident != nil || resp2.Preview == nil || resp2.Preview.Summary.RowsToRestore != 1 {
		t.Fatalf("expected preview without incident (I12), got %+v", resp2)
	}
	if cont.flagCalls != 1 {
		t.Fatalf("preview mode must not invoke containment (I12), flagCalls = %d", cont.flagCalls)
	}

	// Repeat preview returns stored preview without recomputing.
	resp2Dup, err := svc.Trigger(ctx, TriggerRequest{
		Source:  "model-armor",
		Mode:    "preview",
		AgentID: "agent-a",
		RunID:   "run-1",
		TurnSeq: &zero,
	})
	if err != nil {
		t.Fatalf("duplicate preview failed: %v", err)
	}
	if !resp2Dup.Deduplicated || resp2Dup.Preview == nil || resp2Dup.Preview.StepID != "step-conv-0" {
		t.Fatalf("expected stored preview on duplicate, got %+v", resp2Dup)
	}
	if previewCalls != 1 {
		t.Fatalf("previewCalls = %d, want 1", previewCalls)
	}

	// 3. Row locator {table, row_key} in contain mode.
	resp3, err := svc.Trigger(ctx, TriggerRequest{
		Source: "fraud-detector",
		Mode:   "CONTAIN",
		Table:  "Orders",
		RowKey: `["o1"]`,
	})
	if err != nil {
		t.Fatalf("row locator trigger failed: %v", err)
	}
	if resp3.StepID != "step-row-1" || resp3.Incident == nil || resp3.Incident.IncidentID != "inc-step-row-1" {
		t.Fatalf("unexpected resp3: %+v", resp3)
	}
	if a := st.alerts[resp3.AlertID]; a == nil || a.TableName != "Orders" || a.RowKey != `["o1"]` {
		t.Fatalf("expected TableName/RowKey recorded on alert, got %+v", a)
	}

	// 4. Validation errors.
	badCases := []struct {
		name string
		req  TriggerRequest
		want error
	}{
		{"missing source", TriggerRequest{Mode: "contain", StepID: "s1"}, ErrInvalidInput},
		{"bad mode", TriggerRequest{Source: "s", Mode: "undo", StepID: "s1"}, ErrInvalidInput},
		{"no locator", TriggerRequest{Source: "s", Mode: "contain"}, ErrInvalidInput},
		{"ambiguous locators", TriggerRequest{Source: "s", Mode: "contain", StepID: "s1", Table: "Orders", RowKey: `["o1"]`}, ErrInvalidInput},
		{"partial conversation", TriggerRequest{Source: "s", Mode: "contain", AgentID: "a1", RunID: "r1"}, ErrInvalidInput},
		{"partial row", TriggerRequest{Source: "s", Mode: "contain", Table: "Orders"}, ErrInvalidInput},
		{"invalid table name", TriggerRequest{Source: "s", Mode: "contain", Table: "Orders; DROP TABLE", RowKey: `["o1"]`}, ErrInvalidInput},
		{"missing step", TriggerRequest{Source: "s", Mode: "contain", StepID: "missing-step"}, ErrStepNotFound},
		{"missing row writer", TriggerRequest{Source: "s", Mode: "contain", Table: "Orders", RowKey: `["nope"]`}, ErrStepNotFound},
	}
	for _, tc := range badCases {
		_, err := svc.Trigger(ctx, tc.req)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
}

type staticAuthToken string

func (s staticAuthToken) Token(context.Context) (*auth.Token, error) {
	return &auth.Token{Value: string(s)}, nil
}

func TestM7_4_Notifier_SlackPagerDutyWebhookAndSecretManager(t *testing.T) {
	var (
		mu          sync.Mutex
		slackBody   map[string]any
		slackHeader string
		pdBody      map[string]any
		whAttempts  atomic.Int32
		whKeys      []string
	)

	slackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		slackHeader = r.Header.Get("Idempotency-Key")
		_ = json.NewDecoder(r.Body).Decode(&slackBody)
		w.WriteHeader(http.StatusOK)
	}))
	defer slackSrv.Close()

	pdSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.NewDecoder(r.Body).Decode(&pdBody)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer pdSrv.Close()

	// Generic webhook fails once with 503 then succeeds (verifying at-least-once retry with stable dedupe key).
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		whKeys = append(whKeys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		if whAttempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	// Mock Google Secret Manager REST API.
	var smCalls atomic.Int32
	smSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		smCalls.Add(1)
		if got := r.Header.Get("Authorization"); got != "Bearer fake-adc-token" {
			http.Error(w, "missing auth", http.StatusUnauthorized)
			return
		}
		secretVal := "pd-routing-key-secret"
		if r.URL.Path == "/v1/projects/p1/secrets/slack-hook/versions/latest:access" {
			secretVal = slackSrv.URL
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"name": r.URL.Path,
			"payload": map[string]string{
				"data": base64.StdEncoding.EncodeToString([]byte(secretVal)),
			},
		})
	}))
	defer smSrv.Close()

	smResolver := newGoogleSecretResolverWithDeps(smSrv.URL, smSrv.Client(), staticAuthToken("fake-adc-token"))

	env := map[string]string{
		"RETCON_ALERT_CHANNEL_SLACK_OPS": "slack:projects/p1/secrets/slack-hook",
		"RETCON_ALERT_CHANNEL_PD_ONCALL": "pagerduty:projects/p1/secrets/pd-key/versions/1",
		"RETCON_ALERT_CHANNEL_SIEM":      "webhook:" + whSrv.URL,
		"RETCON_PAGERDUTY_EVENTS_URL":    pdSrv.URL,
	}
	notifier, err := NewNotifierFromEnv(func(k string) string { return env[k] }, WithSecretResolver(smResolver))
	if err != nil {
		t.Fatalf("NewNotifierFromEnv: %v", err)
	}
	notifier.retryBaseInterval = 5 * time.Millisecond

	payload := AlertPayload{
		AlertID:    "alert-hash-123",
		DedupeKey:  "alert-hash-123",
		Kind:       AlertKindGuardBreach,
		Severity:   SeverityHigh,
		Source:     "refund-velocity",
		Mode:       "contain",
		StepID:     "step-42",
		IncidentID: "inc-42",
		Reason:     "velocity exceeded",
		FiredAt:    time.Date(2026, 12, 27, 2, 30, 0, 0, time.UTC),
	}

	if err := notifier.Notify(context.Background(), []string{"slack-ops", "pd-oncall", "siem"}, payload); err != nil {
		t.Fatalf("Notify failed: %v", err)
	}

	if slackHeader != "alert-hash-123" || slackBody["retcon_dedupe_key"] != "alert-hash-123" {
		t.Fatalf("unexpected Slack delivery: header=%q body=%v", slackHeader, slackBody)
	}
	if pdBody["routing_key"] != "pd-routing-key-secret" || pdBody["event_action"] != "trigger" || pdBody["dedup_key"] != "alert-hash-123" {
		t.Fatalf("unexpected PagerDuty delivery: %v", pdBody)
	}
	pdPayload, _ := pdBody["payload"].(map[string]any)
	if pdPayload["severity"] != "error" {
		t.Fatalf("PagerDuty severity = %v, want error for HIGH", pdPayload["severity"])
	}
	if whAttempts.Load() != 2 || len(whKeys) != 2 || whKeys[0] != "alert-hash-123" || whKeys[1] != "alert-hash-123" {
		t.Fatalf("expected 2 webhook attempts with stable dedupe key, got attempts=%d keys=%v", whAttempts.Load(), whKeys)
	}

	// Second notify hits Secret Manager cache (smCalls stays 2).
	if err := notifier.Notify(context.Background(), []string{"slack-ops", "pd-oncall"}, payload); err != nil {
		t.Fatalf("second Notify failed: %v", err)
	}
	if smCalls.Load() != 2 {
		t.Fatalf("expected Secret Manager cache hit (2 total calls), got %d", smCalls.Load())
	}
}

type fakeRuleStore struct {
	rules       []Rule
	matches     map[string][]RuleMatch
	lastRun     map[string]time.Time
	notifiedIDs []string
	queryCalls  int
}

func (f *fakeRuleStore) ListEnabledRules(_ context.Context) ([]Rule, error) {
	return f.rules, nil
}

func (f *fakeRuleStore) QueryRuleSteps(_ context.Context, query string) ([]RuleMatch, error) {
	f.queryCalls++
	return f.matches[query], nil
}

func (f *fakeRuleStore) UpdateRuleLastRunAt(_ context.Context, ruleName string, runAt time.Time) error {
	if f.lastRun == nil {
		f.lastRun = make(map[string]time.Time)
	}
	f.lastRun[ruleName] = runAt
	return nil
}

func (f *fakeRuleStore) MarkAlertNotified(_ context.Context, alertID string, _ time.Time) error {
	f.notifiedIDs = append(f.notifiedIDs, alertID)
	return nil
}

type fakeTriggerClient struct {
	calls []TriggerRequest
	resp  func(TriggerRequest) (*TriggerResponse, error)
}

func (f *fakeTriggerClient) Trigger(_ context.Context, req TriggerRequest) (*TriggerResponse, error) {
	f.calls = append(f.calls, req)
	return f.resp(req)
}

func TestM7_4_Evaluator_ScheduleDueAndAtLeastOnceAlert(t *testing.T) {
	now := time.Date(2026, 12, 27, 3, 0, 0, 0, time.UTC)
	recent := now.Add(-10 * time.Second)

	var webhookHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		webhookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	rs := &fakeRuleStore{
		rules: []Rule{
			{
				RuleName:        "due-rule",
				Query:           "SELECT StepId FROM due",
				IntervalSeconds: 60,
				Mode:            ModeContain,
				AlertChannels:   []string{"ops"},
				Enabled:         true,
			},
			{
				RuleName:        "not-due-rule",
				Query:           "SELECT StepId FROM not_due",
				IntervalSeconds: 60,
				Mode:            ModePreview,
				Enabled:         true,
				LastRunAt:       &recent,
			},
		},
		matches: map[string][]RuleMatch{
			"SELECT StepId FROM due": {{StepID: "s1", Reason: "breach"}},
		},
	}

	alreadyNotified := false
	tc := &fakeTriggerClient{
		resp: func(req TriggerRequest) (*TriggerResponse, error) {
			return &TriggerResponse{
				Source:       req.Source,
				DedupeKey:    req.StepID,
				StepID:       req.StepID,
				Mode:         req.Mode,
				Deduplicated: alreadyNotified,
				AlertID:      DeterministicAlertID(req.Source, req.StepID),
				Notified:     alreadyNotified,
				FiredAt:      now,
			}, nil
		},
	}

	notifier := NewNotifier(map[string]ChannelConfig{
		"ops": {Type: ChannelWebhook, URL: srv.URL},
	})

	eval, err := NewEvaluator(rs, tc, EvaluatorConfig{
		Notifier: notifier,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}

	// Pass 1: due-rule runs, fires trigger, delivers 1 alert, marks NotifiedAt.
	sum, err := eval.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce pass 1: %v", err)
	}
	if sum.RulesChecked != 2 || sum.RulesEvaluated != 1 || sum.RulesSkippedNotDue != 1 || sum.TriggersFired != 1 || sum.AlertsSent != 1 {
		t.Fatalf("unexpected pass 1 summary: %+v", sum)
	}
	if webhookHits.Load() != 1 || len(rs.notifiedIDs) != 1 {
		t.Fatalf("expected 1 webhook delivery and 1 MarkAlertNotified call, got hits=%d marked=%d", webhookHits.Load(), len(rs.notifiedIDs))
	}

	// Pass 2 (after due): trigger is deduplicated & already notified -> 0 additional webhook hits.
	alreadyNotified = true
	rs.rules[0].LastRunAt = nil
	sum2, err := eval.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce pass 2: %v", err)
	}
	if sum2.TriggersDeduplicated != 1 || sum2.AlertsSent != 0 || webhookHits.Load() != 1 {
		t.Fatalf("expected zero duplicate webhook alerts, summary=%+v hits=%d", sum2, webhookHits.Load())
	}
}

func TestM7_4_CoordinatorClient_RoutingAndOIDC(t *testing.T) {
	var gotPath, gotAuth string
	var gotReq TriggerRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		_ = json.NewEncoder(w).Encode(TriggerResponse{
			Source:    gotReq.Source,
			DedupeKey: gotReq.StepID,
			StepID:    gotReq.StepID,
			Mode:      gotReq.Mode,
			AlertID:   "a1",
		})
	}))
	defer srv.Close()

	// Default database path.
	c1, err := NewCoordinatorClient(srv.URL, "", nil, srv.Client())
	if err != nil {
		t.Fatalf("NewCoordinatorClient c1: %v", err)
	}
	if _, err := c1.Trigger(context.Background(), TriggerRequest{Source: "r1", Mode: "contain", StepID: "s1"}); err != nil {
		t.Fatalf("c1.Trigger: %v", err)
	}
	if gotPath != "/v1/triggers" || gotAuth != "" {
		t.Fatalf("c1 got path=%q auth=%q, want /v1/triggers and empty auth", gotPath, gotAuth)
	}

	// Named database path with OIDC token.
	c2, err := NewCoordinatorClient(srv.URL, "banking-ledger", TokenProviderFunc(func(context.Context) (string, error) {
		return "oidc-jwt-123", nil
	}), srv.Client())
	if err != nil {
		t.Fatalf("NewCoordinatorClient c2: %v", err)
	}
	if _, err := c2.Trigger(context.Background(), TriggerRequest{Source: "r2", Mode: "preview", StepID: "s2"}); err != nil {
		t.Fatalf("c2.Trigger: %v", err)
	}
	if gotPath != "/v1/db/banking-ledger/triggers" || gotAuth != "Bearer oidc-jwt-123" {
		t.Fatalf("c2 got path=%q auth=%q", gotPath, gotAuth)
	}
}
