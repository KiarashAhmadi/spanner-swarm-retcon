//go:build integration

package guard_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/guard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func TestM7_4_I4_I6_I12_GuardRulesAndExternalTriggers_RealSpanner(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	coordSrv := httptest.NewServer(api.NewServer(client))
	defer coordSrv.Close()

	coordClient, err := guard.NewCoordinatorClient(coordSrv.URL, "", nil, coordSrv.Client())
	if err != nil {
		t.Fatalf("NewCoordinatorClient: %v", err)
	}

	var (
		webhookMu   sync.Mutex
		slackHits   []map[string]any
		pdHits      []map[string]any
		slackKeys   []string
		pdDedupKeys []string
	)
	slackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		webhookMu.Lock()
		slackHits = append(slackHits, body)
		slackKeys = append(slackKeys, r.Header.Get("Idempotency-Key"))
		webhookMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer slackSrv.Close()

	pdSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		webhookMu.Lock()
		pdHits = append(pdHits, body)
		if dk, ok := body["dedup_key"].(string); ok {
			pdDedupKeys = append(pdDedupKeys, dk)
		}
		webhookMu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer pdSrv.Close()

	notifier := guard.NewNotifier(map[string]guard.ChannelConfig{
		"slack-ops": {Type: guard.ChannelSlack, URL: slackSrv.URL},
		"pd-oncall": {Type: guard.ChannelPagerDuty, URL: pdSrv.URL, RoutingKey: "test-routing-key"},
	})

	ruleStore, err := guard.NewSpannerRuleStore(client)
	if err != nil {
		t.Fatalf("NewSpannerRuleStore: %v", err)
	}
	eval, err := guard.NewEvaluator(ruleStore, coordClient, guard.EvaluatorConfig{
		Notifier: notifier,
	})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}

	suffix := uuid.NewString()[:8]
	containRuleName := "rule-contain-" + suffix
	previewRuleName := "rule-preview-" + suffix
	t.Cleanup(func() {
		_, _ = client.ReadWriteTransaction(context.Background(), func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
			return txn.BufferWrite([]*spanner.Mutation{
				spanner.Delete("retcon.GuardRules", spanner.Key{containRuleName}),
				spanner.Delete("retcon.GuardRules", spanner.Key{previewRuleName}),
			})
		})
	})

	// -------------------------------------------------------------------------
	// Scenario A: Breaching SQL rule in CONTAIN mode contains the cone once
	// across repeated runs, cancels queued handoff (I4), leaves healthy step
	// untouched (I6), and sends exactly one Slack alert.
	// -------------------------------------------------------------------------
	poisonRun := "guard-contain-" + suffix
	poisonEntityID := "ent-contain-" + suffix
	poisonRK, _ := store.RowKey(poisonEntityID)
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "guard-agent",
		RunID:   poisonRun,
		TurnSeq: 1,
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			RowKey:    poisonRK,
			Op:        store.OpInsert,
			Columns: map[string]any{
				"EntityId": poisonEntityID,
				"Label":    "Suspicious",
				"AttrA":    "FLAG_ME",
			},
		}},
	})
	handoffID := uuid.NewString()
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "guard-agent",
		RunID:      poisonRun,
		TurnSeq:    2,
		PrevStepID: s0.StepID,
		SnapshotTs: s0.CommitTs,
		Handoffs: []testdb.HandoffSpec{{
			HandoffID: handoffID,
			ToAgent:   "guard-downstream",
			Payload:   map[string]any{"amount": 500},
		}},
	})
	healthyStep := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "healthy-agent",
		RunID:   "guard-healthy-" + suffix,
		TurnSeq: 1,
	})

	// -------------------------------------------------------------------------
	// Scenario B: Breaching SQL rule in PREVIEW mode writes one alert and zero
	// quarantine (I12).
	// -------------------------------------------------------------------------
	previewRun := "guard-preview-" + suffix
	previewEntityID := "ent-preview-" + suffix
	previewRK, _ := store.RowKey(previewEntityID)
	p0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "preview-agent",
		RunID:   previewRun,
		TurnSeq: 1,
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			RowKey:    previewRK,
			Op:        store.OpInsert,
			Columns: map[string]any{
				"EntityId": previewEntityID,
				"Label":    "PreviewTarget",
				"AttrA":    "WATCH_ME",
			},
		}},
	})
	p1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "preview-agent",
		RunID:      previewRun,
		TurnSeq:    2,
		PrevStepID: p0.StepID,
		SnapshotTs: p0.CommitTs,
	})

	// Insert both GuardRules with IntervalSeconds=0 so repeated RunOnce calls evaluate them immediately.
	_, err = client.ReadWriteTransaction(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.InsertMap("retcon.GuardRules", map[string]any{
				"RuleName":        containRuleName,
				"Query":           fmt.Sprintf("SELECT RetconStepId AS StepId, 'entity flagged' AS Reason FROM Entities WHERE EntityId = '%s'", poisonEntityID),
				"IntervalSeconds": int64(0),
				"Mode":            guard.ModeContain,
				"AlertChannels":   []string{"slack-ops"},
				"Enabled":         true,
			}),
			spanner.InsertMap("retcon.GuardRules", map[string]any{
				"RuleName":        previewRuleName,
				"Query":           fmt.Sprintf("SELECT RetconStepId AS StepId, 'entity watched' AS Reason FROM Entities WHERE EntityId = '%s'", previewEntityID),
				"IntervalSeconds": int64(0),
				"Mode":            guard.ModePreview,
				"AlertChannels":   []string{"pd-oncall"},
				"Enabled":         true,
			}),
		})
	})
	if err != nil {
		t.Fatalf("insert GuardRules: %v", err)
	}

	// Run 1: both rules fire.
	sum1, err := eval.RunOnce(ctx)
	if err != nil {
		t.Fatalf("eval.RunOnce #1: %v", err)
	}
	if sum1.TriggersFired < 2 || sum1.AlertsSent < 2 {
		t.Fatalf("expected at least 2 fired triggers and 2 alerts on run 1, got %+v", sum1)
	}

	// Run 2 (repeated run): both rules deduplicate, zero new alerts, zero duplicate incidents.
	sum2, err := eval.RunOnce(ctx)
	if err != nil {
		t.Fatalf("eval.RunOnce #2: %v", err)
	}
	if sum2.TriggersDeduplicated < 2 || sum2.TriggersFired != 0 || sum2.AlertsSent != 0 {
		t.Fatalf("expected deduplicated run 2 with 0 new triggers/alerts, got %+v", sum2)
	}

	// Verify Scenario A containment state (I4, I6).
	if got := readStepStatus(t, client, s0.StepID); got != store.StepStatusQuarantined {
		t.Fatalf("s0 status = %q, want QUARANTINED", got)
	}
	if got := readStepStatus(t, client, s1.StepID); got != store.StepStatusQuarantined {
		t.Fatalf("s1 status = %q, want QUARANTINED", got)
	}
	if got := readStepStatus(t, client, healthyStep.StepID); got != store.StepStatusClean {
		t.Fatalf("healthyStep status = %q, want CLEAN (I6)", got)
	}
	if got := readHandoffStatus(t, client, handoffID); got != store.HandoffStatusCancelled {
		t.Fatalf("handoff %s status = %q, want CANCELLED (I4)", handoffID, got)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM "+store.QueueHandoff+" WHERE HandoffId = @id", map[string]any{"id": handoffID}); cnt != 0 {
		t.Fatalf("handoff %s still present in %s (count=%d), want 0 (I4)", handoffID, store.QueueHandoff, cnt)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM retcon.Incidents WHERE FlaggedStepId = @s", map[string]any{"s": s0.StepID}); cnt != 1 {
		t.Fatalf("incident count for s0 = %d, want 1", cnt)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM retcon.GuardTriggers WHERE Source = @src", map[string]any{"src": containRuleName}); cnt != 1 {
		t.Fatalf("GuardTriggers count for %s = %d, want 1", containRuleName, cnt)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM retcon.Alerts WHERE Source = @src AND Kind = 'GUARD_BREACH' AND NotifiedAt IS NOT NULL", map[string]any{"src": containRuleName}); cnt != 1 {
		t.Fatalf("notified Alerts count for %s = %d, want 1", containRuleName, cnt)
	}

	// Verify Scenario B preview state (I12: zero quarantine, zero incidents, 1 alert).
	if got := readStepStatus(t, client, p0.StepID); got != store.StepStatusClean {
		t.Fatalf("p0 status = %q, want CLEAN (I12)", got)
	}
	if got := readStepStatus(t, client, p1.StepID); got != store.StepStatusClean {
		t.Fatalf("p1 status = %q, want CLEAN (I12)", got)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM retcon.Incidents WHERE FlaggedStepId = @s", map[string]any{"s": p0.StepID}); cnt != 0 {
		t.Fatalf("preview mode created %d incidents, want 0 (I12)", cnt)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM retcon.QuarantinedRows WHERE TableName = 'Entities' AND RowKey = @rk", map[string]any{"rk": previewRK}); cnt != 0 {
		t.Fatalf("preview mode created %d QuarantinedRows, want 0 (I12)", cnt)
	}
	if cnt := countRows(t, client, "SELECT COUNT(*) FROM retcon.Alerts WHERE Source = @src AND Kind = 'GUARD_BREACH' AND IncidentId IS NULL AND NotifiedAt IS NOT NULL", map[string]any{"src": previewRuleName}); cnt != 1 {
		t.Fatalf("preview Alerts count for %s = %d, want 1", previewRuleName, cnt)
	}

	// Verify exact single webhook delivery per channel across both runs.
	webhookMu.Lock()
	gotSlack, gotPD := len(slackHits), len(pdHits)
	wantSlackKey := guard.DeterministicAlertID(containRuleName, s0.StepID)
	wantPDKey := guard.DeterministicAlertID(previewRuleName, p0.StepID)
	gotSlackKey, gotPDKey := "", ""
	if len(slackKeys) > 0 {
		gotSlackKey = slackKeys[0]
	}
	if len(pdDedupKeys) > 0 {
		gotPDKey = pdDedupKeys[0]
	}
	webhookMu.Unlock()
	if gotSlack != 1 || gotSlackKey != wantSlackKey {
		t.Fatalf("Slack deliveries = %d (key=%q), want 1 (key=%q)", gotSlack, gotSlackKey, wantSlackKey)
	}
	if gotPD != 1 || gotPDKey != wantPDKey {
		t.Fatalf("PagerDuty deliveries = %d (key=%q), want 1 (key=%q)", gotPD, gotPDKey, wantPDKey)
	}

	// -------------------------------------------------------------------------
	// Scenario C: External triggers via {agent_id, run_id, turn_seq} and
	// {table, row_key} locators, verifying duplicate external events return
	// the exact first result idempotently.
	// -------------------------------------------------------------------------
	convRun := "ext-conv-" + suffix
	turnSeq := int64(7)
	eConv := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "ext-agent-" + suffix,
		RunID:   convRun,
		TurnSeq: turnSeq,
	})

	convReq := guard.TriggerRequest{
		Source:    "model-armor-" + suffix,
		Mode:      "preview",
		AgentID:   "ext-agent-" + suffix,
		RunID:     convRun,
		TurnSeq:   &turnSeq,
		Reason:    "jailbreak verdict",
		DedupeKey: "ma-verdict-" + suffix,
	}
	convResp1, err := coordClient.Trigger(ctx, convReq)
	if err != nil {
		t.Fatalf("external conversation trigger #1: %v", err)
	}
	if convResp1.Deduplicated || convResp1.StepID != eConv.StepID || convResp1.Preview == nil || convResp1.Incident != nil {
		t.Fatalf("unexpected convResp1: %+v", convResp1)
	}
	convResp2, err := coordClient.Trigger(ctx, convReq)
	if err != nil {
		t.Fatalf("external conversation trigger #2: %v", err)
	}
	if !convResp2.Deduplicated || convResp2.AlertID != convResp1.AlertID || convResp2.StepID != convResp1.StepID || !convResp2.FiredAt.Equal(convResp1.FiredAt) || convResp2.Preview == nil {
		t.Fatalf("duplicate conversation trigger mismatch: first=%+v second=%+v", convResp1, convResp2)
	}
	if got := readStepStatus(t, client, eConv.StepID); got != store.StepStatusClean {
		t.Fatalf("eConv status = %q, want CLEAN (I12)", got)
	}

	// Row locator external trigger (contain mode + repeat).
	extEntityID := "ent-fraud-" + suffix
	extRK, _ := store.RowKey(extEntityID)
	eRow := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "fraud-agent-" + suffix,
		RunID:   "ext-row-" + suffix,
		TurnSeq: 1,
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			RowKey:    extRK,
			Op:        store.OpInsert,
			Columns: map[string]any{
				"EntityId": extEntityID,
				"Label":    "FraudRow",
				"AttrA":    "OPEN",
			},
		}},
	})

	rowReq := guard.TriggerRequest{
		Source:    "fraud-detector-" + suffix,
		Mode:      "contain",
		Table:     "Entities",
		RowKey:    extRK,
		Reason:    "fraud score 0.99",
		DedupeKey: "fraud-case-" + suffix,
	}
	rowResp1, err := coordClient.Trigger(ctx, rowReq)
	if err != nil {
		t.Fatalf("external row trigger #1: %v", err)
	}
	if rowResp1.Deduplicated || rowResp1.StepID != eRow.StepID || rowResp1.Incident == nil || rowResp1.Incident.Phase != store.IncidentPhaseContained {
		t.Fatalf("unexpected rowResp1: %+v", rowResp1)
	}
	rowResp2, err := coordClient.Trigger(ctx, rowReq)
	if err != nil {
		t.Fatalf("external row trigger #2: %v", err)
	}
	if !rowResp2.Deduplicated || rowResp2.AlertID != rowResp1.AlertID || rowResp2.Incident == nil || rowResp2.Incident.IncidentID != rowResp1.Incident.IncidentID || !rowResp2.FiredAt.Equal(rowResp1.FiredAt) {
		t.Fatalf("duplicate row trigger mismatch: first=%+v second=%+v", rowResp1, rowResp2)
	}
	if got := readStepStatus(t, client, eRow.StepID); got != store.StepStatusQuarantined {
		t.Fatalf("eRow status = %q, want QUARANTINED", got)
	}

	// Verify LastRunAt was updated on both GuardRules.
	rules, err := ruleStore.ListEnabledRules(ctx)
	if err != nil {
		t.Fatalf("ListEnabledRules: %v", err)
	}
	foundContainRunAt, foundPreviewRunAt := false, false
	for _, r := range rules {
		if r.RuleName == containRuleName && r.LastRunAt != nil && time.Since(*r.LastRunAt) < time.Minute {
			foundContainRunAt = true
		}
		if r.RuleName == previewRuleName && r.LastRunAt != nil && time.Since(*r.LastRunAt) < time.Minute {
			foundPreviewRunAt = true
		}
	}
	if !foundContainRunAt || !foundPreviewRunAt {
		t.Fatalf("expected LastRunAt updated for both rules (contain=%v preview=%v)", foundContainRunAt, foundPreviewRunAt)
	}
}

func readStepStatus(t *testing.T, client *spanner.Client, stepID string) string {
	t.Helper()
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		context.Background(),
		store.TableAgentSteps,
		spanner.Key{stepID},
		[]string{"Status"},
	)
	if err != nil {
		t.Fatalf("read step %s status: %v", stepID, err)
	}
	var status string
	if err := row.Columns(&status); err != nil {
		t.Fatalf("scan step %s status: %v", stepID, err)
	}
	return status
}

func readHandoffStatus(t *testing.T, client *spanner.Client, handoffID string) string {
	t.Helper()
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		context.Background(),
		store.TableHandoffs,
		spanner.Key{handoffID},
		[]string{"Status"},
	)
	if err != nil {
		t.Fatalf("read handoff %s status: %v", handoffID, err)
	}
	var status string
	if err := row.Columns(&status); err != nil {
		t.Fatalf("scan handoff %s status: %v", handoffID, err)
	}
	return status
}

func countRows(t *testing.T, client *spanner.Client, sql string, params map[string]any) int64 {
	t.Helper()
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(
		context.Background(),
		spanner.Statement{SQL: sql, Params: params},
	)
	defer iter.Stop()
	row, err := iter.Next()
	if err == iterator.Done {
		return 0
	}
	if err != nil {
		t.Fatalf("countRows (%s): %v", sql, err)
	}
	var cnt int64
	if err := row.Columns(&cnt); err != nil {
		t.Fatalf("scan countRows: %v", err)
	}
	return cnt
}
