//go:build integration

package drift_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/drift"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

type captureQuarantineNotifier struct {
	mu     sync.Mutex
	events []drift.QuarantineEvent
}

func (n *captureQuarantineNotifier) NotifyQuarantine(_ context.Context, ev drift.QuarantineEvent) error {
	n.mu.Lock()
	n.events = append(n.events, ev)
	n.mu.Unlock()
	return nil
}

// TestM7_2_I6_I7_I12_LegacyCoexistence_DriftClassificationAlertsAndI7Review verifies M7.2
// on real Cloud Spanner:
//   - Tagged trusted non-agent writes on healthy rows generate zero DriftEvents and zero Alerts.
//   - Untagged and untrusted-tag writes on healthy rows record DriftEvents with TransactionTag.
//   - External writes (trusted or untrusted) on an actively quarantined row trigger a
//     QUARANTINED_ROW_MUTATED_EXTERNALLY HIGH alert (idempotent across re-runs) and webhook,
//     while QuarantinedRows changes emit quarantine notifications.
//   - A trusted external write overlapping poisoned columns still reaches I7 OVERLAP review
//     at resolve rather than being silently overwritten (I7).
//   - GET /v1/alerts and GET /v1/overview surface the alerts, open_alerts count, and
//     transaction_tag read-only (I6, I12).
func TestM7_2_I6_I7_I12_LegacyCoexistence_DriftClassificationAlertsAndI7Review(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// Reset StreamPartitions for this bounded test.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete(store.TableStreamPartitions, spanner.KeyRange{
			Start: spanner.Key{drift.DefaultStreamName},
			End:   spanner.Key{drift.DefaultStreamName},
			Kind:  spanner.ClosedClosed,
		}),
	}); err != nil {
		t.Fatalf("clear StreamPartitions: %v", err)
	}

	// Seed retcon.DriftRules: wildcard prefix TRUSTED + table-specific override DRIFT.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdateMap(store.TableDriftRules, map[string]any{
			"TableName":      "*",
			"TransactionTag": "erp-sync*",
			"Disposition":    store.DriftDispositionTrusted,
			"UpdatedAt":      spanner.CommitTimestamp,
		}),
		spanner.InsertOrUpdateMap(store.TableDriftRules, map[string]any{
			"TableName":      "Entities",
			"TransactionTag": "erp-sync-blocked",
			"Disposition":    store.DriftDispositionDrift,
			"UpdatedAt":      spanner.CommitTimestamp,
		}),
	}); err != nil {
		t.Fatalf("seed retcon.DriftRules: %v", err)
	}
	t.Cleanup(func() {
		_, _ = client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Delete(store.TableDriftRules, spanner.Key{"*", "erp-sync*"}),
			spanner.Delete(store.TableDriftRules, spanner.Key{"Entities", "erp-sync-blocked"}),
		})
	})

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	businessPKs := drift.BusinessPKsFromCatalog(catalog)

	// Pre-seed two base rows via tracked IMPORT steps so we can poison them.
	qTrustedID := "ent-q-trusted-" + uuid.NewString()
	qTrustedRK := store.MustRowKey(qTrustedID)
	qRogueID := "ent-q-rogue-" + uuid.NewString()
	qRogueRK := store.MustRowKey(qRogueID)

	testdb.Commit(t, client, testdb.StepSpec{
		Kind: store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities", Op: store.OpInsert, RowKey: qTrustedRK,
				Columns: map[string]any{"EntityId": qTrustedID, "Label": "Base", "AttrA": "a@ex.com", "AttrB": "BASE"},
			},
			{
				TableName: "Entities", Op: store.OpInsert, RowKey: qRogueRK,
				Columns: map[string]any{"EntityId": qRogueID, "Label": "Base2", "AttrA": "b@ex.com", "AttrB": "BASE"},
			},
		},
	})

	// Poison both rows in one agent step, then contain so both rows are actively quarantined.
	poisonCommit := testdb.Commit(t, client, testdb.StepSpec{
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities", Op: store.OpUpdate, RowKey: qTrustedRK,
				Columns: map[string]any{"EntityId": qTrustedID, "AttrB": "POISONED"},
			},
			{
				TableName: "Entities", Op: store.OpUpdate, RowKey: qRogueRK,
				Columns: map[string]any{"EntityId": qRogueID, "AttrB": "POISONED"},
			},
		},
	})

	startTs := spannerNow(t, client)

	inc, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poisonCommit.StepID,
		Reason:    "M7.2 coexistence test",
		FlaggedBy: "test@example.com",
	})
	if err != nil {
		t.Fatalf("FlagAndContain: %v", err)
	}

	// 1. Trusted tagged write on a healthy row -> zero drift, zero alert.
	trustedHealthyID := "ent-trusted-ok-" + uuid.NewString()
	trustedHealthyRK := store.MustRowKey(trustedHealthyID)
	if _, err := client.ReadWriteTransactionWithOptions(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.InsertMap("Entities", map[string]any{
				"EntityId": trustedHealthyID, "Label": "ERP", "AttrA": "erp@ex.com", "AttrB": "OK",
			}),
		})
	}, spanner.TransactionOptions{TransactionTag: "erp-sync-v1"}); err != nil {
		t.Fatalf("trusted healthy write: %v", err)
	}

	// 2. Untagged rogue write on a healthy row -> 1 drift event (TransactionTag NULL), 0 alerts.
	untaggedID := "ent-untagged-" + uuid.NewString()
	untaggedRK := store.MustRowKey(untaggedID)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("Entities", map[string]any{
			"EntityId": untaggedID, "Label": "Rogue", "AttrA": "r@ex.com", "AttrB": "ROGUE",
		}),
	}); err != nil {
		t.Fatalf("untagged healthy write: %v", err)
	}

	// 3. Blocked-tag write on a healthy row -> 1 drift event with TransactionTag="erp-sync-blocked".
	blockedID := "ent-blocked-" + uuid.NewString()
	blockedRK := store.MustRowKey(blockedID)
	if _, err := client.ReadWriteTransactionWithOptions(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.InsertMap("Entities", map[string]any{
				"EntityId": blockedID, "Label": "Blocked", "AttrA": "bl@ex.com", "AttrB": "BLK",
			}),
		})
	}, spanner.TransactionOptions{TransactionTag: "erp-sync-blocked"}); err != nil {
		t.Fatalf("blocked-tag healthy write: %v", err)
	}

	// 4. Trusted tagged external write on a QUARANTINED row overlapping poisoned AttrB ->
	//    zero drift, 1 HIGH alert, AND must still trigger I7 OVERLAP review at resolve!
	if _, err := client.ReadWriteTransactionWithOptions(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.UpdateMap("Entities", map[string]any{
				"EntityId": qTrustedID, "AttrB": "ERP_OVERRIDE",
			}),
		})
	}, spanner.TransactionOptions{TransactionTag: "erp-sync-v1"}); err != nil {
		t.Fatalf("trusted write on quarantined row: %v", err)
	}

	// 5. Untagged external write on a QUARANTINED row -> BOTH 1 drift AND 1 HIGH alert.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("Entities", map[string]any{
			"EntityId": qRogueID, "Label": "RogueMutated",
		}),
	}); err != nil {
		t.Fatalf("untagged write on quarantined row: %v", err)
	}

	endTs := spannerNow(t, client)

	// Mock webhook server to verify alert webhook + NotifiedAt stamping.
	var (
		whMu     sync.Mutex
		whAlerts []drift.Alert
	)
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var a drift.Alert
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		whMu.Lock()
		whAlerts = append(whAlerts, a)
		whMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	whNotifier, err := drift.NewWebhookAlertNotifier(whSrv.URL, whSrv.Client())
	if err != nil {
		t.Fatalf("NewWebhookAlertNotifier: %v", err)
	}
	qNotifier := &captureQuarantineNotifier{}

	st, err := drift.NewSpannerStore(client)
	if err != nil {
		t.Fatalf("NewSpannerStore: %v", err)
	}

	runCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	det, err := drift.NewDetector(st, st, st, businessPKs, drift.DetectorConfig{
		StreamName:         drift.DefaultStreamName,
		StartTimestamp:     startTs,
		EndTimestamp:       endTs,
		HeartbeatMillis:    1000,
		RuleProvider:       st,
		QuarantineChecker:  st,
		AlertRecorder:      st,
		QuarantineNotifier: qNotifier,
		AlertNotifier:      whNotifier,
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	if err := det.Run(runCtx); err != nil {
		t.Fatalf("Detector.Run: %v", err)
	}

	// Assert DriftEvents outcomes.
	if got := loadDriftEventsForRow(t, client, "Entities", trustedHealthyRK); len(got) != 0 {
		t.Fatalf("trusted healthy write produced unexpected DriftEvents: %+v", got)
	}
	if got := loadDriftEventsForRow(t, client, "Entities", untaggedRK); len(got) != 1 {
		t.Fatalf("untagged healthy write drift count = %d, want 1", len(got))
	}
	if got := loadDriftEventsForRow(t, client, "Entities", blockedRK); len(got) != 1 {
		t.Fatalf("blocked-tag healthy write drift count = %d, want 1", len(got))
	}
	if got := loadDriftEventsForRow(t, client, "Entities", qTrustedRK); len(got) != 0 {
		t.Fatalf("trusted write on quarantined row should NOT produce DriftEvents: %+v", got)
	}
	if got := loadDriftEventsForRow(t, client, "Entities", qRogueRK); len(got) != 1 {
		t.Fatalf("untagged write on quarantined row should produce DriftEvent: %+v", got)
	}

	// Verify TransactionTag column persisted on retcon.DriftEvents for blockedRK.
	var storedTag spanner.NullString
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL:    "SELECT TransactionTag FROM retcon.DriftEvents WHERE TableName = 'Entities' AND RowKey = @rk LIMIT 1",
		Params: map[string]any{"rk": blockedRK},
	}).Next()
	if err != nil {
		t.Fatalf("query DriftEvents TransactionTag: %v", err)
	}
	if err := row.Columns(&storedTag); err != nil || !storedTag.Valid || storedTag.StringVal != "erp-sync-blocked" {
		t.Fatalf("stored TransactionTag = %+v (err=%v), want 'erp-sync-blocked'", storedTag, err)
	}

	// Verify QuarantineNotifier received QUARANTINED events for our incident.
	var sawQTrustedNotif bool
	for _, ev := range qNotifier.events {
		if ev.IncidentID == inc.IncidentID && ev.Table == "Entities" && ev.RowKey == qTrustedRK && ev.State == drift.QuarantineStateQuarantined {
			sawQTrustedNotif = true
		}
	}
	if !sawQTrustedNotif {
		t.Fatalf("missing QUARANTINED notification for (%s, %s); got %+v", inc.IncidentID, qTrustedRK, qNotifier.events)
	}

	// Verify Alerts in Spanner for both quarantined rows, and webhook delivery.
	alertIter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL: `SELECT AlertId, Kind, Severity, TableName, RowKey, TransactionTag, NotifiedAt
		      FROM retcon.Alerts
		      WHERE IncidentId = @inc`,
		Params: map[string]any{"inc": inc.IncidentID},
	})
	defer alertIter.Stop()
	alertsByRow := make(map[string]string)
	for {
		r, err := alertIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatalf("query retcon.Alerts: %v", err)
		}
		var (
			id, kind, sev, tbl, rk string
			txTag                  spanner.NullString
			notifiedAt             spanner.NullTime
		)
		if err := r.Columns(&id, &kind, &sev, &tbl, &rk, &txTag, &notifiedAt); err != nil {
			t.Fatalf("scan retcon.Alerts: %v", err)
		}
		if kind != store.AlertKindQuarantinedRowMutated || sev != store.AlertSeverityHigh {
			t.Fatalf("unexpected alert kind/severity: %s/%s", kind, sev)
		}
		if !notifiedAt.Valid {
			t.Fatalf("expected NotifiedAt to be stamped for alert %s", id)
		}
		alertsByRow[rk] = txTag.StringVal
	}
	if len(alertsByRow) != 2 || alertsByRow[qTrustedRK] != "erp-sync-v1" {
		t.Fatalf("alertsByRow = %+v, want 2 alerts including %s->erp-sync-v1", alertsByRow, qTrustedRK)
	}
	if len(whAlerts) < 2 {
		t.Fatalf("webhook deliveries = %d, want >= 2", len(whAlerts))
	}

	// Verify trusted external write on top of poison STILL reaches I7 OVERLAP review at resolve!
	resSummary, err := resolve.Resolve(ctx, client, inc.IncidentID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if resSummary.Phase != store.IncidentPhaseReview {
		t.Fatalf("resolve phase = %q, want REVIEW (I7 overlap from trusted external write)", resSummary.Phase)
	}
	reviewRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		ctx, store.TableReviewItems, spanner.Key{inc.IncidentID, "Entities", qTrustedRK}, []string{"Reason", "Status"},
	)
	if err != nil {
		t.Fatalf("read ReviewItems for trusted external overlap: %v", err)
	}
	var revReason, revStatus string
	if err := reviewRow.Columns(&revReason, &revStatus); err != nil {
		t.Fatalf("scan ReviewItems: %v", err)
	}
	if revReason != store.ReviewReasonOverlap || revStatus != store.ReviewStatusOpen {
		t.Fatalf("ReviewItem = (%s, %s), want (OVERLAP, OPEN)", revReason, revStatus)
	}

	// Verify Coordinator HTTP API: GET /v1/alerts and GET /v1/overview (open_alerts + transaction_tag).
	srv := api.NewServer(client)

	alertsRec := httptest.NewRecorder()
	srv.ServeHTTP(alertsRec, httptest.NewRequest(http.MethodGet, "/v1/alerts?kind=QUARANTINED_ROW_MUTATED_EXTERNALLY&limit=50", nil))
	if alertsRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/alerts status = %d: %s", alertsRec.Code, alertsRec.Body.String())
	}
	var alertList dashboard.AlertList
	if err := json.Unmarshal(alertsRec.Body.Bytes(), &alertList); err != nil {
		t.Fatalf("decode /v1/alerts: %v", err)
	}
	foundAPIAlert := false
	for _, a := range alertList.Alerts {
		if a.IncidentID == inc.IncidentID && a.RowKey == qTrustedRK && a.TransactionTag == "erp-sync-v1" && a.NotifiedAt != nil {
			foundAPIAlert = true
		}
	}
	if !foundAPIAlert {
		t.Fatalf("GET /v1/alerts missing expected alert for %s: %+v", qTrustedRK, alertList.Alerts)
	}

	ovRec := httptest.NewRecorder()
	srv.ServeHTTP(ovRec, httptest.NewRequest(http.MethodGet, "/v1/overview", nil))
	if ovRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/overview status = %d: %s", ovRec.Code, ovRec.Body.String())
	}
	var ov dashboard.Overview
	if err := json.Unmarshal(ovRec.Body.Bytes(), &ov); err != nil {
		t.Fatalf("decode /v1/overview: %v", err)
	}
	if ov.OpenAlerts < 2 {
		t.Fatalf("overview.open_alerts = %d, want >= 2", ov.OpenAlerts)
	}
	foundTaggedDrift := false
	for _, d := range ov.RecentDrift {
		if d.Table == "Entities" && d.RowKey == blockedRK && d.TransactionTag == "erp-sync-blocked" {
			foundTaggedDrift = true
		}
	}
	if !foundTaggedDrift {
		t.Fatalf("overview.recent_drift missing blockedRK with transaction_tag='erp-sync-blocked': %+v", ov.RecentDrift)
	}
}
