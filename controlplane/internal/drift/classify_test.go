package drift

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/api/option"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func TestM7_2_ClassifyExternalWrite_Table(t *testing.T) {
	rules := []DriftRule{
		{TableName: "*", TransactionTag: "erp-*", Disposition: store.DriftDispositionTrusted},
		{TableName: "*", TransactionTag: "erp-ro*", Disposition: store.DriftDispositionDrift},
		{TableName: "Entities", TransactionTag: "erp-ro-allowed", Disposition: store.DriftDispositionTrusted},
		{TableName: "Entities", TransactionTag: "erp-blocked", Disposition: store.DriftDispositionDrift},
		{TableName: "app.Assets", TransactionTag: "asset-sync", Disposition: store.DriftDispositionTrusted},
	}

	cases := []struct {
		name        string
		table       string
		tag         string
		quarantined bool
		want        Classification
	}{
		{
			name:        "trusted wildcard prefix on healthy row",
			table:       "Orders",
			tag:         "erp-checkout",
			quarantined: false,
			want:        Classification{Trusted: true, RecordDrift: false, RecordAlert: false},
		},
		{
			name:        "untagged write on healthy row",
			table:       "Orders",
			tag:         "",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name:        "unmatched tag on healthy row",
			table:       "Orders",
			tag:         "manual-script",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name:        "trusted write on quarantined row produces alert only",
			table:       "Orders",
			tag:         "erp-checkout",
			quarantined: true,
			want:        Classification{Trusted: true, RecordDrift: false, RecordAlert: true},
		},
		{
			name:        "untagged write on quarantined row produces both drift and alert",
			table:       "Orders",
			tag:         "",
			quarantined: true,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: true},
		},
		{
			name:        "longer prefix DRIFT beats shorter prefix TRUSTED",
			table:       "Orders",
			tag:         "erp-ro-job",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name:        "table-specific exact TRUSTED beats wildcard prefix DRIFT",
			table:       "Entities",
			tag:         "erp-ro-allowed",
			quarantined: false,
			want:        Classification{Trusted: true, RecordDrift: false, RecordAlert: false},
		},
		{
			name:        "table-specific exact DRIFT beats wildcard prefix TRUSTED",
			table:       "Entities",
			tag:         "erp-blocked",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name:        "table-specific TRUSTED only applies to matching table",
			table:       "OtherTable",
			tag:         "asset-sync",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name:        "named-schema table-specific TRUSTED matches",
			table:       "app.Assets",
			tag:         "asset-sync",
			quarantined: false,
			want:        Classification{Trusted: true, RecordDrift: false, RecordAlert: false},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyExternalWrite(rules, tc.table, tc.tag, tc.quarantined)
			if got != tc.want {
				t.Fatalf("ClassifyExternalWrite(%q, %q, q=%v) = %+v, want %+v", tc.table, tc.tag, tc.quarantined, got, tc.want)
			}
		})
	}
}

// TestI6_ClassifyExternalWrite_WildcardNeverTrustsUntagged verifies (F6) that an
// empty transaction tag matches no TRUSTED rule — including a bare "*" wildcard —
// so untagged external writes are always recorded as drift rather than suppressed (I6).
func TestI6_ClassifyExternalWrite_WildcardNeverTrustsUntagged(t *testing.T) {
	cases := []struct {
		name        string
		rules       []DriftRule
		table       string
		tag         string
		quarantined bool
		want        Classification
	}{
		{
			name: "bare wildcard on all tables never trusts untagged write on healthy row",
			rules: []DriftRule{
				{TableName: "*", TransactionTag: "*", Disposition: store.DriftDispositionTrusted},
			},
			table:       "Orders",
			tag:         "",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name: "bare wildcard on all tables never trusts untagged write on quarantined row",
			rules: []DriftRule{
				{TableName: "*", TransactionTag: "*", Disposition: store.DriftDispositionTrusted},
			},
			table:       "Orders",
			tag:         "",
			quarantined: true,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: true},
		},
		{
			name: "bare wildcard on specific table never trusts untagged write",
			rules: []DriftRule{
				{TableName: "Entities", TransactionTag: "*", Disposition: store.DriftDispositionTrusted},
			},
			table:       "Entities",
			tag:         "",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
		{
			name: "bare wildcard still trusts non-empty tagged write on healthy row",
			rules: []DriftRule{
				{TableName: "*", TransactionTag: "*", Disposition: store.DriftDispositionTrusted},
			},
			table:       "Orders",
			tag:         "erp-sync",
			quarantined: false,
			want:        Classification{Trusted: true, RecordDrift: false, RecordAlert: false},
		},
		{
			name: "bare wildcard still alerts on non-empty tagged write to quarantined row",
			rules: []DriftRule{
				{TableName: "*", TransactionTag: "*", Disposition: store.DriftDispositionTrusted},
			},
			table:       "Orders",
			tag:         "erp-sync",
			quarantined: true,
			want:        Classification{Trusted: true, RecordDrift: false, RecordAlert: true},
		},
		{
			name: "exact DRIFT rule still overrides bare wildcard TRUSTED for tagged write",
			rules: []DriftRule{
				{TableName: "*", TransactionTag: "*", Disposition: store.DriftDispositionTrusted},
				{TableName: "*", TransactionTag: "blocked-job", Disposition: store.DriftDispositionDrift},
			},
			table:       "Orders",
			tag:         "blocked-job",
			quarantined: false,
			want:        Classification{Trusted: false, RecordDrift: true, RecordAlert: false},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyExternalWrite(tc.rules, tc.table, tc.tag, tc.quarantined)
			if got != tc.want {
				t.Fatalf("ClassifyExternalWrite(%q, %q, q=%v) = %+v, want %+v", tc.table, tc.tag, tc.quarantined, got, tc.want)
			}
		})
	}
}

func TestM7_2_DeterministicAlertID_And_ParseQuarantineEvents(t *testing.T) {
	tUTC := time.Date(2026, 12, 27, 1, 0, 0, 123456000, time.UTC)
	tPlus2 := tUTC.In(time.FixedZone("UTC+2", 2*3600))

	id1 := DeterministicAlertID(store.AlertKindQuarantinedRowMutated, "Entities", `["e1"]`, tUTC, "inc-1")
	id2 := DeterministicAlertID(store.AlertKindQuarantinedRowMutated, "Entities", `["e1"]`, tPlus2, "inc-1")
	id3 := DeterministicAlertID(store.AlertKindQuarantinedRowMutated, "Entities", `["e2"]`, tUTC, "inc-1")
	if len(id1) != 64 {
		t.Fatalf("AlertID len = %d, want 64", len(id1))
	}
	if id1 != id2 {
		t.Fatalf("AlertID not timezone-invariant: %s vs %s", id1, id2)
	}
	if id1 == id3 {
		t.Fatalf("distinct rows produced identical AlertID %s", id1)
	}

	insEvents, err := ParseQuarantineEvents(DataChangeRecord{
		TableName: store.TableQuarantinedRows,
		ModType:   "INSERT",
		Mods: []Mod{{
			Keys:      json.RawMessage(`{"TableName":"Entities","RowKey":"[\"e1\"]","IncidentId":"inc-1"}`),
			NewValues: json.RawMessage(`{"PoisonTs":"2026-12-27T01:00:00Z","RestoredTs":null}`),
		}},
	})
	if err != nil || len(insEvents) != 1 || insEvents[0].State != QuarantineStateQuarantined {
		t.Fatalf("INSERT quarantine events = (%+v, %v), want 1 QUARANTINED", insEvents, err)
	}

	updEvents, err := ParseQuarantineEvents(DataChangeRecord{
		TableName: store.TableQuarantinedRows,
		ModType:   "UPDATE",
		Mods: []Mod{{
			Keys:      json.RawMessage(`{"TableName":"Entities","RowKey":"[\"e1\"]","IncidentId":"inc-1"}`),
			NewValues: json.RawMessage(`{"RestoredTs":"2026-12-27T01:05:00Z"}`),
		}},
	})
	if err != nil || len(updEvents) != 1 || updEvents[0].State != QuarantineStateRestored {
		t.Fatalf("UPDATE restored events = (%+v, %v), want 1 RESTORED", updEvents, err)
	}
}

type memQuarantineAndAlerts struct {
	mu          sync.Mutex
	quarantined map[string]string // table|rowKey -> incidentID
	alerts      map[string]Alert
	notified    map[string]time.Time
	rules       []DriftRule
}

func newMemQuarantineAndAlerts() *memQuarantineAndAlerts {
	return &memQuarantineAndAlerts{
		quarantined: make(map[string]string),
		alerts:      make(map[string]Alert),
		notified:    make(map[string]time.Time),
	}
}

func (m *memQuarantineAndAlerts) LoadDriftRules(_ context.Context) ([]DriftRule, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]DriftRule(nil), m.rules...), nil
}

func (m *memQuarantineAndAlerts) FindQuarantiningIncident(_ context.Context, tableName, rowKey string, _ time.Time) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	inc, ok := m.quarantined[tableName+"|"+rowKey]
	return inc, ok, nil
}

func (m *memQuarantineAndAlerts) RecordAlert(_ context.Context, alert Alert) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.alerts[alert.AlertID]; exists {
		return false, nil
	}
	m.alerts[alert.AlertID] = alert
	return true, nil
}

func (m *memQuarantineAndAlerts) MarkAlertNotified(_ context.Context, alertID string, notifiedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notified[alertID] = notifiedAt.UTC()
	return nil
}

func TestM7_2_DetectorClassificationAlertsAndNotifications(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)

	// Fake Pub/Sub REST endpoint.
	var (
		psMu     sync.Mutex
		psEvents []QuarantineEvent
	)
	psServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Data string `json:"data"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, m := range req.Messages {
			raw, err := base64.StdEncoding.DecodeString(m.Data)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var ev QuarantineEvent
			if err := json.Unmarshal(raw, &ev); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			psMu.Lock()
			psEvents = append(psEvents, ev)
			psMu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"messageIds":["1"]}`))
	}))
	defer psServer.Close()

	// Fake alert webhook endpoint.
	var (
		whMu     sync.Mutex
		whAlerts []Alert
	)
	whServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var a Alert
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		whMu.Lock()
		whAlerts = append(whAlerts, a)
		whMu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer whServer.Close()

	psNotifier, err := NewPubSubQuarantineNotifier(ctx, "test-proj", "retcon-quarantine-events",
		option.WithEndpoint(psServer.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(psServer.Client()),
	)
	if err != nil {
		t.Fatalf("NewPubSubQuarantineNotifier: %v", err)
	}
	whNotifier, err := NewWebhookAlertNotifier(whServer.URL, whServer.Client())
	if err != nil {
		t.Fatalf("NewWebhookAlertNotifier: %v", err)
	}

	qa := newMemQuarantineAndAlerts()
	qa.rules = []DriftRule{
		{TableName: "*", TransactionTag: "erp-*", Disposition: store.DriftDispositionTrusted},
	}
	qa.quarantined[`Entities|["e-q"]`] = "inc-q"

	lineage := newMemLineage()
	parts := newMemPartitionStore()
	reader := &memStreamReader{
		streams: map[string][]ChangeRecord{
			RootPartitionToken: {{
				DataChangeRecords: []DataChangeRecord{
					{
						// 1. Trusted tag on healthy row -> 0 drift, 0 alert
						CommitTimestamp: t0.Add(time.Second),
						TableName:       "Entities",
						ModType:         "UPDATE",
						TransactionTag:  "erp-sync",
						Mods:            []Mod{{Keys: json.RawMessage(`{"EntityId":"e-healthy"}`)}},
					},
					{
						// 2. Untagged write on healthy row -> 1 drift, 0 alert
						CommitTimestamp: t0.Add(2 * time.Second),
						TableName:       "Entities",
						ModType:         "INSERT",
						TransactionTag:  "",
						Mods:            []Mod{{Keys: json.RawMessage(`{"EntityId":"e-rogue"}`)}},
					},
					{
						// 3. Trusted tag on quarantined row -> 0 drift, 1 alert + webhook
						CommitTimestamp: t0.Add(3 * time.Second),
						TableName:       "Entities",
						ModType:         "UPDATE",
						TransactionTag:  "erp-sync",
						Mods:            []Mod{{Keys: json.RawMessage(`{"EntityId":"e-q"}`)}},
					},
					{
						// 4. Duplicate of (3) -> idempotent (no second webhook)
						CommitTimestamp: t0.Add(3 * time.Second),
						TableName:       "Entities",
						ModType:         "UPDATE",
						TransactionTag:  "erp-sync",
						Mods:            []Mod{{Keys: json.RawMessage(`{"EntityId":"e-q"}`)}},
					},
					{
						// 5. Untagged write on quarantined row -> BOTH 1 drift AND 1 alert
						CommitTimestamp: t0.Add(4 * time.Second),
						TableName:       "Entities",
						ModType:         "UPDATE",
						TransactionTag:  "rogue-tag",
						Mods:            []Mod{{Keys: json.RawMessage(`{"EntityId":"e-q"}`)}},
					},
					{
						// 6. QuarantinedRows INSERT + UPDATE(RestoredTs) -> 2 Pub/Sub notifications
						CommitTimestamp: t0.Add(5 * time.Second),
						TableName:       store.TableQuarantinedRows,
						ModType:         "INSERT",
						Mods: []Mod{{
							Keys:      json.RawMessage(`{"TableName":"Entities","RowKey":"[\"e-q\"]","IncidentId":"inc-q"}`),
							NewValues: json.RawMessage(`{"PoisonTs":"2026-12-27T01:00:00Z"}`),
						}},
					},
					{
						CommitTimestamp: t0.Add(6 * time.Second),
						TableName:       store.TableQuarantinedRows,
						ModType:         "UPDATE",
						Mods: []Mod{{
							Keys:      json.RawMessage(`{"TableName":"Entities","RowKey":"[\"e-q\"]","IncidentId":"inc-q"}`),
							NewValues: json.RawMessage(`{"RestoredTs":"2026-12-27T01:00:06Z"}`),
						}},
					},
				},
			}},
		},
	}

	det, err := NewDetector(
		parts, reader, lineage,
		map[string][]PKColumn{"Entities": strPK("EntityId")},
		DetectorConfig{
			StartTimestamp:     t0,
			EndTimestamp:       t0.Add(10 * time.Second),
			RuleProvider:       qa,
			QuarantineChecker:  qa,
			AlertRecorder:      qa,
			QuarantineNotifier: psNotifier,
			AlertNotifier:      whNotifier,
		},
	)
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	if err := det.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(lineage.drifts) != 2 {
		t.Fatalf("drifts = %d (%+v), want 2 (e-rogue@+2s, e-q@+4s)", len(lineage.drifts), lineage.drifts)
	}
	if ev, ok := lineage.drifts[lineageKey("Entities", `["e-q"]`, t0.Add(4*time.Second))]; !ok || ev.TransactionTag != "rogue-tag" {
		t.Fatalf("expected drift event with TransactionTag=rogue-tag, got %+v", ev)
	}
	if len(qa.alerts) != 2 {
		t.Fatalf("alerts = %d, want 2 (trusted@+3s and rogue@+4s)", len(qa.alerts))
	}
	if len(whAlerts) != 2 {
		t.Fatalf("webhook deliveries = %d, want 2 (duplicate must not re-fire)", len(whAlerts))
	}
	if len(qa.notified) != 2 {
		t.Fatalf("notified timestamps = %d, want 2", len(qa.notified))
	}
	if len(psEvents) != 2 || psEvents[0].State != QuarantineStateQuarantined || psEvents[1].State != QuarantineStateRestored {
		t.Fatalf("pubsub quarantine events = %+v, want [QUARANTINED, RESTORED]", psEvents)
	}
}
