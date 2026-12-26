//go:build integration

package drift_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/drift"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func randomDatasetID(t *testing.T) string {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return "retcon_test_" + hex.EncodeToString(b[:])
}

func TestBigQueryArchiveStreamsRecordsAndRecoveryView(t *testing.T) {
	ctx := context.Background()
	cfg, err := testdb.LoadConfig()
	if err != nil {
		t.Fatalf("testdb.LoadConfig: %v", err)
	}
	region := strings.TrimSpace(os.Getenv("RETCON_REGION"))
	if region == "" {
		region = "europe-west1"
	}

	bqClient, err := bigquery.NewClient(ctx, cfg.Project)
	if err != nil {
		t.Fatalf("bigquery.NewClient: %v", err)
	}
	defer bqClient.Close()

	datasetID := randomDatasetID(t)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := bqClient.Dataset(datasetID).DeleteWithContents(cleanCtx); err != nil {
			t.Logf("warning: cleanup bigquery dataset %s: %v", datasetID, err)
		}
	})

	archiver, err := drift.NewBigQueryArchiver(bqClient, datasetID)
	if err != nil {
		t.Fatalf("NewBigQueryArchiver: %v", err)
	}
	if err := archiver.EnsureSchema(ctx, region); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	client := testdb.Client(t)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete(store.TableStreamPartitions, spanner.KeyRange{
			Start: spanner.Key{drift.DefaultStreamName},
			End:   spanner.Key{drift.DefaultStreamName},
			Kind:  spanner.ClosedClosed,
		}),
	}); err != nil {
		t.Fatalf("clear StreamPartitions: %v", err)
	}

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	businessPKs := drift.BusinessPKsFromCatalog(catalog)

	startTs := spannerNow(t, client)

	entID := "ent-bq-" + uuid.NewString()
	entRowKey := store.MustRowKey(entID)
	stepRes := testdb.Commit(t, client, testdb.StepSpec{
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    entRowKey,
				Columns: map[string]any{
					"EntityId": entID,
					"Label":    "Archive Entity",
					"AttrA":    "archive@example.com",
					"AttrB":    "BASE",
				},
			},
		},
	})

	incidentID := uuid.NewString()
	incidentRowKey := store.MustRowKey(incidentID)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(
			store.TableIncidents,
			[]string{"IncidentId", "FlaggedStepId", "Reason", "FlaggedBy", "Phase", "Sweeps", "CreatedAt"},
			[]any{incidentID, stepRes.StepID, "archive integration test", "test", store.IncidentPhaseFlagged, int64(0), spanner.CommitTimestamp},
		),
	}); err != nil {
		t.Fatalf("insert Incident: %v", err)
	}

	endTs := spannerNow(t, client)

	st, err := drift.NewSpannerStore(client)
	if err != nil {
		t.Fatalf("NewSpannerStore: %v", err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	det, err := drift.NewDetector(st, st, st, archiver, businessPKs, drift.DetectorConfig{
		StreamName:      drift.DefaultStreamName,
		StartTimestamp:  startTs,
		EndTimestamp:    endTs,
		HeartbeatMillis: 1000,
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	if err := det.Run(runCtx); err != nil {
		t.Fatalf("Detector Run: %v", err)
	}

	// Query change_records in BigQuery and confirm both Entities and retcon.Incidents were archived with JSON fields.
	qAll := bqClient.Query(fmt.Sprintf(
		"SELECT table_name, row_key, mod_type, TO_JSON_STRING(keys), TO_JSON_STRING(new_values), server_transaction_id, record_sequence FROM `%s.%s.%s` WHERE row_key IN (@ent_rk, @inc_rk)",
		cfg.Project, datasetID, drift.DefaultBigQueryTable,
	))
	qAll.Location = region
	qAll.Parameters = []bigquery.QueryParameter{
		{Name: "ent_rk", Value: entRowKey},
		{Name: "inc_rk", Value: incidentRowKey},
	}
	it, err := qAll.Read(ctx)
	if err != nil {
		t.Fatalf("query BigQuery change_records: %v", err)
	}
	foundTables := make(map[string]bool)
	for {
		var row []bigquery.Value
		err := it.Next(&row)
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatalf("iterate BigQuery change_records: %v", err)
		}
		tbl := fmt.Sprint(row[0])
		foundTables[tbl] = true
		if fmt.Sprint(row[3]) == "" || fmt.Sprint(row[4]) == "" {
			t.Fatalf("expected non-empty keys and new_values JSON for %s, got keys=%v new_values=%v", tbl, row[3], row[4])
		}
		if fmt.Sprint(row[5]) == "" || fmt.Sprint(row[6]) == "" {
			t.Fatalf("expected non-empty server_transaction_id and record_sequence for %s", tbl)
		}
	}
	if !foundTables["Entities"] || !foundTables[store.TableIncidents] {
		t.Fatalf("expected Entities and %s in change_records, got %v", store.TableIncidents, foundTables)
	}

	// Verify deterministic InsertID retry streaming succeeds cleanly.
	retryRow := drift.ArchiveRow{
		InsertID:            drift.FormatInsertID("tx-retry-check", "00000001", 0),
		CommitTimestamp:     endTs,
		RecordSequence:      "00000001",
		ServerTransactionID: "tx-retry-check",
		ModIndex:            0,
		TableName:           store.TableIncidents,
		ModType:             "INSERT",
		RowKey:              incidentRowKey,
		Keys:                fmt.Sprintf(`{"IncidentId":%q}`, incidentID),
		NewValues:           `{"Phase":"FLAGGED"}`,
		ArchivedAt:          time.Now().UTC(),
	}
	if err := archiver.Archive(ctx, []drift.ArchiveRow{retryRow}); err != nil {
		t.Fatalf("first Archive(retryRow): %v", err)
	}
	if err := archiver.Archive(ctx, []drift.ArchiveRow{retryRow}); err != nil {
		t.Fatalf("duplicate InsertID Archive(retryRow): %v", err)
	}

	// Query recovery_events view and confirm it includes retcon.Incidents and excludes Entities.
	qView := bqClient.Query(fmt.Sprintf(
		"SELECT table_name, row_key FROM `%s.%s.%s` WHERE row_key IN (@ent_rk, @inc_rk)",
		cfg.Project, datasetID, drift.DefaultRecoveryEventsView,
	))
	qView.Location = region
	qView.Parameters = []bigquery.QueryParameter{
		{Name: "ent_rk", Value: entRowKey},
		{Name: "inc_rk", Value: incidentRowKey},
	}
	vit, err := qView.Read(ctx)
	if err != nil {
		t.Fatalf("query BigQuery recovery_events view: %v", err)
	}
	viewTables := make(map[string]bool)
	for {
		var row []bigquery.Value
		err := vit.Next(&row)
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatalf("iterate BigQuery recovery_events view: %v", err)
		}
		viewTables[fmt.Sprint(row[0])] = true
	}
	if !viewTables[store.TableIncidents] {
		t.Fatalf("expected %s in recovery_events view, got %v", store.TableIncidents, viewTables)
	}
	if viewTables["Entities"] {
		t.Fatalf("unexpected business table Entities in recovery_events view: %v", viewTables)
	}
}
