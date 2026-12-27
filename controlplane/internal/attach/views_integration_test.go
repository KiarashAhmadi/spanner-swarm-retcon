//go:build integration

package attach_test

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

// TestM7_2_I6_I12_CleanViews_AllSevenPKTypesAndNamedSchema_QuarantineAndRestore
// verifies M7.2 `_Clean` view generation and execution on real Cloud Spanner
// across all 7 PK types (TypedItems) and a named-schema table (app.Assets),
// confirming quarantined rows are hidden, healthy rows remain visible (I6),
// and restored rows reappear cleanly.
func TestM7_2_I6_I12_CleanViews_AllSevenPKTypesAndNamedSchema_QuarantineAndRestore(t *testing.T) {
	ctx := context.Background()
	cfg, err := testdb.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	client := testdb.Client(t)

	viewTables, err := attach.LoadViewTables(ctx, client)
	if err != nil {
		t.Fatalf("LoadViewTables: %v", err)
	}
	plan, err := attach.BuildCleanViewsPlan(viewTables, attach.ViewsOptions{
		Tables: []string{"TypedItems", "app.Assets"},
	})
	if err != nil {
		t.Fatalf("BuildCleanViewsPlan: %v", err)
	}
	if err := attach.ApplyCleanViews(ctx, cfg.Project, cfg.Instance, cfg.Database, plan); err != nil {
		t.Fatalf("ApplyCleanViews: %v", err)
	}

	// Seed two TypedItems rows (covering all 7 PK types, whole + fractional timestamps,
	// non-UTF8 + empty bytes, bool true + false, negative + large int64, quotes in string)
	// and two app.Assets rows (one to quarantine, one healthy control).
	uQ, uHealthy := uuid.New(), uuid.New()
	tsQ := time.Date(2026, 12, 27, 2, 0, 0, 500_000_000, time.UTC)
	tsH := time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC)
	d := civil.Date{Year: 2026, Month: time.December, Day: 27}
	bQ := []byte{0xde, 0xad, 0xbe, 0xef}
	bH := []byte{}

	rkQ, err := store.RowKeyTyped(
		[]any{uQ, tsQ, d, bQ, true, int64(-42), `q"val`},
		[]string{"UUID", "TIMESTAMP", "DATE", "BYTES", "BOOL", "INT64", "STRING"},
	)
	if err != nil {
		t.Fatalf("RowKeyTyped(q): %v", err)
	}

	assetQ := "ast-view-q-" + uuid.NewString()
	assetH := "ast-view-h-" + uuid.NewString()
	assetQRK := store.MustRowKey(assetQ)
	incID := uuid.NewString()

	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("TypedItems", map[string]any{
			"KeyUuid": uQ, "KeyTs": tsQ, "KeyDate": d, "KeyBytes": bQ,
			"KeyBool": true, "KeyInt": int64(-42), "KeyStr": `q"val`, "Payload": "q-row",
		}),
		spanner.InsertMap("TypedItems", map[string]any{
			"KeyUuid": uHealthy, "KeyTs": tsH, "KeyDate": d, "KeyBytes": bH,
			"KeyBool": false, "KeyInt": int64(9007199254740993), "KeyStr": "ok", "Payload": "healthy-row",
		}),
		spanner.InsertMap("app.Assets", map[string]any{
			"AssetId": assetQ, "OwnerEntityId": "e1", "Status": "ACTIVE", "Value": int64(10),
		}),
		spanner.InsertMap("app.Assets", map[string]any{
			"AssetId": assetH, "OwnerEntityId": "e1", "Status": "ACTIVE", "Value": int64(20),
		}),
	}); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	countTyped := func(uuids []uuid.UUID) int64 {
		t.Helper()
		row, err := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
			SQL:    "SELECT COUNT(*) FROM `TypedItems_Clean` WHERE KeyUuid IN UNNEST(@ids)",
			Params: map[string]any{"ids": uuids},
		}).Next()
		if err != nil {
			t.Fatalf("query TypedItems_Clean: %v", err)
		}
		var n int64
		if err := row.Columns(&n); err != nil {
			t.Fatalf("scan TypedItems_Clean count: %v", err)
		}
		return n
	}
	countAssets := func(ids []string) int64 {
		t.Helper()
		row, err := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
			SQL:    "SELECT COUNT(*) FROM `app`.`Assets_Clean` WHERE AssetId IN UNNEST(@ids)",
			Params: map[string]any{"ids": ids},
		}).Next()
		if err != nil {
			t.Fatalf("query app.Assets_Clean: %v", err)
		}
		var n int64
		if err := row.Columns(&n); err != nil {
			t.Fatalf("scan app.Assets_Clean count: %v", err)
		}
		return n
	}

	// 1. Before quarantine: both rows visible in each view.
	if got := countTyped([]uuid.UUID{uQ, uHealthy}); got != 2 {
		t.Fatalf("before quarantine TypedItems_Clean = %d, want 2", got)
	}
	if got := countAssets([]string{assetQ, assetH}); got != 2 {
		t.Fatalf("before quarantine app.Assets_Clean = %d, want 2", got)
	}

	// 2. Quarantine uQ and assetQ: quarantined rows hidden, healthy siblings remain visible (I6).
	poisonTs := time.Now().UTC().Add(-time.Second)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap(store.TableQuarantinedRows, map[string]any{
			"TableName": "TypedItems", "RowKey": rkQ, "IncidentId": incID, "PoisonTs": poisonTs,
		}),
		spanner.InsertMap(store.TableQuarantinedRows, map[string]any{
			"TableName": "app.Assets", "RowKey": assetQRK, "IncidentId": incID, "PoisonTs": poisonTs,
		}),
	}); err != nil {
		t.Fatalf("quarantine rows: %v", err)
	}
	if got := countTyped([]uuid.UUID{uQ}); got != 0 {
		t.Fatalf("quarantined TypedItems row still visible in TypedItems_Clean: %d", got)
	}
	if got := countTyped([]uuid.UUID{uHealthy}); got != 1 {
		t.Fatalf("healthy TypedItems row hidden by TypedItems_Clean: %d", got)
	}
	if got := countAssets([]string{assetQ}); got != 0 {
		t.Fatalf("quarantined app.Assets row still visible in app.Assets_Clean: %d", got)
	}
	if got := countAssets([]string{assetH}); got != 1 {
		t.Fatalf("healthy app.Assets row hidden by app.Assets_Clean: %d", got)
	}

	// 3. Close quarantine intervals (set RestoredTs): rows reappear cleanly.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap(store.TableQuarantinedRows, map[string]any{
			"TableName": "TypedItems", "RowKey": rkQ, "IncidentId": incID, "RestoredTs": spanner.CommitTimestamp,
		}),
		spanner.UpdateMap(store.TableQuarantinedRows, map[string]any{
			"TableName": "app.Assets", "RowKey": assetQRK, "IncidentId": incID, "RestoredTs": spanner.CommitTimestamp,
		}),
	}); err != nil {
		t.Fatalf("restore quarantine intervals: %v", err)
	}
	if got := countTyped([]uuid.UUID{uQ, uHealthy}); got != 2 {
		t.Fatalf("after restore TypedItems_Clean = %d, want 2", got)
	}
	if got := countAssets([]string{assetQ, assetH}); got != 2 {
		t.Fatalf("after restore app.Assets_Clean = %d, want 2", got)
	}
}
