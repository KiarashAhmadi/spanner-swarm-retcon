//go:build integration

package drift_test

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/drift"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func spannerNow(t *testing.T, client *spanner.Client) time.Time {
	t.Helper()
	row, err := client.Single().Query(context.Background(), spanner.Statement{SQL: "SELECT CURRENT_TIMESTAMP()"}).Next()
	if err != nil {
		t.Fatalf("read CURRENT_TIMESTAMP: %v", err)
	}
	var now time.Time
	if err := row.Columns(&now); err != nil {
		t.Fatalf("scan CURRENT_TIMESTAMP: %v", err)
	}
	return now.UTC()
}

func loadDriftEventsForRow(t *testing.T, client *spanner.Client, tableName, rowKey string) map[string]drift.DriftEvent {
	t.Helper()
	stmt := spanner.Statement{
		SQL: `SELECT TableName, RowKey, CommitTs, ModType, ServerTransactionId
		      FROM retcon.DriftEvents
		      WHERE TableName = @table AND RowKey = @row_key`,
		Params: map[string]any{"table": tableName, "row_key": rowKey},
	}
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(context.Background(), stmt)
	defer iter.Stop()

	out := make(map[string]drift.DriftEvent)
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return out
		}
		if err != nil {
			t.Fatalf("query DriftEvents: %v", err)
		}
		var (
			ev   drift.DriftEvent
			txID spanner.NullString
		)
		if err := row.Columns(&ev.TableName, &ev.RowKey, &ev.CommitTs, &ev.ModType, &txID); err != nil {
			t.Fatalf("scan DriftEvents: %v", err)
		}
		ev.ServerTransactionID = txID.StringVal
		out[ev.ModType] = ev
	}
}

func TestDriftDetectorFlagsRogueWritesAndResumesCheckpoint(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// Clear retcon.StreamPartitions for RetconChanges before starting this bounded test
	// so root partition starts fresh at startTs.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete(store.TableStreamPartitions, spanner.KeyRange{
			Start: spanner.Key{drift.DefaultStreamName},
			End:   spanner.Key{drift.DefaultStreamName},
			Kind:  spanner.ClosedClosed,
		}),
	}); err != nil {
		t.Fatalf("clear retcon.StreamPartitions: %v", err)
	}

	// Register SidecarItems as SIDECAR before loading catalog so drift detector watches it.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate(
			store.TableTrackedTables,
			[]string{"TableName", "TrackingMode", "AttachedAt"},
			[]any{"SidecarItems", store.TrackingModeSidecar, spanner.CommitTimestamp},
		),
	}); err != nil {
		t.Fatalf("register SidecarItems in retcon.TrackedTables: %v", err)
	}

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	businessPKs := drift.BusinessPKsFromCatalog(catalog)
	wantEntPK := drift.PKColumn{Name: "EntityId", BaseType: "STRING"}
	if len(businessPKs["Entities"]) != 1 || businessPKs["Entities"][0] != wantEntPK {
		t.Fatalf("unexpected Entities PKs from catalog: %+v, want [%+v]", businessPKs["Entities"], wantEntPK)
	}
	if len(businessPKs["TypedItems"]) != 7 {
		t.Fatalf("unexpected TypedItems PK count from catalog: %+v", businessPKs["TypedItems"])
	}
	wantSidecarPK := drift.PKColumn{Name: "ItemId", BaseType: "STRING"}
	if len(businessPKs["SidecarItems"]) != 1 || businessPKs["SidecarItems"][0] != wantSidecarPK {
		t.Fatalf("unexpected SidecarItems PKs from catalog: %+v, want [%+v]", businessPKs["SidecarItems"], wantSidecarPK)
	}

	startTs := spannerNow(t, client)

	sdkEntID := "ent-sdk-" + uuid.NewString()
	sdkRowKey := store.MustRowKey(sdkEntID)
	rogueEntID := "ent-rogue-" + uuid.NewString()
	rogueRowKey := store.MustRowKey(rogueEntID)
	resumeEntID := "ent-resume-" + uuid.NewString()
	resumeRowKey := store.MustRowKey(resumeEntID)

	// 1. SDK-style tracked INSERT via testdb.Commit (writes retcon.RowWrites).
	testdb.Commit(t, client, testdb.StepSpec{
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    sdkRowKey,
				Columns: map[string]any{
					"EntityId": sdkEntID,
					"Label":    "SDK Entity",
					"AttrA":    "sdk@example.com",
					"AttrB":    "BASE",
				},
			},
		},
	})

	// 2. Coordinator RETCON recovery write using store.RetconStep (D7; writes retcon.RowWrites).
	retconStepID := uuid.NewString()
	_, err = client.ReadWriteTransaction(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		muts := store.RetconStep(retconStepID, "inc-drift-test", []store.Write{
			{TableName: "Entities", RowKey: sdkRowKey, Op: store.OpUpdate},
		})
		muts = append(muts, spanner.UpdateMap("Entities", map[string]any{
			"EntityId":              sdkEntID,
			"AttrB":                 "TIER_B",
			store.ColRetconStepID:   retconStepID,
			store.ColRetconCommitTs: spanner.CommitTimestamp,
		}))
		return txn.BufferWrite(muts)
	})
	if err != nil {
		t.Fatalf("commit RETCON recovery write: %v", err)
	}

	// 3. Rogue direct INSERT, UPDATE, and DELETE bypassing retcon.RowWrites (single PK + composite PK + named schema).
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("Entities", map[string]any{
			"EntityId": rogueEntID,
			"Label":    "Rogue Entity",
			"AttrA":    "rogue@example.com",
			"AttrB":    "ELEVATED",
		}),
	}); err != nil {
		t.Fatalf("rogue INSERT: %v", err)
	}
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("Entities", map[string]any{
			"EntityId": rogueEntID,
			"AttrB":    "MAX_TIER",
		}),
	}); err != nil {
		t.Fatalf("rogue UPDATE: %v", err)
	}
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("Entities", spanner.Key{rogueEntID}),
	}); err != nil {
		t.Fatalf("rogue DELETE: %v", err)
	}

	linkTargetID := "ent-link-" + uuid.NewString()
	linkRowKey := store.MustRowKey(sdkEntID, linkTargetID)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("EntityLinks", map[string]any{
			"EntityId":       sdkEntID,
			"LinkedEntityId": linkTargetID,
			"Relation":       "PEER",
		}),
	}); err != nil {
		t.Fatalf("rogue composite-PK INSERT: %v", err)
	}

	rogueAssetID := "ast-rogue-" + uuid.NewString()
	rogueAssetRK := store.MustRowKey(rogueAssetID)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("app.Assets", map[string]any{
			"AssetId":       rogueAssetID,
			"OwnerEntityId": sdkEntID,
			"Status":        "ACTIVE",
			"Value":         int64(42),
		}),
	}); err != nil {
		t.Fatalf("rogue named-schema app.Assets INSERT: %v", err)
	}

	// Rogue 7-type composite PK INSERT on TypedItems (non-UTF8 bytes, fractional UTC ts, uuid, date, bool, int64, string).
	typedUUID := uuid.New()
	typedTs := time.Date(2026, 12, 26, 12, 0, 0, 500_000_000, time.UTC)
	typedDate := civil.Date{Year: 2026, Month: time.December, Day: 26}
	typedBytes := []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02}
	typedRK, err := store.RowKeyTyped(
		[]any{typedUUID, typedTs, typedDate, typedBytes, true, int64(-77), "rogue"},
		[]string{"UUID", "TIMESTAMP", "DATE", "BYTES", "BOOL", "INT64", "STRING"},
	)
	if err != nil {
		t.Fatalf("RowKeyTyped(TypedItems): %v", err)
	}
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("TypedItems", map[string]any{
			"KeyUuid":  typedUUID,
			"KeyTs":    typedTs,
			"KeyDate":  typedDate,
			"KeyBytes": typedBytes,
			"KeyBool":  true,
			"KeyInt":   int64(-77),
			"KeyStr":   "rogue",
			"Payload":  "direct-write",
		}),
	}); err != nil {
		t.Fatalf("rogue TypedItems INSERT: %v", err)
	}

	// Tracked sidecar INSERT (Sidecar: true) vs rogue direct INSERT on zero-touch SidecarItems.
	sidecarTrackedID := "sc-ok-" + uuid.NewString()
	sidecarTrackedRK := store.MustRowKey(sidecarTrackedID)
	testdb.Commit(t, client, testdb.StepSpec{
		Writes: []testdb.RowMutation{{
			TableName: "SidecarItems",
			Op:        store.OpInsert,
			RowKey:    sidecarTrackedRK,
			Sidecar:   true,
			Columns:   map[string]any{"ItemId": sidecarTrackedID, "Title": "tracked", "Tag": "ok", "Value": int64(1)},
		}},
	})
	sidecarRogueID := "sc-rogue-" + uuid.NewString()
	sidecarRogueRK := store.MustRowKey(sidecarRogueID)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("SidecarItems", map[string]any{
			"ItemId": sidecarRogueID,
			"Title":  "rogue",
			"Tag":    "bad",
			"Value":  int64(2),
		}),
	}); err != nil {
		t.Fatalf("rogue SidecarItems INSERT: %v", err)
	}

	endTs1 := spannerNow(t, client)

	st, err := drift.NewSpannerStore(client)
	if err != nil {
		t.Fatalf("NewSpannerStore: %v", err)
	}

	// Run 1: bounded [startTs, endTs1].
	runCtx1, cancel1 := context.WithTimeout(ctx, 45*time.Second)
	defer cancel1()
	det1, err := drift.NewDetector(st, st, st, nil, businessPKs, drift.DetectorConfig{
		StreamName:      drift.DefaultStreamName,
		StartTimestamp:  startTs,
		EndTimestamp:    endTs1,
		HeartbeatMillis: 1000,
	})
	if err != nil {
		t.Fatalf("NewDetector 1: %v", err)
	}
	if err := det1.Run(runCtx1); err != nil {
		t.Fatalf("Detector Run 1: %v", err)
	}

	// Verify SDK + RETCON writes were NOT flagged.
	if got := loadDriftEventsForRow(t, client, "Entities", sdkRowKey); len(got) != 0 {
		t.Fatalf("SDK/RETCON tracked row unexpectedly flagged in retcon.DriftEvents: %+v", got)
	}

	// Verify rogue INSERT, UPDATE, DELETE were ALL flagged.
	rogueDrifts := loadDriftEventsForRow(t, client, "Entities", rogueRowKey)
	for _, modType := range []string{"INSERT", "UPDATE", "DELETE"} {
		ev, ok := rogueDrifts[modType]
		if !ok {
			t.Fatalf("missing DriftEvent for rogue %s on %s; got %+v", modType, rogueRowKey, rogueDrifts)
		}
		if ev.ServerTransactionID == "" {
			t.Fatalf("expected non-empty ServerTransactionId for rogue %s", modType)
		}
	}

	// Verify composite-PK rogue write on EntityLinks was flagged with exact RowKey.
	linkDrifts := loadDriftEventsForRow(t, client, "EntityLinks", linkRowKey)
	if _, ok := linkDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for rogue composite-PK INSERT on %s; got %+v", linkRowKey, linkDrifts)
	}

	// Verify named-schema rogue write on app.Assets was flagged with canonical table name.
	assetDrifts := loadDriftEventsForRow(t, client, "app.Assets", rogueAssetRK)
	if _, ok := assetDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for rogue app.Assets INSERT on %s; got %+v", rogueAssetRK, assetDrifts)
	}

	// Verify 7-type composite PK rogue write on TypedItems was flagged with exact RowKeyTyped match.
	typedDrifts := loadDriftEventsForRow(t, client, "TypedItems", typedRK)
	if _, ok := typedDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for rogue TypedItems INSERT on %s; got %+v", typedRK, typedDrifts)
	}

	// Verify SidecarItems tracked write produced zero drift while rogue write was flagged.
	if got := loadDriftEventsForRow(t, client, "SidecarItems", sidecarTrackedRK); len(got) != 0 {
		t.Fatalf("tracked SidecarItems row unexpectedly flagged in retcon.DriftEvents: %+v", got)
	}
	sidecarDrifts := loadDriftEventsForRow(t, client, "SidecarItems", sidecarRogueRK)
	if _, ok := sidecarDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for rogue SidecarItems INSERT on %s; got %+v", sidecarRogueRK, sidecarDrifts)
	}

	// Verify retcon.StreamPartitions checkpointed root -> FINISHED and child partition(s) -> RUNNING.
	rootRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		ctx, store.TableStreamPartitions, spanner.Key{drift.DefaultStreamName, drift.RootPartitionToken}, []string{"State"},
	)
	if err != nil {
		t.Fatalf("read root StreamPartitions row: %v", err)
	}
	var rootState string
	if err := rootRow.Columns(&rootState); err != nil {
		t.Fatalf("scan root StreamPartitions state: %v", err)
	}
	if rootState != drift.PartitionStateFinished {
		t.Fatalf("root partition state = %q, want FINISHED after initial child partition split", rootState)
	}

	activeParts, err := st.LoadActivePartitions(ctx, drift.DefaultStreamName)
	if err != nil {
		t.Fatalf("LoadActivePartitions after Run 1: %v", err)
	}
	if len(activeParts) == 0 {
		t.Fatal("expected at least one active checkpointed child partition in StreamPartitions")
	}
	for _, p := range activeParts {
		if p.PartitionToken == drift.RootPartitionToken {
			t.Fatal("root partition should not remain active after splitting into child partitions")
		}
		if p.State != drift.PartitionStateRunning {
			t.Fatalf("child partition %q state = %q, want RUNNING", p.PartitionToken, p.State)
		}
	}

	// 4. Write one more rogue row AFTER endTs1 and verify a second Detector resumes from checkpoints.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("Entities", map[string]any{
			"EntityId": resumeEntID,
			"Label":    "Resumed Rogue",
			"AttrA":    "resume@example.com",
			"AttrB":    "ELEVATED",
		}),
	}); err != nil {
		t.Fatalf("post-checkpoint rogue INSERT: %v", err)
	}
	endTs2 := spannerNow(t, client)

	runCtx2, cancel2 := context.WithTimeout(ctx, 45*time.Second)
	defer cancel2()
	det2, err := drift.NewDetector(st, st, st, nil, businessPKs, drift.DetectorConfig{
		StreamName:      drift.DefaultStreamName,
		StartTimestamp:  startTs,
		EndTimestamp:    endTs2,
		HeartbeatMillis: 1000,
	})
	if err != nil {
		t.Fatalf("NewDetector 2: %v", err)
	}
	if err := det2.Run(runCtx2); err != nil {
		t.Fatalf("Detector Run 2 (resume): %v", err)
	}

	resumeDrifts := loadDriftEventsForRow(t, client, "Entities", resumeRowKey)
	if _, ok := resumeDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for resumed rogue INSERT on %s; got %+v", resumeRowKey, resumeDrifts)
	}
}
