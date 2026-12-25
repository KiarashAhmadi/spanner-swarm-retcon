//go:build integration

package drift_test

import (
	"context"
	"testing"
	"time"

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
		      FROM DriftEvents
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

	// Clear StreamPartitions for RetconChanges before starting this bounded test
	// so root partition starts fresh at startTs.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("StreamPartitions", spanner.KeyRange{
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
	if len(businessPKs["Customers"]) != 1 || businessPKs["Customers"][0] != "CustomerId" {
		t.Fatalf("unexpected Customers PKs from catalog: %v", businessPKs["Customers"])
	}

	startTs := spannerNow(t, client)

	sdkCustID := "cust-sdk-" + uuid.NewString()
	sdkRowKey := store.MustRowKey(sdkCustID)
	rogueCustID := "cust-rogue-" + uuid.NewString()
	rogueRowKey := store.MustRowKey(rogueCustID)
	resumeCustID := "cust-resume-" + uuid.NewString()
	resumeRowKey := store.MustRowKey(resumeCustID)

	// 1. SDK-style tracked INSERT via testdb.Commit (writes RowWrites).
	testdb.Commit(t, client, testdb.StepSpec{
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    sdkRowKey,
				Columns: map[string]any{
					"CustomerId": sdkCustID,
					"Name":       "SDK Customer",
					"Email":      "sdk@example.com",
					"Tier":       "STANDARD",
				},
			},
		},
	})

	// 2. Coordinator RETCON recovery write using store.RetconStep (D7; writes RowWrites).
	retconStepID := uuid.NewString()
	_, err = client.ReadWriteTransaction(ctx, func(_ context.Context, txn *spanner.ReadWriteTransaction) error {
		muts := store.RetconStep(retconStepID, "inc-drift-test", []store.Write{
			{TableName: "Customers", RowKey: sdkRowKey, Op: store.OpUpdate},
		})
		muts = append(muts, spanner.UpdateMap("Customers", map[string]any{
			"CustomerId":            sdkCustID,
			"Tier":                  "GOLD",
			store.ColRetconStepID:   retconStepID,
			store.ColRetconCommitTs: spanner.CommitTimestamp,
		}))
		return txn.BufferWrite(muts)
	})
	if err != nil {
		t.Fatalf("commit RETCON recovery write: %v", err)
	}

	// 3. Rogue direct INSERT, UPDATE, and DELETE bypassing RowWrites (single PK + composite PK).
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("Customers", map[string]any{
			"CustomerId": rogueCustID,
			"Name":       "Rogue User",
			"Email":      "rogue@example.com",
			"Tier":       "VIP",
		}),
	}); err != nil {
		t.Fatalf("rogue INSERT: %v", err)
	}
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("Customers", map[string]any{
			"CustomerId": rogueCustID,
			"Tier":       "SUPER_VIP",
		}),
	}); err != nil {
		t.Fatalf("rogue UPDATE: %v", err)
	}
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("Customers", spanner.Key{rogueCustID}),
	}); err != nil {
		t.Fatalf("rogue DELETE: %v", err)
	}

	linkTargetID := "cust-link-" + uuid.NewString()
	linkRowKey := store.MustRowKey(sdkCustID, linkTargetID)
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertMap("CustomerLinks", map[string]any{
			"CustomerId":       sdkCustID,
			"LinkedCustomerId": linkTargetID,
			"Relation":         "FAMILY",
		}),
	}); err != nil {
		t.Fatalf("rogue composite-PK INSERT: %v", err)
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
	if got := loadDriftEventsForRow(t, client, "Customers", sdkRowKey); len(got) != 0 {
		t.Fatalf("SDK/RETCON tracked row unexpectedly flagged in DriftEvents: %+v", got)
	}

	// Verify rogue INSERT, UPDATE, DELETE were ALL flagged.
	rogueDrifts := loadDriftEventsForRow(t, client, "Customers", rogueRowKey)
	for _, modType := range []string{"INSERT", "UPDATE", "DELETE"} {
		ev, ok := rogueDrifts[modType]
		if !ok {
			t.Fatalf("missing DriftEvent for rogue %s on %s; got %+v", modType, rogueRowKey, rogueDrifts)
		}
		if ev.ServerTransactionID == "" {
			t.Fatalf("expected non-empty ServerTransactionId for rogue %s", modType)
		}
	}

	// Verify composite-PK rogue write on CustomerLinks was flagged with exact RowKey.
	linkDrifts := loadDriftEventsForRow(t, client, "CustomerLinks", linkRowKey)
	if _, ok := linkDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for rogue composite-PK INSERT on %s; got %+v", linkRowKey, linkDrifts)
	}

	// Verify StreamPartitions checkpointed root -> FINISHED and child partition(s) -> RUNNING.
	rootRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		ctx, "StreamPartitions", spanner.Key{drift.DefaultStreamName, drift.RootPartitionToken}, []string{"State"},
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
		spanner.InsertMap("Customers", map[string]any{
			"CustomerId": resumeCustID,
			"Name":       "Resumed Rogue",
			"Email":      "resume@example.com",
			"Tier":       "VIP",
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

	resumeDrifts := loadDriftEventsForRow(t, client, "Customers", resumeRowKey)
	if _, ok := resumeDrifts["INSERT"]; !ok {
		t.Fatalf("missing DriftEvent for resumed rogue INSERT on %s; got %+v", resumeRowKey, resumeDrifts)
	}
}
