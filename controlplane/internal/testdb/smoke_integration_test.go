//go:build integration

package testdb_test

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func TestSpannerSmokeWriteReadAndCatalog(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// Verify dynamic multi-schema INFORMATION_SCHEMA business-table discovery.
	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	for _, want := range []string{"Entities", "EntityLinks", "Records", "Embeddings", "app.Assets"} {
		if _, ok := catalog[want]; !ok {
			t.Fatalf("catalog missing expected business table %q", want)
		}
	}
	// Default-schema untracked tables and retcon.* tables must be excluded.
	for _, excluded := range []string{
		"Actions",
		"UntrackedNotes",
		"AgentSteps",
		store.TableAgentSteps,
		store.TableActions,
		store.TableTrackedTables,
		store.TableRowHeads,
	} {
		if _, ok := catalog[excluded]; ok {
			t.Fatalf("catalog should not include %q", excluded)
		}
	}

	// Verify named-schema app.Assets metadata.
	assets := catalog["app.Assets"]
	if assets.Schema != "app" || assets.RawName != "Assets" || assets.Name != "app.Assets" || assets.TrackingMode != store.TrackingModeInline {
		t.Fatalf("unexpected app.Assets catalog entry: schema=%q raw=%q name=%q mode=%q",
			assets.Schema, assets.RawName, assets.Name, assets.TrackingMode)
	}
	entities := catalog["Entities"]
	if entities.Schema != "" || entities.RawName != "Entities" || entities.Name != "Entities" || entities.TrackingMode != store.TrackingModeInline {
		t.Fatalf("unexpected Entities catalog entry: schema=%q raw=%q name=%q mode=%q",
			entities.Schema, entities.RawName, entities.Name, entities.TrackingMode)
	}

	// Verify default-schema Actions coexists with retcon.Actions with zero collision.
	userActionID := uuid.NewString()
	retconActionID := userActionID // identical PK across both schemas
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Actions", []string{"ActionId", "Note"}, []any{userActionID, "user table row"}),
	}); err != nil {
		t.Fatalf("insert default-schema Actions: %v", err)
	}
	t.Cleanup(func() {
		_, _ = client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Delete("Actions", spanner.Key{userActionID}),
		})
	})

	holdLong := int64(3600)
	actStep := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "smoke-agent",
		Actions: []testdb.ActionSpec{{
			ActionID:    retconActionID,
			ActionType:  "dispatch_webhook",
			Payload:     map[string]any{"k": "v"},
			HoldSeconds: &holdLong,
		}},
	})
	t.Cleanup(func() {
		_, _ = client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Ack(store.QueueAction, spanner.Key{retconActionID}, spanner.WithIgnoreNotFound(true)),
		})
	})

	userRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "Actions", spanner.Key{userActionID}, []string{"Note"})
	if err != nil {
		t.Fatalf("read default-schema Actions: %v", err)
	}
	var note string
	if err := userRow.Columns(&note); err != nil || note != "user table row" {
		t.Fatalf("default-schema Actions = (%q, %v), want ('user table row', nil)", note, err)
	}

	retconRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, store.TableActions, spanner.Key{retconActionID}, []string{"StepId", "ActionType"})
	if err != nil {
		t.Fatalf("read retcon.Actions: %v", err)
	}
	var gotStepID, gotActionType string
	if err := retconRow.Columns(&gotStepID, &gotActionType); err != nil || gotStepID != actStep.StepID || gotActionType != "dispatch_webhook" {
		t.Fatalf("retcon.Actions = (%q, %q, %v), want (%q, 'dispatch_webhook', nil)", gotStepID, gotActionType, err, actStep.StepID)
	}

	// Write a business row via testdb.Commit (matching the SDK lineage contract) and read it back.
	entID := "smoke-" + uuid.NewString()
	rowKey := store.MustRowKey(entID)

	res1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "smoke-agent",
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rowKey,
				Columns: map[string]any{
					"EntityId": entID,
					"Label":    "Smoke Entity",
					"AttrA":    "smoke@example.com",
					"AttrB":    "BASE",
				},
			},
		},
	})

	// Update the row in a second step and verify both current state and MVCC pre-image at C2 - 1µs.
	res2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "smoke-agent",
		RunID:      "run-" + res1.StepID,
		TurnSeq:    2,
		PrevStepID: res1.StepID,
		Reads: []testdb.ReadInput{
			{
				SourceStepID: res1.StepID,
				TableName:    "Entities",
				RowKey:       rowKey,
				SnapshotTs:   res1.CommitTs,
			},
		},
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rowKey,
				Columns: map[string]any{
					"EntityId": entID,
					"AttrB":    "ELEVATED",
				},
			},
		},
	})

	row, err := client.Single().ReadRow(ctx, "Entities", spanner.Key{entID}, []string{"AttrB", store.ColRetconStepID})
	if err != nil {
		t.Fatalf("read current entity: %v", err)
	}
	var attrB, stepID string
	if err := row.Columns(&attrB, &stepID); err != nil {
		t.Fatalf("scan current entity: %v", err)
	}
	if attrB != "ELEVATED" || stepID != res2.StepID {
		t.Fatalf("current row = (%q, %q), want (ELEVATED, %q)", attrB, stepID, res2.StepID)
	}

	preRow, err := client.Single().
		WithTimestampBound(spanner.ReadTimestamp(res2.CommitTs.Add(-time.Microsecond))).
		ReadRow(ctx, "Entities", spanner.Key{entID}, []string{"AttrB", store.ColRetconStepID})
	if err != nil {
		t.Fatalf("read pre-image entity: %v", err)
	}
	var preAttrB, preStepID string
	if err := preRow.Columns(&preAttrB, &preStepID); err != nil {
		t.Fatalf("scan pre-image entity: %v", err)
	}
	if preAttrB != "BASE" || preStepID != res1.StepID {
		t.Fatalf("pre-image row = (%q, %q), want (BASE, %q)", preAttrB, preStepID, res1.StepID)
	}
}
