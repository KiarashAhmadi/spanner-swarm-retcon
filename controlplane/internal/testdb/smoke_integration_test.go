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

	// Verify dynamic INFORMATION_SCHEMA business-table discovery.
	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	for _, want := range []string{"Customers", "CustomerLinks", "Tickets", "Orders", "Refunds", "AgentMemory"} {
		if _, ok := catalog[want]; !ok {
			t.Fatalf("catalog missing expected business table %q", want)
		}
	}
	if _, ok := catalog["AgentSteps"]; ok {
		t.Fatal("catalog should not include non-business table AgentSteps")
	}

	// Write a business row via testdb.Commit (matching the SDK lineage contract) and read it back.
	custID := "smoke-" + uuid.NewString()
	rowKey := store.MustRowKey(custID)

	res1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "smoke-agent",
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rowKey,
				Columns: map[string]any{
					"CustomerId": custID,
					"Name":       "Smoke User",
					"Email":      "smoke@example.com",
					"Tier":       "STANDARD",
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
				TableName:    "Customers",
				RowKey:       rowKey,
				SnapshotTs:   res1.CommitTs,
			},
		},
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rowKey,
				Columns: map[string]any{
					"CustomerId": custID,
					"Tier":       "VIP",
				},
			},
		},
	})

	row, err := client.Single().ReadRow(ctx, "Customers", spanner.Key{custID}, []string{"Tier", "RetconStepId"})
	if err != nil {
		t.Fatalf("read current customer: %v", err)
	}
	var tier, stepID string
	if err := row.Columns(&tier, &stepID); err != nil {
		t.Fatalf("scan current customer: %v", err)
	}
	if tier != "VIP" || stepID != res2.StepID {
		t.Fatalf("current row = (%q, %q), want (VIP, %q)", tier, stepID, res2.StepID)
	}

	preRow, err := client.Single().
		WithTimestampBound(spanner.ReadTimestamp(res2.CommitTs.Add(-time.Microsecond))).
		ReadRow(ctx, "Customers", spanner.Key{custID}, []string{"Tier", "RetconStepId"})
	if err != nil {
		t.Fatalf("read pre-image customer: %v", err)
	}
	var preTier, preStepID string
	if err := preRow.Columns(&preTier, &preStepID); err != nil {
		t.Fatalf("scan pre-image customer: %v", err)
	}
	if preTier != "STANDARD" || preStepID != res1.StepID {
		t.Fatalf("pre-image row = (%q, %q), want (STANDARD, %q)", preTier, preStepID, res1.StepID)
	}
}
