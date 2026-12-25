//go:build integration

package resolve_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

// seedContainedIncident creates a CONTAINED incident and QuarantinedRows directly
// for testing resolve engine behavior against real Cloud Spanner.
func seedContainedIncident(
	t *testing.T,
	client *spanner.Client,
	flaggedStepID string,
	quarantinedSteps []string,
	rows map[rowKeyPair]time.Time,
) string {
	t.Helper()
	ctx := context.Background()
	incidentID := uuid.NewString()

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		muts := []*spanner.Mutation{
			spanner.InsertMap("Incidents", map[string]any{
				"IncidentId":    incidentID,
				"FlaggedStepId": flaggedStepID,
				"Reason":        "integration test",
				"FlaggedBy":     "tester",
				"Phase":         store.IncidentPhaseContained,
				"Sweeps":        int64(1),
				"CreatedAt":     spanner.CommitTimestamp,
				"ContainedAt":   spanner.CommitTimestamp,
			}),
		}
		for _, sid := range quarantinedSteps {
			muts = append(muts, spanner.UpdateMap("AgentSteps", map[string]any{
				"StepId":        sid,
				"Status":        store.StepStatusQuarantined,
				"IncidentId":    incidentID,
				"QuarantinedAt": spanner.CommitTimestamp,
			}))
		}
		for rk, poisonTs := range rows {
			muts = append(muts, spanner.InsertMap("QuarantinedRows", map[string]any{
				"TableName":  rk.table,
				"RowKey":     rk.rowKey,
				"IncidentId": incidentID,
				"PoisonTs":   poisonTs,
			}))
		}
		return txn.BufferWrite(muts)
	})
	if err != nil {
		t.Fatalf("seedContainedIncident: %v", err)
	}
	return incidentID
}

type rowKeyPair struct {
	table  string
	rowKey string
}

func readCustomer(t *testing.T, client *spanner.Client, id string) (found bool, tier, notes, stepID string) {
	t.Helper()
	row, err := client.Single().ReadRow(context.Background(), "Customers", spanner.Key{id}, []string{"Tier", "Notes", store.ColRetconStepID})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return false, "", "", ""
		}
		t.Fatalf("readCustomer(%s): %v", id, err)
	}
	var tierNS, notesNS, stepNS spanner.NullString
	if err := row.Columns(&tierNS, &notesNS, &stepNS); err != nil {
		t.Fatalf("scan customer(%s): %v", id, err)
	}
	return true, tierNS.StringVal, notesNS.StringVal, stepNS.StringVal
}

func readOrder(t *testing.T, client *spanner.Client, id string) (found bool, amount, discount int64, status, stepID string) {
	t.Helper()
	row, err := client.Single().ReadRow(context.Background(), "Orders", spanner.Key{id}, []string{"AmountCents", "DiscountPct", "Status", store.ColRetconStepID})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return false, 0, 0, "", ""
		}
		t.Fatalf("readOrder(%s): %v", id, err)
	}
	var amt, disc spanner.NullInt64
	var st, sid spanner.NullString
	if err := row.Columns(&amt, &disc, &st, &sid); err != nil {
		t.Fatalf("scan order(%s): %v", id, err)
	}
	return true, amt.Int64, disc.Int64, st.StringVal, sid.StringVal
}

func TestI6_I12_PreviewAndSurgicalUndo_InsertUpdateDeleteAndUntouched(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// Fresh IDs for this test.
	custUpdateID := "c-upd-" + uuid.NewString()[:8]
	custDeleteID := "c-del-" + uuid.NewString()[:8]
	custHealthyID := "c-ok-" + uuid.NewString()[:8]
	refundInsertID := "r-ins-" + uuid.NewString()[:8]
	memInsertID := "m-ins-" + uuid.NewString()[:8]

	rkCustUpd := store.MustRowKey(custUpdateID)
	rkCustDel := store.MustRowKey(custDeleteID)
	rkCustOk := store.MustRowKey(custHealthyID)
	rkRefund := store.MustRowKey(refundInsertID)
	rkMem := store.MustRowKey(memInsertID)

	// Seed clean rows (including an embedding vector to verify ARRAY<FLOAT32> MVCC handling).
	seed := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rkCustUpd,
				Columns: map[string]any{
					"CustomerId": custUpdateID,
					"Name":       "Alice",
					"Email":      "alice@example.com",
					"Tier":       "STANDARD",
					"Notes":      "initial",
				},
			},
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rkCustDel,
				Columns: map[string]any{
					"CustomerId": custDeleteID,
					"Name":       "Bob",
					"Email":      "bob@example.com",
					"Tier":       "STANDARD",
					"Notes":      "do not lose",
				},
			},
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rkCustOk,
				Columns: map[string]any{
					"CustomerId": custHealthyID,
					"Name":       "Carol",
					"Email":      "carol@example.com",
					"Tier":       "GOLD",
					"Notes":      "healthy outside cone",
				},
			},
		},
	})

	// Poison step: updates custUpdateID, deletes custDeleteID, inserts refundInsertID and AgentMemory with 768-dim vector.
	emb := make([]float32, 768)
	emb[0] = 0.5
	emb[767] = 0.25
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rkCustUpd,
				Columns: map[string]any{
					"CustomerId": custUpdateID,
					"Tier":       "VIP",
				},
			},
			{
				TableName: "Customers",
				Op:        store.OpDelete,
				RowKey:    rkCustDel,
				Key:       spanner.Key{custDeleteID},
			},
			{
				TableName: "Refunds",
				Op:        store.OpInsert,
				RowKey:    rkRefund,
				Columns: map[string]any{
					"RefundId":    refundInsertID,
					"OrderId":     "o-fake",
					"CustomerId":  custUpdateID,
					"AmountCents": int64(9900),
					"Status":      "ISSUED",
				},
			},
			{
				TableName: "AgentMemory",
				Op:        store.OpInsert,
				RowKey:    rkMem,
				Columns: map[string]any{
					"MemoryId":   memInsertID,
					"CustomerId": custUpdateID,
					"AgentId":    "agent-7",
					"Content":    "fake vip memory",
					"Embedding":  emb,
				},
			},
		},
	})

	cone := resolve.ConeInput{
		Steps: []string{poison.StepID},
		Rows: []resolve.RowTarget{
			{TableName: "Customers", RowKey: rkCustUpd, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Customers", RowKey: rkCustDel, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Refunds", RowKey: rkRefund, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "AgentMemory", RowKey: rkMem, CommitTimes: []time.Time{poison.CommitTs}},
		},
		Actions: []resolve.ActionPreview{
			{ActionID: "a1", StepID: poison.StepID, ActionType: "refund", CurrentStatus: store.ActionStatusPending},
			{ActionID: "a2", StepID: poison.StepID, ActionType: "refund", CurrentStatus: store.ActionStatusSent},
		},
	}

	// 1. Dry-run preview (I12) must compute exact plan and mutate NOTHING.
	ro := client.ReadOnlyTransaction()
	preview, err := resolve.PreviewFromCone(ctx, client, ro, poison.StepID, cone)
	ro.Close()
	if err != nil {
		t.Fatalf("PreviewFromCone: %v", err)
	}
	if preview.Summary.InsertsToDelete != 2 || preview.Summary.RowsToRestore != 1 || preview.Summary.DeletesToReinsert != 1 {
		t.Fatalf("unexpected preview summary: %+v", preview.Summary)
	}
	if preview.Summary.ActionsToCancel != 1 || preview.Summary.ActionsToCompensate != 1 {
		t.Fatalf("unexpected preview action summary: %+v", preview.Summary)
	}

	// Verify DB state is completely unchanged after preview (I12).
	if found, tier, _, _ := readCustomer(t, client, custUpdateID); !found || tier != "VIP" {
		t.Fatalf("I12 violated: preview mutated custUpdateID (found=%v tier=%q)", found, tier)
	}
	if found, _, _, _ := readCustomer(t, client, custDeleteID); found {
		t.Fatalf("I12 violated: preview reinserted custDeleteID")
	}
	if _, err := client.Single().ReadRow(ctx, "Refunds", spanner.Key{refundInsertID}, []string{"RefundId"}); err != nil {
		t.Fatalf("I12 violated: preview removed refundInsertID: %v", err)
	}

	// 2. Seed contained incident and execute surgical resolve (I6).
	incidentID := seedContainedIncident(t, client, poison.StepID, []string{poison.StepID}, map[rowKeyPair]time.Time{
		{table: "Customers", rowKey: rkCustUpd}: poison.CommitTs,
		{table: "Customers", rowKey: rkCustDel}: poison.CommitTs,
		{table: "Refunds", rowKey: rkRefund}:    poison.CommitTs,
		{table: "AgentMemory", rowKey: rkMem}:   poison.CommitTs,
	})

	res, err := resolve.ResolveFromCone(ctx, client, incidentID, cone, resolve.Options{})
	if err != nil {
		t.Fatalf("ResolveFromCone: %v", err)
	}
	if res.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Phase = %q, want RESOLVED", res.Phase)
	}
	if len(res.RetconSteps) != 1 {
		t.Fatalf("expected 1 RETCON step, got %v", res.RetconSteps)
	}

	// Preview plans should match resolve plans (same actions for every row).
	if len(res.Rows) != len(preview.Rows) {
		t.Fatalf("resolve rows len=%d != preview rows len=%d", len(res.Rows), len(preview.Rows))
	}
	for i := range preview.Rows {
		if res.Rows[i].TableName != preview.Rows[i].TableName ||
			res.Rows[i].RowKey != preview.Rows[i].RowKey ||
			res.Rows[i].Action != preview.Rows[i].Action {
			t.Errorf("row %d mismatch: resolve=%+v preview=%+v", i, res.Rows[i], preview.Rows[i])
		}
	}

	// Verify exact restoration (I6):
	// - Updated row restored to STANDARD with clean RETCON step ID.
	if found, tier, notes, sid := readCustomer(t, client, custUpdateID); !found || tier != "STANDARD" || notes != "initial" || sid != res.RetconSteps[0] {
		t.Fatalf("custUpdateID after resolve: found=%v tier=%q notes=%q stepID=%q (want retcon %q)", found, tier, notes, sid, res.RetconSteps[0])
	}
	// - Deleted row re-inserted with exact pre-image.
	if found, tier, notes, sid := readCustomer(t, client, custDeleteID); !found || tier != "STANDARD" || notes != "do not lose" || sid != res.RetconSteps[0] {
		t.Fatalf("custDeleteID after resolve: found=%v tier=%q notes=%q stepID=%q", found, tier, notes, sid)
	}
	// - Poisoned inserts deleted.
	if _, err := client.Single().ReadRow(ctx, "Refunds", spanner.Key{refundInsertID}, []string{"RefundId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("refundInsertID should be deleted, got err=%v", err)
	}
	if _, err := client.Single().ReadRow(ctx, "AgentMemory", spanner.Key{memInsertID}, []string{"MemoryId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("memInsertID should be deleted, got err=%v", err)
	}
	// - Healthy row outside cone completely untouched (same RetconStepId as seed, I6).
	if found, tier, notes, sid := readCustomer(t, client, custHealthyID); !found || tier != "GOLD" || notes != "healthy outside cone" || sid != seed.StepID {
		t.Fatalf("I6 violated: healthy row altered: found=%v tier=%q notes=%q stepID=%q (want %q)", found, tier, notes, sid, seed.StepID)
	}

	// Verify RETCON step lineage (D7) and QuarantinedRows.RestoredTs.
	var kind, agentID string
	stepRow, err := client.Single().ReadRow(ctx, "AgentSteps", spanner.Key{res.RetconSteps[0]}, []string{"Kind", "AgentId"})
	if err != nil {
		t.Fatalf("read RETCON step: %v", err)
	}
	if err := stepRow.Columns(&kind, &agentID); err != nil {
		t.Fatalf("scan RETCON step: %v", err)
	}
	if kind != store.StepKindRetcon || agentID != store.RetconAgentID {
		t.Fatalf("RETCON step = (%q, %q), want (%q, %q)", kind, agentID, store.StepKindRetcon, store.RetconAgentID)
	}

	// Verify re-running resolve is an idempotent no-op.
	res2, err := resolve.ResolveFromCone(ctx, client, incidentID, cone, resolve.Options{})
	if err != nil {
		t.Fatalf("second ResolveFromCone: %v", err)
	}
	if !res2.AlreadyFinal || res2.Phase != store.IncidentPhaseResolved || len(res2.RetconSteps) != 0 {
		t.Fatalf("expected idempotent no-op on rerun, got %+v", res2)
	}
}

func TestI7_D9_MergeOverlapRogueAndHumanReviewChoices(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// 1. Order with multiple contaminated writes + disjoint healthy edit in between -> MERGE.
	orderMergeID := "o-mrg-" + uuid.NewString()[:8]
	rkOrderMerge := store.MustRowKey(orderMergeID)
	// 2. Customer with overlapping healthy edit -> OVERLAP review -> keep_current.
	custKeepID := "c-keep-" + uuid.NewString()[:8]
	rkCustKeep := store.MustRowKey(custKeepID)
	// 3. Customer with rogue direct write on poisoned column -> OVERLAP review -> restore_base.
	custRogueID := "c-rogue-" + uuid.NewString()[:8]
	rkCustRogue := store.MustRowKey(custRogueID)
	// 4. Ticket inserted by poison, then edited by healthy step -> EDITED_INSERT -> restore_base (deletes row).
	ticketEditInsID := "t-edins-" + uuid.NewString()[:8]
	rkTicketEditIns := store.MustRowKey(ticketEditInsID)

	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Orders",
				Op:        store.OpInsert,
				RowKey:    rkOrderMerge,
				Columns: map[string]any{
					"OrderId":     orderMergeID,
					"CustomerId":  custKeepID,
					"AmountCents": int64(1000),
					"DiscountPct": int64(0),
					"Status":      "OPEN",
				},
			},
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rkCustKeep,
				Columns: map[string]any{
					"CustomerId": custKeepID,
					"Name":       "KeepUser",
					"Email":      "keep@example.com",
					"Tier":       "STANDARD",
					"Notes":      "base-note",
				},
			},
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rkCustRogue,
				Columns: map[string]any{
					"CustomerId": custRogueID,
					"Name":       "RogueUser",
					"Email":      "rogue@example.com",
					"Tier":       "STANDARD",
					"Notes":      "base-rogue",
				},
			},
		},
	})

	// Contaminated commit C1.
	poison1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{
				TableName: "Orders",
				Op:        store.OpUpdate,
				RowKey:    rkOrderMerge,
				Columns:   map[string]any{"OrderId": orderMergeID, "DiscountPct": int64(50)},
			},
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rkCustKeep,
				Columns:   map[string]any{"CustomerId": custKeepID, "Tier": "VIP"},
			},
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rkCustRogue,
				Columns:   map[string]any{"CustomerId": custRogueID, "Tier": "VIP"},
			},
			{
				TableName: "Tickets",
				Op:        store.OpInsert,
				RowKey:    rkTicketEditIns,
				Columns: map[string]any{
					"TicketId":   ticketEditInsID,
					"CustomerId": custKeepID,
					"Subject":    "poison ticket",
					"Body":       "body",
					"Status":     "OPEN",
					"Resolution": "",
				},
			},
		},
	})

	// Interleaved healthy edits:
	// - On orderMergeID: changes AmountCents (disjoint from poison1 DiscountPct and poison2 Status!).
	// - On custKeepID: human edits Tier to GOLD (overlaps poison1 Tier!).
	// - On ticketEditInsID: human edits Resolution (healthy edit on poisoned insert -> EDITED_INSERT).
	healthy := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{
				TableName: "Orders",
				Op:        store.OpUpdate,
				RowKey:    rkOrderMerge,
				Columns:   map[string]any{"OrderId": orderMergeID, "AmountCents": int64(2500)},
			},
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rkCustKeep,
				Columns:   map[string]any{"CustomerId": custKeepID, "Tier": "GOLD", "Notes": "verified by human"},
			},
			{
				TableName: "Tickets",
				Op:        store.OpUpdate,
				RowKey:    rkTicketEditIns,
				Columns:   map[string]any{"TicketId": ticketEditInsID, "Resolution": "human reviewed"},
			},
		},
	})

	// Second contaminated commit C2 on orderMergeID (changes Status -> REFUNDED).
	poison2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-8",
		Writes: []testdb.RowMutation{
			{
				TableName: "Orders",
				Op:        store.OpUpdate,
				RowKey:    rkOrderMerge,
				Columns:   map[string]any{"OrderId": orderMergeID, "Status": "REFUNDED"},
			},
		},
	})

	// Rogue direct Spanner mutation bypassing SDK on custRogueID (does NOT update RetconStepId!).
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("Customers", map[string]any{
			"CustomerId": custRogueID,
			"Tier":       "ENTERPRISE",
		}),
	}); err != nil {
		t.Fatalf("rogue direct write: %v", err)
	}

	cone := resolve.ConeInput{
		Steps: []string{poison1.StepID, poison2.StepID},
		Rows: []resolve.RowTarget{
			{TableName: "Orders", RowKey: rkOrderMerge, CommitTimes: []time.Time{poison1.CommitTs, poison2.CommitTs}},
			{TableName: "Customers", RowKey: rkCustKeep, CommitTimes: []time.Time{poison1.CommitTs}},
			{TableName: "Customers", RowKey: rkCustRogue, CommitTimes: []time.Time{poison1.CommitTs}},
			{TableName: "Tickets", RowKey: rkTicketEditIns, CommitTimes: []time.Time{poison1.CommitTs}},
		},
	}

	incidentID := seedContainedIncident(t, client, poison1.StepID, []string{poison1.StepID, poison2.StepID}, map[rowKeyPair]time.Time{
		{table: "Orders", rowKey: rkOrderMerge}:     poison1.CommitTs,
		{table: "Customers", rowKey: rkCustKeep}:    poison1.CommitTs,
		{table: "Customers", rowKey: rkCustRogue}:   poison1.CommitTs,
		{table: "Tickets", rowKey: rkTicketEditIns}: poison1.CommitTs,
	})

	res, err := resolve.ResolveFromCone(ctx, client, incidentID, cone, resolve.Options{})
	if err != nil {
		t.Fatalf("ResolveFromCone: %v", err)
	}
	if res.Phase != store.IncidentPhaseReview {
		t.Fatalf("Phase = %q, want REVIEW", res.Phase)
	}
	if res.OpenReviews != 3 {
		t.Fatalf("OpenReviews = %d, want 3", res.OpenReviews)
	}

	// Verify orderMergeID merged cleanly: DiscountPct=0, Status=OPEN (from base), AmountCents=2500 (from healthy)!
	if found, amt, disc, status, _ := readOrder(t, client, orderMergeID); !found || amt != 2500 || disc != 0 || status != "OPEN" {
		t.Fatalf("I7 merge failed on orderMergeID: found=%v amt=%d disc=%d status=%q", found, amt, disc, status)
	}

	// Verify overlapping/edited-insert rows were NOT overwritten!
	if found, tier, notes, sid := readCustomer(t, client, custKeepID); !found || tier != "GOLD" || notes != "verified by human" || sid != healthy.StepID {
		t.Fatalf("I7 violated: custKeepID was overwritten: found=%v tier=%q notes=%q sid=%q", found, tier, notes, sid)
	}
	if found, tier, _, _ := readCustomer(t, client, custRogueID); !found || tier != "ENTERPRISE" {
		t.Fatalf("I7 violated: rogue write on custRogueID was overwritten: found=%v tier=%q", found, tier)
	}

	// Verify ListReviews returns all 3 OPEN review items with accurate reasons and conflict columns.
	items, err := resolve.ListReviews(ctx, client, incidentID)
	if err != nil {
		t.Fatalf("ListReviews: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("ListReviews len = %d, want 3", len(items))
	}
	byKey := make(map[string]resolve.ReviewItem, len(items))
	for _, it := range items {
		byKey[it.TableName+":"+it.RowKey] = it
	}
	if it := byKey["Customers:"+rkCustKeep]; it.Reason != store.ReviewReasonOverlap || !reflect.DeepEqual(it.ConflictColumns, []string{"Tier"}) {
		t.Fatalf("unexpected review for custKeep: %+v", it)
	}
	if it := byKey["Customers:"+rkCustRogue]; it.Reason != store.ReviewReasonOverlap || !reflect.DeepEqual(it.ConflictColumns, []string{"Tier"}) {
		t.Fatalf("unexpected review for custRogue: %+v", it)
	}
	if it := byKey["Tickets:"+rkTicketEditIns]; it.Reason != store.ReviewReasonEditedInsert || !reflect.DeepEqual(it.ConflictColumns, []string{"Resolution"}) {
		t.Fatalf("unexpected review for ticketEditIns: %+v", it)
	}

	// Resolve 1: keep_current on custKeepID -> incident still REVIEW, row untouched.
	rr1, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Customers",
		RowKey:     rkCustKeep,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "alice-ops",
	})
	if err != nil {
		t.Fatalf("ResolveReview keep_current: %v", err)
	}
	if rr1.IncidentPhase != store.IncidentPhaseReview {
		t.Fatalf("after 1/3 reviews, phase = %q, want REVIEW", rr1.IncidentPhase)
	}
	if found, tier, notes, _ := readCustomer(t, client, custKeepID); !found || tier != "GOLD" || notes != "verified by human" {
		t.Fatalf("keep_current unexpectedly changed custKeepID: found=%v tier=%q notes=%q", found, tier, notes)
	}

	// Resolve 2: restore_base on custRogueID -> restores STANDARD + base-rogue via RETCON step.
	rr2, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Customers",
		RowKey:     rkCustRogue,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "alice-ops",
	})
	if err != nil {
		t.Fatalf("ResolveReview restore_base (overlap): %v", err)
	}
	if rr2.IncidentPhase != store.IncidentPhaseReview || rr2.RetconStepID == "" {
		t.Fatalf("unexpected rr2: %+v", rr2)
	}
	if found, tier, notes, sid := readCustomer(t, client, custRogueID); !found || tier != "STANDARD" || notes != "base-rogue" || sid != rr2.RetconStepID {
		t.Fatalf("restore_base on custRogueID failed: found=%v tier=%q notes=%q sid=%q", found, tier, notes, sid)
	}

	// Resolve 3 (final): restore_base on EDITED_INSERT ticket -> deletes ticket and transitions incident to RESOLVED!
	rr3, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Tickets",
		RowKey:     rkTicketEditIns,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "alice-ops",
	})
	if err != nil {
		t.Fatalf("ResolveReview restore_base (edited_insert): %v", err)
	}
	if rr3.IncidentPhase != store.IncidentPhaseResolved || rr3.RetconStepID == "" {
		t.Fatalf("expected final review to transition incident to RESOLVED, got %+v", rr3)
	}
	if _, err := client.Single().ReadRow(ctx, "Tickets", spanner.Key{ticketEditInsID}, []string{"TicketId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("restore_base on EDITED_INSERT should delete ticket, got err=%v", err)
	}

	// Idempotent re-application of same choice succeeds without error.
	rr3Again, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Tickets",
		RowKey:     rkTicketEditIns,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "alice-ops",
	})
	if err != nil || !rr3Again.AlreadyResolved {
		t.Fatalf("expected idempotent AlreadyResolved on retry, got (%+v, %v)", rr3Again, err)
	}
}

func TestI8_ResumeMidResolveCompletesCleanly(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	c1 := "c-res1-" + uuid.NewString()[:8]
	c2 := "c-res2-" + uuid.NewString()[:8]
	c3 := "c-res3-" + uuid.NewString()[:8]
	rk1, rk2, rk3 := store.MustRowKey(c1), store.MustRowKey(c2), store.MustRowKey(c3)

	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "Customers", Op: store.OpInsert, RowKey: rk1, Columns: map[string]any{"CustomerId": c1, "Name": "U1", "Email": "1@e.com", "Tier": "STANDARD"}},
			{TableName: "Customers", Op: store.OpInsert, RowKey: rk2, Columns: map[string]any{"CustomerId": c2, "Name": "U2", "Email": "2@e.com", "Tier": "STANDARD"}},
			{TableName: "Customers", Op: store.OpInsert, RowKey: rk3, Columns: map[string]any{"CustomerId": c3, "Name": "U3", "Email": "3@e.com", "Tier": "STANDARD"}},
		},
	})

	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{TableName: "Customers", Op: store.OpUpdate, RowKey: rk1, Columns: map[string]any{"CustomerId": c1, "Tier": "VIP"}},
			{TableName: "Customers", Op: store.OpUpdate, RowKey: rk2, Columns: map[string]any{"CustomerId": c2, "Tier": "VIP"}},
			{TableName: "Customers", Op: store.OpUpdate, RowKey: rk3, Columns: map[string]any{"CustomerId": c3, "Tier": "VIP"}},
		},
	})

	cone := resolve.ConeInput{
		Steps: []string{poison.StepID},
		Rows: []resolve.RowTarget{
			{TableName: "Customers", RowKey: rk1, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Customers", RowKey: rk2, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Customers", RowKey: rk3, CommitTimes: []time.Time{poison.CommitTs}},
		},
	}

	incidentID := seedContainedIncident(t, client, poison.StepID, []string{poison.StepID}, map[rowKeyPair]time.Time{
		{table: "Customers", rowKey: rk1}: poison.CommitTs,
		{table: "Customers", rowKey: rk2}: poison.CommitTs,
		{table: "Customers", rowKey: rk3}: poison.CommitTs,
	})

	// Simulate coordinator crash after batch 0 (1 row per batch).
	simulatedCrash := errors.New("simulated coordinator crash mid-resolve")
	_, err := resolve.ResolveFromCone(ctx, client, incidentID, cone, resolve.Options{
		BatchSize: 1,
		AfterBatchHook: func(batchIndex int) error {
			if batchIndex == 0 {
				return simulatedCrash
			}
			return nil
		},
	})
	if !errors.Is(err, simulatedCrash) {
		t.Fatalf("expected simulated crash error, got %v", err)
	}

	// Verify incident is left in RESOLVING phase with 1 row restored and 2 remaining.
	var phase string
	row, err := client.Single().ReadRow(ctx, "Incidents", spanner.Key{incidentID}, []string{"Phase"})
	if err != nil {
		t.Fatalf("read incident phase: %v", err)
	}
	if err := row.Columns(&phase); err != nil {
		t.Fatalf("scan phase: %v", err)
	}
	if phase != store.IncidentPhaseResolving {
		t.Fatalf("Phase after crash = %q, want RESOLVING", phase)
	}

	// Resume from scratch with fresh ResolveFromCone call (I8).
	resumed, err := resolve.ResolveFromCone(ctx, client, incidentID, cone, resolve.Options{BatchSize: 1})
	if err != nil {
		t.Fatalf("resume ResolveFromCone: %v", err)
	}
	if resumed.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Phase after resume = %q, want RESOLVED", resumed.Phase)
	}
	// Only the 2 remaining rows should have been processed on resume (batch 0 row was skipped).
	if len(resumed.Rows) != 2 {
		t.Fatalf("expected 2 remaining rows processed on resume, got %d", len(resumed.Rows))
	}

	// All 3 customers must now be STANDARD.
	for _, cid := range []string{c1, c2, c3} {
		if found, tier, _, _ := readCustomer(t, client, cid); !found || tier != "STANDARD" {
			t.Fatalf("customer %s after resume: found=%v tier=%q, want STANDARD", cid, found, tier)
		}
	}
}

func TestI7_SameValueCleanWriteAfterPoisonRoutesToReview(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	custID := "c-sameval-" + uuid.NewString()[:8]
	ticketID := "t-sameval-" + uuid.NewString()[:8]
	rkCust := store.MustRowKey(custID)
	rkTicket := store.MustRowKey(ticketID)

	// 1. Seed initial clean customer row (ticket does not exist yet).
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpInsert,
				RowKey:    rkCust,
				Columns: map[string]any{
					"CustomerId": custID,
					"Name":       "SameValUser",
					"Email":      "sameval@example.com",
					"Tier":       "STANDARD",
					"Notes":      "initial",
				},
			},
		},
	})

	// 2. Poison updates custID Tier -> "VIP" and inserts ticketID.
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rkCust,
				Columns:   map[string]any{"CustomerId": custID, "Tier": "VIP"},
			},
			{
				TableName: "Tickets",
				Op:        store.OpInsert,
				RowKey:    rkTicket,
				Columns: map[string]any{
					"TicketId":   ticketID,
					"CustomerId": custID,
					"Subject":    "vip upgrade",
					"Body":       "auto",
					"Status":     "OPEN",
					"Resolution": "approved",
				},
			},
		},
	})

	// 3. A clean human step (outside the cone) deliberately writes the EXACT SAME values
	//    on both rows (zero column diff against poison, but recorded in RowWrites with CommitTs > C1!).
	human := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{
				TableName: "Customers",
				Op:        store.OpUpdate,
				RowKey:    rkCust,
				Columns:   map[string]any{"CustomerId": custID, "Tier": "VIP"},
			},
			{
				TableName: "Tickets",
				Op:        store.OpUpdate,
				RowKey:    rkTicket,
				Columns:   map[string]any{"TicketId": ticketID, "Resolution": "approved"},
			},
		},
	})

	// 4. Dry-run preview (via real BlastRadius) must route BOTH rows to REVIEW (I7, I12).
	preview, err := resolve.Preview(ctx, client, poison.StepID)
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Summary.ReviewsRequired != 2 || preview.Summary.RowsToRestore != 0 || preview.Summary.InsertsToDelete != 0 {
		t.Fatalf("expected 2 reviews from same-value clean writes in preview, got summary=%+v rows=%+v", preview.Summary, preview.Rows)
	}

	// 5. Contain & resolve must route BOTH rows to REVIEW instead of silently reverting/deleting (I7).
	incidentID := seedContainedIncident(t, client, poison.StepID, []string{poison.StepID}, map[rowKeyPair]time.Time{
		{table: "Customers", rowKey: rkCust}: poison.CommitTs,
		{table: "Tickets", rowKey: rkTicket}: poison.CommitTs,
	})
	res, err := resolve.Resolve(ctx, client, incidentID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Phase != store.IncidentPhaseReview || res.OpenReviews != 2 {
		t.Fatalf("expected REVIEW with 2 open reviews, got phase=%q open=%d", res.Phase, res.OpenReviews)
	}

	// Verify neither row was silently reverted or deleted (I7).
	if found, tier, _, sid := readCustomer(t, client, custID); !found || tier != "VIP" || sid != human.StepID {
		t.Fatalf("I7 violated: same-value clean write on custID was reverted: found=%v tier=%q sid=%q (want human %q)", found, tier, sid, human.StepID)
	}
	if _, err := client.Single().ReadRow(ctx, "Tickets", spanner.Key{ticketID}, []string{"TicketId"}); err != nil {
		t.Fatalf("I7 violated: same-value clean write on ticketID was deleted: %v", err)
	}

	// Verify ReviewItems have OVERLAP (ConflictColumns=["Tier"]) and EDITED_INSERT.
	items, err := resolve.ListReviews(ctx, client, incidentID)
	if err != nil {
		t.Fatalf("ListReviews: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("ListReviews len = %d, want 2", len(items))
	}
	byTable := make(map[string]resolve.ReviewItem, len(items))
	for _, it := range items {
		byTable[it.TableName] = it
	}
	if it := byTable["Customers"]; it.Reason != store.ReviewReasonOverlap || !reflect.DeepEqual(it.ConflictColumns, []string{"Tier"}) {
		t.Fatalf("unexpected Customers review: %+v", it)
	}
	if it := byTable["Tickets"]; it.Reason != store.ReviewReasonEditedInsert {
		t.Fatalf("unexpected Tickets review: %+v", it)
	}

	// Resolve both reviews with keep_current -> incident reaches RESOLVED with both rows intact.
	if _, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Customers",
		RowKey:     rkCust,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "ops-reviewer",
	}); err != nil {
		t.Fatalf("ResolveReview Customers: %v", err)
	}
	rrFinal, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Tickets",
		RowKey:     rkTicket,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil {
		t.Fatalf("ResolveReview Tickets: %v", err)
	}
	if rrFinal.IncidentPhase != store.IncidentPhaseResolved {
		t.Fatalf("expected RESOLVED after resolving both reviews, got %q", rrFinal.IncidentPhase)
	}
}
