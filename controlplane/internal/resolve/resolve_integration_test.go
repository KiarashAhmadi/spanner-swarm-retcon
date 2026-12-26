//go:build integration

package resolve_test

import (
	"context"
	"errors"
	"math/big"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

// seedContainedIncident creates a CONTAINED incident and retcon.QuarantinedRows
// directly for testing resolve engine behavior against real Cloud Spanner.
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
			spanner.InsertMap(store.TableIncidents, map[string]any{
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
			muts = append(muts, spanner.UpdateMap(store.TableAgentSteps, map[string]any{
				"StepId":        sid,
				"Status":        store.StepStatusQuarantined,
				"IncidentId":    incidentID,
				"QuarantinedAt": spanner.CommitTimestamp,
			}))
		}
		for rk, poisonTs := range rows {
			muts = append(muts, spanner.InsertMap(store.TableQuarantinedRows, map[string]any{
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

func readEntity(t *testing.T, client *spanner.Client, id string) (found bool, attrB, notes, stepID string) {
	t.Helper()
	row, err := client.Single().ReadRow(context.Background(), "Entities", spanner.Key{id}, []string{"AttrB", "Notes", store.ColRetconStepID})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return false, "", "", ""
		}
		t.Fatalf("readEntity(%s): %v", id, err)
	}
	var attrBNS, notesNS, stepNS spanner.NullString
	if err := row.Columns(&attrBNS, &notesNS, &stepNS); err != nil {
		t.Fatalf("scan entity(%s): %v", id, err)
	}
	return true, attrBNS.StringVal, notesNS.StringVal, stepNS.StringVal
}

func readRecord(t *testing.T, client *spanner.Client, id string) (found bool, amount, score int64, state, stepID string) {
	t.Helper()
	row, err := client.Single().ReadRow(context.Background(), "Records", spanner.Key{id}, []string{"Amount", "Score", "State", store.ColRetconStepID})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return false, 0, 0, "", ""
		}
		t.Fatalf("readRecord(%s): %v", id, err)
	}
	var amt, sc spanner.NullInt64
	var st, sid spanner.NullString
	if err := row.Columns(&amt, &sc, &st, &sid); err != nil {
		t.Fatalf("scan record(%s): %v", id, err)
	}
	return true, amt.Int64, sc.Int64, st.StringVal, sid.StringVal
}

func TestI6_I12_PreviewAndSurgicalUndo_InsertUpdateDeleteAndUntouched(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// Fresh IDs for this test.
	entUpdateID := "e-upd-" + uuid.NewString()[:8]
	entDeleteID := "e-del-" + uuid.NewString()[:8]
	entHealthyID := "e-ok-" + uuid.NewString()[:8]
	recInsertID := "r-ins-" + uuid.NewString()[:8]
	embInsertID := "m-ins-" + uuid.NewString()[:8]

	rkEntUpd := store.MustRowKey(entUpdateID)
	rkEntDel := store.MustRowKey(entDeleteID)
	rkEntOk := store.MustRowKey(entHealthyID)
	rkRec := store.MustRowKey(recInsertID)
	rkEmb := store.MustRowKey(embInsertID)

	// Seed clean rows (including an embedding vector to verify ARRAY<FLOAT32> MVCC handling).
	seed := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkEntUpd,
				Columns: map[string]any{
					"EntityId": entUpdateID,
					"Label":    "Alpha",
					"AttrA":    "alpha@example.com",
					"AttrB":    "BASE",
					"Notes":    "initial",
				},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkEntDel,
				Columns: map[string]any{
					"EntityId": entDeleteID,
					"Label":    "Beta",
					"AttrA":    "beta@example.com",
					"AttrB":    "BASE",
					"Notes":    "do not lose",
				},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkEntOk,
				Columns: map[string]any{
					"EntityId": entHealthyID,
					"Label":    "Gamma",
					"AttrA":    "gamma@example.com",
					"AttrB":    "TIER_B",
					"Notes":    "healthy outside cone",
				},
			},
		},
	})

	// Poison step: updates entUpdateID, deletes entDeleteID, inserts recInsertID and Embeddings with 768-dim vector.
	emb := make([]float32, 768)
	emb[0] = 0.5
	emb[767] = 0.25
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkEntUpd,
				Columns: map[string]any{
					"EntityId": entUpdateID,
					"AttrB":    "ELEVATED",
				},
			},
			{
				TableName: "Entities",
				Op:        store.OpDelete,
				RowKey:    rkEntDel,
				Key:       spanner.Key{entDeleteID},
			},
			{
				TableName: "Records",
				Op:        store.OpInsert,
				RowKey:    rkRec,
				Columns: map[string]any{
					"RecordId": recInsertID,
					"EntityId": entUpdateID,
					"Amount":   int64(9900),
					"Score":    int64(0),
					"State":    "COMMITTED",
				},
			},
			{
				TableName: "Embeddings",
				Op:        store.OpInsert,
				RowKey:    rkEmb,
				Columns: map[string]any{
					"EmbeddingId": embInsertID,
					"EntityId":    entUpdateID,
					"OwnerId":     "agent-7",
					"Content":     "invalid vector note",
					"Embedding":   emb,
				},
			},
		},
	})

	cone := resolve.ConeInput{
		Steps: []string{poison.StepID},
		Rows: []resolve.RowTarget{
			{TableName: "Entities", RowKey: rkEntUpd, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Entities", RowKey: rkEntDel, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Records", RowKey: rkRec, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Embeddings", RowKey: rkEmb, CommitTimes: []time.Time{poison.CommitTs}},
		},
		Actions: []resolve.ActionPreview{
			{ActionID: "a1", StepID: poison.StepID, ActionType: "dispatch_webhook", CurrentStatus: store.ActionStatusPending},
			{ActionID: "a2", StepID: poison.StepID, ActionType: "dispatch_webhook", CurrentStatus: store.ActionStatusSent},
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
	if found, attrB, _, _ := readEntity(t, client, entUpdateID); !found || attrB != "ELEVATED" {
		t.Fatalf("I12 violated: preview mutated entUpdateID (found=%v attrB=%q)", found, attrB)
	}
	if found, _, _, _ := readEntity(t, client, entDeleteID); found {
		t.Fatalf("I12 violated: preview reinserted entDeleteID")
	}
	if _, err := client.Single().ReadRow(ctx, "Records", spanner.Key{recInsertID}, []string{"RecordId"}); err != nil {
		t.Fatalf("I12 violated: preview removed recInsertID: %v", err)
	}

	// 2. Seed contained incident and execute surgical resolve (I6).
	incidentID := seedContainedIncident(t, client, poison.StepID, []string{poison.StepID}, map[rowKeyPair]time.Time{
		{table: "Entities", rowKey: rkEntUpd}: poison.CommitTs,
		{table: "Entities", rowKey: rkEntDel}: poison.CommitTs,
		{table: "Records", rowKey: rkRec}:     poison.CommitTs,
		{table: "Embeddings", rowKey: rkEmb}:  poison.CommitTs,
	})

	res, err := resolve.ResolveFromCone(ctx, client, incidentID, cone, resolve.Options{})
	if err != nil {
		t.Fatalf("ResolveFromCone: %v", err)
	}
	if res.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Phase = %q, want RESOLVED", res.Phase)
	}
	// Strict 3-phase topological batching emits 1 RETCON step per active phase:
	// [0] REINSERT (entDeleteID), [1] RESTORE (entUpdateID), [2] DELETE (recInsertID, embInsertID).
	if len(res.RetconSteps) != 3 {
		t.Fatalf("expected 3 RETCON steps (one per undo phase), got %v", res.RetconSteps)
	}

	// Preview plans should match resolve plans (same actions for every row, regardless of phase ordering).
	if len(res.Rows) != len(preview.Rows) {
		t.Fatalf("resolve rows len=%d != preview rows len=%d", len(res.Rows), len(preview.Rows))
	}
	resByRow := make(map[rowKeyPair]resolve.RowPlan, len(res.Rows))
	for _, r := range res.Rows {
		resByRow[rowKeyPair{table: r.TableName, rowKey: r.RowKey}] = r
	}
	for _, p := range preview.Rows {
		got, ok := resByRow[rowKeyPair{table: p.TableName, rowKey: p.RowKey}]
		if !ok || got.Action != p.Action {
			t.Errorf("row (%s, %s) mismatch: resolve=%+v preview=%+v", p.TableName, p.RowKey, got, p)
		}
	}

	// Verify exact restoration (I6):
	// - Updated row restored to BASE with Phase-2 RESTORE RETCON step ID.
	if found, attrB, notes, sid := readEntity(t, client, entUpdateID); !found || attrB != "BASE" || notes != "initial" || sid != res.RetconSteps[1] {
		t.Fatalf("entUpdateID after resolve: found=%v attrB=%q notes=%q stepID=%q (want retcon %q)", found, attrB, notes, sid, res.RetconSteps[1])
	}
	// - Deleted row re-inserted with exact pre-image and Phase-1 REINSERT RETCON step ID.
	if found, attrB, notes, sid := readEntity(t, client, entDeleteID); !found || attrB != "BASE" || notes != "do not lose" || sid != res.RetconSteps[0] {
		t.Fatalf("entDeleteID after resolve: found=%v attrB=%q notes=%q stepID=%q (want retcon %q)", found, attrB, notes, sid, res.RetconSteps[0])
	}
	// - Poisoned inserts deleted.
	if _, err := client.Single().ReadRow(ctx, "Records", spanner.Key{recInsertID}, []string{"RecordId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("recInsertID should be deleted, got err=%v", err)
	}
	if _, err := client.Single().ReadRow(ctx, "Embeddings", spanner.Key{embInsertID}, []string{"EmbeddingId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("embInsertID should be deleted, got err=%v", err)
	}
	// - Healthy row outside cone completely untouched (same RetconStepId as seed, I6).
	if found, attrB, notes, sid := readEntity(t, client, entHealthyID); !found || attrB != "TIER_B" || notes != "healthy outside cone" || sid != seed.StepID {
		t.Fatalf("I6 violated: healthy row altered: found=%v attrB=%q notes=%q stepID=%q (want %q)", found, attrB, notes, sid, seed.StepID)
	}

	// Verify RETCON step lineage (D7) for all 3 phase steps.
	for i, stepID := range res.RetconSteps {
		var kind, agentID string
		stepRow, err := client.Single().ReadRow(ctx, store.TableAgentSteps, spanner.Key{stepID}, []string{"Kind", "AgentId"})
		if err != nil {
			t.Fatalf("read RETCON step %d (%s): %v", i, stepID, err)
		}
		if err := stepRow.Columns(&kind, &agentID); err != nil {
			t.Fatalf("scan RETCON step %d (%s): %v", i, stepID, err)
		}
		if kind != store.StepKindRetcon || agentID != store.RetconAgentID {
			t.Fatalf("RETCON step %d = (%q, %q), want (%q, %q)", i, kind, agentID, store.StepKindRetcon, store.RetconAgentID)
		}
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

	// 1. Record with multiple contaminated writes + disjoint healthy edit in between -> MERGE.
	recMergeID := "r-mrg-" + uuid.NewString()[:8]
	rkRecMerge := store.MustRowKey(recMergeID)
	// 2. Entity with overlapping healthy edit -> OVERLAP review -> keep_current.
	entKeepID := "e-keep-" + uuid.NewString()[:8]
	rkEntKeep := store.MustRowKey(entKeepID)
	// 3. Entity with rogue direct write on poisoned column -> OVERLAP review -> restore_base.
	entRogueID := "e-rogue-" + uuid.NewString()[:8]
	rkEntRogue := store.MustRowKey(entRogueID)
	// 4. Record inserted by poison, then edited by healthy step -> EDITED_INSERT -> restore_base (deletes row).
	recEditInsID := "r-edins-" + uuid.NewString()[:8]
	rkRecEditIns := store.MustRowKey(recEditInsID)

	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Records",
				Op:        store.OpInsert,
				RowKey:    rkRecMerge,
				Columns: map[string]any{
					"RecordId": recMergeID,
					"EntityId": entKeepID,
					"Amount":   int64(1000),
					"Score":    int64(0),
					"State":    "OPEN",
				},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkEntKeep,
				Columns: map[string]any{
					"EntityId": entKeepID,
					"Label":    "KeepEntity",
					"AttrA":    "keep@example.com",
					"AttrB":    "BASE",
					"Notes":    "base-note",
				},
			},
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkEntRogue,
				Columns: map[string]any{
					"EntityId": entRogueID,
					"Label":    "RogueEntity",
					"AttrA":    "rogue@example.com",
					"AttrB":    "BASE",
					"Notes":    "base-rogue",
				},
			},
		},
	})

	// Contaminated commit C1.
	poison1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{
				TableName: "Records",
				Op:        store.OpUpdate,
				RowKey:    rkRecMerge,
				Columns:   map[string]any{"RecordId": recMergeID, "Score": int64(50)},
			},
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkEntKeep,
				Columns:   map[string]any{"EntityId": entKeepID, "AttrB": "ELEVATED"},
			},
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkEntRogue,
				Columns:   map[string]any{"EntityId": entRogueID, "AttrB": "ELEVATED"},
			},
			{
				TableName: "Records",
				Op:        store.OpInsert,
				RowKey:    rkRecEditIns,
				Columns: map[string]any{
					"RecordId": recEditInsID,
					"EntityId": entKeepID,
					"State":    "OPEN",
					"Body":     "",
				},
			},
		},
	})

	// Interleaved healthy edits:
	// - On recMergeID: changes Amount (disjoint from poison1 Score and poison2 State!).
	// - On entKeepID: human edits AttrB to TIER_B (overlaps poison1 AttrB!).
	// - On recEditInsID: human edits Body (healthy edit on poisoned insert -> EDITED_INSERT).
	healthy := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{
				TableName: "Records",
				Op:        store.OpUpdate,
				RowKey:    rkRecMerge,
				Columns:   map[string]any{"RecordId": recMergeID, "Amount": int64(2500)},
			},
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkEntKeep,
				Columns:   map[string]any{"EntityId": entKeepID, "AttrB": "TIER_B", "Notes": "verified by human"},
			},
			{
				TableName: "Records",
				Op:        store.OpUpdate,
				RowKey:    rkRecEditIns,
				Columns:   map[string]any{"RecordId": recEditInsID, "Body": "human reviewed"},
			},
		},
	})

	// Second contaminated commit C2 on recMergeID (changes State -> REVERTED).
	poison2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-8",
		Writes: []testdb.RowMutation{
			{
				TableName: "Records",
				Op:        store.OpUpdate,
				RowKey:    rkRecMerge,
				Columns:   map[string]any{"RecordId": recMergeID, "State": "REVERTED"},
			},
		},
	})

	// Rogue direct Spanner mutation bypassing SDK on entRogueID (does NOT update RetconStepId!).
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("Entities", map[string]any{
			"EntityId": entRogueID,
			"AttrB":    "TIER_D",
		}),
	}); err != nil {
		t.Fatalf("rogue direct write: %v", err)
	}

	cone := resolve.ConeInput{
		Steps: []string{poison1.StepID, poison2.StepID},
		Rows: []resolve.RowTarget{
			{TableName: "Records", RowKey: rkRecMerge, CommitTimes: []time.Time{poison1.CommitTs, poison2.CommitTs}},
			{TableName: "Entities", RowKey: rkEntKeep, CommitTimes: []time.Time{poison1.CommitTs}},
			{TableName: "Entities", RowKey: rkEntRogue, CommitTimes: []time.Time{poison1.CommitTs}},
			{TableName: "Records", RowKey: rkRecEditIns, CommitTimes: []time.Time{poison1.CommitTs}},
		},
	}

	incidentID := seedContainedIncident(t, client, poison1.StepID, []string{poison1.StepID, poison2.StepID}, map[rowKeyPair]time.Time{
		{table: "Records", rowKey: rkRecMerge}:   poison1.CommitTs,
		{table: "Entities", rowKey: rkEntKeep}:   poison1.CommitTs,
		{table: "Entities", rowKey: rkEntRogue}:  poison1.CommitTs,
		{table: "Records", rowKey: rkRecEditIns}: poison1.CommitTs,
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

	// Verify recMergeID merged cleanly: Score=0, State=OPEN (from base), Amount=2500 (from healthy)!
	if found, amt, sc, state, _ := readRecord(t, client, recMergeID); !found || amt != 2500 || sc != 0 || state != "OPEN" {
		t.Fatalf("I7 merge failed on recMergeID: found=%v amt=%d score=%d state=%q", found, amt, sc, state)
	}

	// Verify overlapping/edited-insert rows were NOT overwritten!
	if found, attrB, notes, sid := readEntity(t, client, entKeepID); !found || attrB != "TIER_B" || notes != "verified by human" || sid != healthy.StepID {
		t.Fatalf("I7 violated: entKeepID was overwritten: found=%v attrB=%q notes=%q sid=%q", found, attrB, notes, sid)
	}
	if found, attrB, _, _ := readEntity(t, client, entRogueID); !found || attrB != "TIER_D" {
		t.Fatalf("I7 violated: rogue write on entRogueID was overwritten: found=%v attrB=%q", found, attrB)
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
	if it := byKey["Entities:"+rkEntKeep]; it.Reason != store.ReviewReasonOverlap || !reflect.DeepEqual(it.ConflictColumns, []string{"AttrB"}) {
		t.Fatalf("unexpected review for entKeep: %+v", it)
	}
	if it := byKey["Entities:"+rkEntRogue]; it.Reason != store.ReviewReasonOverlap || !reflect.DeepEqual(it.ConflictColumns, []string{"AttrB"}) {
		t.Fatalf("unexpected review for entRogue: %+v", it)
	}
	if it := byKey["Records:"+rkRecEditIns]; it.Reason != store.ReviewReasonEditedInsert || !reflect.DeepEqual(it.ConflictColumns, []string{"Body"}) {
		t.Fatalf("unexpected review for recEditIns: %+v", it)
	}

	// Resolve 1: keep_current on entKeepID -> incident still REVIEW, row untouched.
	rr1, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Entities",
		RowKey:     rkEntKeep,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil {
		t.Fatalf("ResolveReview keep_current: %v", err)
	}
	if rr1.IncidentPhase != store.IncidentPhaseReview {
		t.Fatalf("after 1/3 reviews, phase = %q, want REVIEW", rr1.IncidentPhase)
	}
	if found, attrB, notes, _ := readEntity(t, client, entKeepID); !found || attrB != "TIER_B" || notes != "verified by human" {
		t.Fatalf("keep_current unexpectedly changed entKeepID: found=%v attrB=%q notes=%q", found, attrB, notes)
	}

	// Resolve 2: restore_base on entRogueID -> restores BASE + base-rogue via RETCON step.
	rr2, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Entities",
		RowKey:     rkEntRogue,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil {
		t.Fatalf("ResolveReview restore_base (overlap): %v", err)
	}
	if rr2.IncidentPhase != store.IncidentPhaseReview || rr2.RetconStepID == "" {
		t.Fatalf("unexpected rr2: %+v", rr2)
	}
	if found, attrB, notes, sid := readEntity(t, client, entRogueID); !found || attrB != "BASE" || notes != "base-rogue" || sid != rr2.RetconStepID {
		t.Fatalf("restore_base on entRogueID failed: found=%v attrB=%q notes=%q sid=%q", found, attrB, notes, sid)
	}

	// Resolve 3 (final): restore_base on EDITED_INSERT record -> deletes record and transitions incident to RESOLVED!
	rr3, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Records",
		RowKey:     rkRecEditIns,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil {
		t.Fatalf("ResolveReview restore_base (edited_insert): %v", err)
	}
	if rr3.IncidentPhase != store.IncidentPhaseResolved || rr3.RetconStepID == "" {
		t.Fatalf("expected final review to transition incident to RESOLVED, got %+v", rr3)
	}
	if _, err := client.Single().ReadRow(ctx, "Records", spanner.Key{recEditInsID}, []string{"RecordId"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("restore_base on EDITED_INSERT should delete record, got err=%v", err)
	}

	// Idempotent re-application of same choice succeeds without error.
	rr3Again, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Records",
		RowKey:     rkRecEditIns,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil || !rr3Again.AlreadyResolved {
		t.Fatalf("expected idempotent AlreadyResolved on retry, got (%+v, %v)", rr3Again, err)
	}
}

func TestI8_ResumeMidResolveCompletesCleanly(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	e1 := "e-res1-" + uuid.NewString()[:8]
	e2 := "e-res2-" + uuid.NewString()[:8]
	e3 := "e-res3-" + uuid.NewString()[:8]
	rk1, rk2, rk3 := store.MustRowKey(e1), store.MustRowKey(e2), store.MustRowKey(e3)

	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpInsert, RowKey: rk1, Columns: map[string]any{"EntityId": e1, "Label": "U1", "AttrA": "1@e.com", "AttrB": "BASE"}},
			{TableName: "Entities", Op: store.OpInsert, RowKey: rk2, Columns: map[string]any{"EntityId": e2, "Label": "U2", "AttrA": "2@e.com", "AttrB": "BASE"}},
			{TableName: "Entities", Op: store.OpInsert, RowKey: rk3, Columns: map[string]any{"EntityId": e3, "Label": "U3", "AttrA": "3@e.com", "AttrB": "BASE"}},
		},
	})

	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rk1, Columns: map[string]any{"EntityId": e1, "AttrB": "ELEVATED"}},
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rk2, Columns: map[string]any{"EntityId": e2, "AttrB": "ELEVATED"}},
			{TableName: "Entities", Op: store.OpUpdate, RowKey: rk3, Columns: map[string]any{"EntityId": e3, "AttrB": "ELEVATED"}},
		},
	})

	cone := resolve.ConeInput{
		Steps: []string{poison.StepID},
		Rows: []resolve.RowTarget{
			{TableName: "Entities", RowKey: rk1, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Entities", RowKey: rk2, CommitTimes: []time.Time{poison.CommitTs}},
			{TableName: "Entities", RowKey: rk3, CommitTimes: []time.Time{poison.CommitTs}},
		},
	}

	incidentID := seedContainedIncident(t, client, poison.StepID, []string{poison.StepID}, map[rowKeyPair]time.Time{
		{table: "Entities", rowKey: rk1}: poison.CommitTs,
		{table: "Entities", rowKey: rk2}: poison.CommitTs,
		{table: "Entities", rowKey: rk3}: poison.CommitTs,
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
	row, err := client.Single().ReadRow(ctx, store.TableIncidents, spanner.Key{incidentID}, []string{"Phase"})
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

	// All 3 entities must now be BASE.
	for _, eid := range []string{e1, e2, e3} {
		if found, attrB, _, _ := readEntity(t, client, eid); !found || attrB != "BASE" {
			t.Fatalf("entity %s after resume: found=%v attrB=%q, want BASE", eid, found, attrB)
		}
	}
}

func TestI7_SameValueCleanWriteAfterPoisonRoutesToReview(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	entID := "e-sameval-" + uuid.NewString()[:8]
	recID := "r-sameval-" + uuid.NewString()[:8]
	rkEnt := store.MustRowKey(entID)
	rkRec := store.MustRowKey(recID)

	// 1. Seed initial clean entity row (record does not exist yet).
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpInsert,
				RowKey:    rkEnt,
				Columns: map[string]any{
					"EntityId": entID,
					"Label":    "SameValEntity",
					"AttrA":    "sameval@example.com",
					"AttrB":    "BASE",
					"Notes":    "initial",
				},
			},
		},
	})

	// 2. Poison updates entID AttrB -> "ELEVATED" and inserts recID.
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-7",
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkEnt,
				Columns:   map[string]any{"EntityId": entID, "AttrB": "ELEVATED"},
			},
			{
				TableName: "Records",
				Op:        store.OpInsert,
				RowKey:    rkRec,
				Columns: map[string]any{
					"RecordId": recID,
					"EntityId": entID,
					"State":    "OPEN",
					"Body":     "approved",
				},
			},
		},
	})

	// 3. A clean human step (outside the cone) deliberately writes the EXACT SAME values
	//    on both rows (zero column diff against poison, but recorded in retcon.RowWrites with CommitTs > C1!).
	human := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{
				TableName: "Entities",
				Op:        store.OpUpdate,
				RowKey:    rkEnt,
				Columns:   map[string]any{"EntityId": entID, "AttrB": "ELEVATED"},
			},
			{
				TableName: "Records",
				Op:        store.OpUpdate,
				RowKey:    rkRec,
				Columns:   map[string]any{"RecordId": recID, "Body": "approved"},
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
		{table: "Entities", rowKey: rkEnt}: poison.CommitTs,
		{table: "Records", rowKey: rkRec}:  poison.CommitTs,
	})
	res, err := resolve.Resolve(ctx, client, incidentID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Phase != store.IncidentPhaseReview || res.OpenReviews != 2 {
		t.Fatalf("expected REVIEW with 2 open reviews, got phase=%q open=%d", res.Phase, res.OpenReviews)
	}

	// Verify neither row was silently reverted or deleted (I7).
	if found, attrB, _, sid := readEntity(t, client, entID); !found || attrB != "ELEVATED" || sid != human.StepID {
		t.Fatalf("I7 violated: same-value clean write on entID was reverted: found=%v attrB=%q sid=%q (want human %q)", found, attrB, sid, human.StepID)
	}
	if _, err := client.Single().ReadRow(ctx, "Records", spanner.Key{recID}, []string{"RecordId"}); err != nil {
		t.Fatalf("I7 violated: same-value clean write on recID was deleted: %v", err)
	}

	// Verify retcon.ReviewItems have OVERLAP (ConflictColumns=["AttrB"]) and EDITED_INSERT.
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
	if it := byTable["Entities"]; it.Reason != store.ReviewReasonOverlap || !reflect.DeepEqual(it.ConflictColumns, []string{"AttrB"}) {
		t.Fatalf("unexpected Entities review: %+v", it)
	}
	if it := byTable["Records"]; it.Reason != store.ReviewReasonEditedInsert {
		t.Fatalf("unexpected Records review: %+v", it)
	}

	// Resolve both reviews with keep_current -> incident reaches RESOLVED with both rows intact.
	if _, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Entities",
		RowKey:     rkEnt,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "ops-reviewer",
	}); err != nil {
		t.Fatalf("ResolveReview Entities: %v", err)
	}
	rrFinal, err := resolve.ResolveReview(ctx, client, incidentID, resolve.ResolveReviewRequest{
		TableName:  "Records",
		RowKey:     rkRec,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil {
		t.Fatalf("ResolveReview Records: %v", err)
	}
	if rrFinal.IncidentPhase != store.IncidentPhaseResolved {
		t.Fatalf("expected RESOLVED after resolving both reviews, got %q", rrFinal.IncidentPhase)
	}
}

func mustNumeric(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("invalid numeric literal %q", s)
	}
	return r
}

func TestM6_2_I4_I5_I6_I7_I12_UniversalPKTypes_ContainResolveAndMerge(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	pkTypes := []string{"UUID", "TIMESTAMP", "DATE", "BYTES", "BOOL", "INT64", "STRING"}
	baseUUID := uuid.New()
	healthyUUID := uuid.New()
	d := civil.Date{Year: 2026, Month: time.December, Day: 26}
	tsMerge := time.Date(2026, 12, 26, 12, 0, 0, 123_456_789, time.UTC)
	tsIns := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	tsHealthy := time.Date(2026, 12, 26, 13, 30, 0, 500_000_000, time.UTC)

	bytesMerge := []byte{0xde, 0xad, 0xbe, 0xef}
	bytesEmpty := []byte{}
	bytesHealthy := []byte{0x01, 0x02, 0x03}
	binPK := append([]byte{0xff, 0x00, 0xab, 0xcd}, baseUUID[:6]...)

	rkMerge, err := store.RowKeyTyped([]any{baseUUID, tsMerge, d, bytesMerge, true, int64(-42), "merge"}, pkTypes)
	if err != nil {
		t.Fatalf("RowKeyTyped rkMerge: %v", err)
	}
	rkIns, err := store.RowKeyTyped([]any{baseUUID, tsIns, d, bytesEmpty, false, int64(0), "ins"}, pkTypes)
	if err != nil {
		t.Fatalf("RowKeyTyped rkIns: %v", err)
	}
	rkHealthy, err := store.RowKeyTyped([]any{healthyUUID, tsHealthy, d, bytesHealthy, true, int64(9007199254740993), "ok"}, pkTypes)
	if err != nil {
		t.Fatalf("RowKeyTyped rkHealthy: %v", err)
	}
	rkBin, err := store.RowKeyTyped([]any{binPK}, []string{"BYTES"})
	if err != nil {
		t.Fatalf("RowKeyTyped rkBin: %v", err)
	}

	// 1. Seed initial clean TypedItems (merge + healthy) and BinaryKeys rows.
	seed := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "TypedItems",
				Op:        store.OpInsert,
				RowKey:    rkMerge,
				Columns: map[string]any{
					"KeyUuid": baseUUID, "KeyTs": tsMerge, "KeyDate": d, "KeyBytes": bytesMerge,
					"KeyBool": true, "KeyInt": int64(-42), "KeyStr": "merge",
					"Payload": "base", "Amount": mustNumeric(t, "100.50"),
				},
			},
			{
				TableName: "TypedItems",
				Op:        store.OpInsert,
				RowKey:    rkHealthy,
				Columns: map[string]any{
					"KeyUuid": healthyUUID, "KeyTs": tsHealthy, "KeyDate": d, "KeyBytes": bytesHealthy,
					"KeyBool": true, "KeyInt": int64(9007199254740993), "KeyStr": "ok",
					"Payload": "healthy", "Amount": mustNumeric(t, "10.25"),
				},
			},
			{
				TableName: "BinaryKeys",
				Op:        store.OpInsert,
				RowKey:    rkBin,
				Columns:   map[string]any{"KeyBytes": binPK, "Label": "orig"},
			},
		},
	})

	// 2. Poison step updates TypedItems[merge].Payload, inserts TypedItems[ins], and updates BinaryKeys[binPK].Label.
	holdLong := int64(600)
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-typed",
		Writes: []testdb.RowMutation{
			{
				TableName: "TypedItems",
				Op:        store.OpUpdate,
				RowKey:    rkMerge,
				Columns: map[string]any{
					"KeyUuid": baseUUID, "KeyTs": tsMerge, "KeyDate": d, "KeyBytes": bytesMerge,
					"KeyBool": true, "KeyInt": int64(-42), "KeyStr": "merge",
					"Payload": "poisoned",
				},
			},
			{
				TableName: "TypedItems",
				Op:        store.OpInsert,
				RowKey:    rkIns,
				Columns: map[string]any{
					"KeyUuid": baseUUID, "KeyTs": tsIns, "KeyDate": d, "KeyBytes": bytesEmpty,
					"KeyBool": false, "KeyInt": int64(0), "KeyStr": "ins",
					"Payload": "bad-insert", "Amount": mustNumeric(t, "999.99"),
				},
			},
			{
				TableName: "BinaryKeys",
				Op:        store.OpUpdate,
				RowKey:    rkBin,
				Columns:   map[string]any{"KeyBytes": binPK, "Label": "bad"},
			},
		},
		Actions: []testdb.ActionSpec{{
			ActionType:  "dispatch_webhook",
			Payload:     map[string]any{"k": "v"},
			HoldSeconds: &holdLong,
		}},
	})

	// 3. Disjoint healthy update on TypedItems[merge].Amount (NUMERIC) -> 3-way merge (I7).
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{{
			TableName: "TypedItems",
			Op:        store.OpUpdate,
			RowKey:    rkMerge,
			Columns: map[string]any{
				"KeyUuid": baseUUID, "KeyTs": tsMerge, "KeyDate": d, "KeyBytes": bytesMerge,
				"KeyBool": true, "KeyInt": int64(-42), "KeyStr": "merge",
				"Amount": mustNumeric(t, "250.75"),
			},
		}},
	})

	// 4. Dry-run preview (I12): 1 merge + 1 delete + 1 restore, 1 action to cancel, zero mutations.
	preview, err := resolve.Preview(ctx, client, poison.StepID)
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Summary.RowsToMerge != 1 || preview.Summary.InsertsToDelete != 1 || preview.Summary.RowsToRestore != 1 || preview.Summary.ActionsToCancel != 1 {
		t.Fatalf("unexpected preview summary: %+v", preview.Summary)
	}

	// 5. Contain via contain.Runner (I4, I5).
	inc, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poison.StepID,
		Reason:    "m6.2 universal pk test",
		FlaggedBy: "test-op",
	})
	if err != nil {
		t.Fatalf("FlagAndContain: %v", err)
	}
	if inc.Phase != store.IncidentPhaseContained {
		t.Fatalf("Phase = %q, want CONTAINED", inc.Phase)
	}

	// 6. Resolve (MVCC undo + 3-way merge across all 7 PK types + NUMERIC).
	res, err := resolve.Resolve(ctx, client, inc.IncidentID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Phase = %q, want RESOLVED", res.Phase)
	}

	// Verify TypedItems[merge] restored Payload="base" while preserving healthy NUMERIC Amount=250.75 (I7).
	mergeKey := spanner.Key{baseUUID, tsMerge, d, bytesMerge, true, int64(-42), "merge"}
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "TypedItems", mergeKey, []string{"Payload", "Amount", store.ColRetconStepID})
	if err != nil {
		t.Fatalf("read TypedItems[merge]: %v", err)
	}
	var payload, sid string
	var amt spanner.NullNumeric
	if err := row.Columns(&payload, &amt, &sid); err != nil {
		t.Fatalf("scan TypedItems[merge]: %v", err)
	}
	if payload != "base" || !amt.Valid || amt.Numeric.Cmp(mustNumeric(t, "250.75")) != 0 {
		t.Fatalf("I7 merge failed on TypedItems[merge]: payload=%q amount=%s valid=%v", payload, amt.Numeric.FloatString(2), amt.Valid)
	}

	// Verify TypedItems[ins] (empty BYTES PK) was deleted.
	insKey := spanner.Key{baseUUID, tsIns, d, bytesEmpty, false, int64(0), "ins"}
	if _, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "TypedItems", insKey, []string{"Payload"}); spanner.ErrCode(err) != codes.NotFound {
		t.Fatalf("expected TypedItems[ins] deleted, got err=%v", err)
	}

	// Verify BinaryKeys[binPK] restored to "orig".
	bRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "BinaryKeys", spanner.Key{binPK}, []string{"Label"})
	if err != nil {
		t.Fatalf("read BinaryKeys[binPK]: %v", err)
	}
	var bLabel string
	if err := bRow.Columns(&bLabel); err != nil || bLabel != "orig" {
		t.Fatalf("BinaryKeys[binPK] = (%q, %v), want ('orig', nil)", bLabel, err)
	}

	// Verify healthy TypedItems row untouched (I6).
	hKey := spanner.Key{healthyUUID, tsHealthy, d, bytesHealthy, true, int64(9007199254740993), "ok"}
	hRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "TypedItems", hKey, []string{"Payload", "Amount", store.ColRetconStepID})
	if err != nil {
		t.Fatalf("read TypedItems[healthy]: %v", err)
	}
	var hPayload, hSID string
	var hAmt spanner.NullNumeric
	if err := hRow.Columns(&hPayload, &hAmt, &hSID); err != nil {
		t.Fatalf("scan TypedItems[healthy]: %v", err)
	}
	if hPayload != "healthy" || !hAmt.Valid || hAmt.Numeric.Cmp(mustNumeric(t, "10.25")) != 0 || hSID != seed.StepID {
		t.Fatalf("I6 violated on TypedItems[healthy]: (%q, %s, %q), want ('healthy', 10.25, %q)", hPayload, hAmt.Numeric.FloatString(2), hSID, seed.StepID)
	}
}

func rowExists(t *testing.T, client *spanner.Client, table string, key spanner.Key, col string) bool {
	t.Helper()
	_, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(context.Background(), table, key, []string{col})
	if err == nil {
		return true
	}
	if spanner.ErrCode(err) == codes.NotFound {
		return false
	}
	t.Fatalf("read %s(%v): %v", table, key, err)
	return false
}

func TestM6_3_I6_I7_I8_I12_InterleavedUndoAndCascadeSafety(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	uid := uuid.NewString()[:8]

	// --- A. Poison insert of AParents + ZChildrenNoAction + ZChildrenCascade deleted cleanly (BatchSize=1) ---
	pClean := "p-clean-" + uid
	rkPClean := store.MustRowKey(pClean)
	rkCNoAct := store.MustRowKey(pClean, "c1")
	rkCCasc := store.MustRowKey(pClean, "c2")

	poisonIns := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-ilv-a",
		Writes: []testdb.RowMutation{
			{TableName: "AParents", Op: store.OpInsert, RowKey: rkPClean, Columns: map[string]any{"ParentId": pClean, "Name": "bad-parent"}},
			{TableName: "ZChildrenNoAction", Op: store.OpInsert, RowKey: rkCNoAct, Columns: map[string]any{"ParentId": pClean, "ChildId": "c1", "Val": "bad-1"}},
			{TableName: "ZChildrenCascade", Op: store.OpInsert, RowKey: rkCCasc, Columns: map[string]any{"ParentId": pClean, "ChildId": "c2", "Val": "bad-2"}},
		},
	})

	prev, err := resolve.Preview(ctx, client, poisonIns.StepID)
	if err != nil {
		t.Fatalf("Preview(A): %v", err)
	}
	if prev.Summary.InsertsToDelete != 3 {
		t.Fatalf("Preview(A) summary = %+v, want InsertsToDelete=3", prev.Summary)
	}
	if !rowExists(t, client, "AParents", spanner.Key{pClean}, "ParentId") {
		t.Fatal("I12 violated: preview deleted AParents row")
	}

	incA, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonIns.StepID, Reason: "m6.3-a", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(A): %v", err)
	}
	resA, err := resolve.ResolveWithOptions(ctx, client, incA.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil {
		t.Fatalf("Resolve(A): %v", err)
	}
	if resA.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(A) phase = %q, want RESOLVED", resA.Phase)
	}
	if rowExists(t, client, "AParents", spanner.Key{pClean}, "ParentId") ||
		rowExists(t, client, "ZChildrenNoAction", spanner.Key{pClean, "c1"}, "ChildId") ||
		rowExists(t, client, "ZChildrenCascade", spanner.Key{pClean, "c2"}, "ChildId") {
		t.Fatal("expected all 3 interleaved rows deleted in subcase A")
	}

	// --- B. Poison insert of parent + healthy child in ZChildrenCascade -> REFERENTIAL_CONFLICT, healthy child survives (I6, I7) ---
	pHealthy := "p-hc-" + uid
	rkPHealthy := store.MustRowKey(pHealthy)
	rkHealthyChild := store.MustRowKey(pHealthy, "hc1")

	poisonB := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-ilv-b",
		Writes: []testdb.RowMutation{
			{TableName: "AParents", Op: store.OpInsert, RowKey: rkPHealthy, Columns: map[string]any{"ParentId": pHealthy, "Name": "parent-with-healthy-child"}},
		},
	})
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{TableName: "ZChildrenCascade", Op: store.OpInsert, RowKey: rkHealthyChild, Columns: map[string]any{"ParentId": pHealthy, "ChildId": "hc1", "Val": "keep-me"}},
		},
	})

	incB, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonB.StepID, Reason: "m6.3-b", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(B): %v", err)
	}
	resB, err := resolve.Resolve(ctx, client, incB.IncidentID)
	if err != nil {
		t.Fatalf("Resolve(B): %v", err)
	}
	if resB.Phase != store.IncidentPhaseReview || resB.OpenReviews != 1 {
		t.Fatalf("Resolve(B) = (phase=%q, open=%d), want (REVIEW, 1)", resB.Phase, resB.OpenReviews)
	}
	revsB, err := resolve.ListReviews(ctx, client, incB.IncidentID)
	if err != nil || len(revsB) != 1 || revsB[0].TableName != "AParents" || revsB[0].Reason != store.ReviewReasonReferentialConflict {
		t.Fatalf("ListReviews(B) = (%+v, %v), want single REFERENTIAL_CONFLICT on AParents", revsB, err)
	}
	if !rowExists(t, client, "ZChildrenCascade", spanner.Key{pHealthy, "hc1"}, "ChildId") {
		t.Fatal("I6/I7 violated: healthy ON DELETE CASCADE child was destroyed")
	}

	// --- C. Poison insert of parent + poisoned child edited by healthy step (EDITED_INSERT) -> transitive REFERENTIAL_CONFLICT ---
	pEdited := "p-ed-" + uid
	rkPEdited := store.MustRowKey(pEdited)
	rkCEdited := store.MustRowKey(pEdited, "ce1")

	poisonC := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-ilv-c",
		Writes: []testdb.RowMutation{
			{TableName: "AParents", Op: store.OpInsert, RowKey: rkPEdited, Columns: map[string]any{"ParentId": pEdited, "Name": "parent-ed"}},
			{TableName: "ZChildrenCascade", Op: store.OpInsert, RowKey: rkCEdited, Columns: map[string]any{"ParentId": pEdited, "ChildId": "ce1", "Val": "bad"}},
		},
	})
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{TableName: "ZChildrenCascade", Op: store.OpUpdate, RowKey: rkCEdited, Columns: map[string]any{"ParentId": pEdited, "ChildId": "ce1", "Val": "human-edited"}},
		},
	})

	incC, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonC.StepID, Reason: "m6.3-c", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(C): %v", err)
	}
	resC, err := resolve.ResolveWithOptions(ctx, client, incC.IncidentID, resolve.Options{BatchSize: 10})
	if err != nil {
		t.Fatalf("Resolve(C): %v", err)
	}
	if resC.Phase != store.IncidentPhaseReview || resC.OpenReviews != 2 {
		t.Fatalf("Resolve(C) = (phase=%q, open=%d), want (REVIEW, 2)", resC.Phase, resC.OpenReviews)
	}
	revsC, err := resolve.ListReviews(ctx, client, incC.IncidentID)
	if err != nil {
		t.Fatalf("ListReviews(C): %v", err)
	}
	byTblC := map[string]resolve.ReviewItem{}
	for _, r := range revsC {
		byTblC[r.TableName] = r
	}
	if byTblC["ZChildrenCascade"].Reason != store.ReviewReasonEditedInsert ||
		byTblC["AParents"].Reason != store.ReviewReasonReferentialConflict {
		t.Fatalf("unexpected transitive reviews in subcase C: %+v", revsC)
	}
	if !rowExists(t, client, "ZChildrenCascade", spanner.Key{pEdited, "ce1"}, "ChildId") {
		t.Fatal("I7 violated: edited child in ZChildrenCascade was cascade-deleted")
	}

	// --- D. Poison delete of parent + children -> parent reinserted before children (BatchSize=1) ---
	pDel := "p-del-" + uid
	rkPDel := store.MustRowKey(pDel)
	rkCD1 := store.MustRowKey(pDel, "d1")
	rkCD2 := store.MustRowKey(pDel, "d2")

	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "AParents", Op: store.OpInsert, RowKey: rkPDel, Columns: map[string]any{"ParentId": pDel, "Name": "orig-parent"}},
			{TableName: "ZChildrenNoAction", Op: store.OpInsert, RowKey: rkCD1, Columns: map[string]any{"ParentId": pDel, "ChildId": "d1", "Val": "orig-1"}},
			{TableName: "ZChildrenCascade", Op: store.OpInsert, RowKey: rkCD2, Columns: map[string]any{"ParentId": pDel, "ChildId": "d2", "Val": "orig-2"}},
		},
	})
	poisonD := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-ilv-d",
		Writes: []testdb.RowMutation{
			{TableName: "ZChildrenNoAction", Op: store.OpDelete, RowKey: rkCD1, Key: spanner.Key{pDel, "d1"}},
			{TableName: "ZChildrenCascade", Op: store.OpDelete, RowKey: rkCD2, Key: spanner.Key{pDel, "d2"}},
			{TableName: "AParents", Op: store.OpDelete, RowKey: rkPDel, Key: spanner.Key{pDel}},
		},
	})
	incD, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonD.StepID, Reason: "m6.3-d", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(D): %v", err)
	}
	resD, err := resolve.ResolveWithOptions(ctx, client, incD.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil {
		t.Fatalf("Resolve(D): %v", err)
	}
	if resD.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(D) phase = %q, want RESOLVED", resD.Phase)
	}
	if !rowExists(t, client, "AParents", spanner.Key{pDel}, "ParentId") ||
		!rowExists(t, client, "ZChildrenNoAction", spanner.Key{pDel, "d1"}, "ChildId") ||
		!rowExists(t, client, "ZChildrenCascade", spanner.Key{pDel, "d2"}, "ChildId") {
		t.Fatal("expected all 3 interleaved rows reinserted in subcase D")
	}

	// --- E. Crash-resume mid-resolve across REINSERT and DELETE phases (I8) ---
	pCrashDel := "p-cd-" + uid
	pCrashIns := "p-ci-" + uid
	rkPCD := store.MustRowKey(pCrashDel)
	rkCCD := store.MustRowKey(pCrashDel, "c1")
	rkPCI := store.MustRowKey(pCrashIns)
	rkCCI := store.MustRowKey(pCrashIns, "c1")

	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "AParents", Op: store.OpInsert, RowKey: rkPCD, Columns: map[string]any{"ParentId": pCrashDel, "Name": "keep"}},
			{TableName: "ZChildrenNoAction", Op: store.OpInsert, RowKey: rkCCD, Columns: map[string]any{"ParentId": pCrashDel, "ChildId": "c1", "Val": "keep-c"}},
		},
	})
	poisonE := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-ilv-e",
		Writes: []testdb.RowMutation{
			{TableName: "ZChildrenNoAction", Op: store.OpDelete, RowKey: rkCCD, Key: spanner.Key{pCrashDel, "c1"}},
			{TableName: "AParents", Op: store.OpDelete, RowKey: rkPCD, Key: spanner.Key{pCrashDel}},
			{TableName: "AParents", Op: store.OpInsert, RowKey: rkPCI, Columns: map[string]any{"ParentId": pCrashIns, "Name": "drop"}},
			{TableName: "ZChildrenNoAction", Op: store.OpInsert, RowKey: rkCCI, Columns: map[string]any{"ParentId": pCrashIns, "ChildId": "c1", "Val": "drop-c"}},
		},
	})
	incE, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonE.StepID, Reason: "m6.3-e", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(E): %v", err)
	}
	crashErr := errors.New("simulated crash between phases")
	if _, err := resolve.ResolveWithOptions(ctx, client, incE.IncidentID, resolve.Options{
		BatchSize: 1,
		AfterBatchHook: func(batchIndex int) error {
			if batchIndex == 1 {
				return crashErr
			}
			return nil
		},
	}); !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}
	resE, err := resolve.ResolveWithOptions(ctx, client, incE.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil {
		t.Fatalf("resume Resolve(E): %v", err)
	}
	if resE.Phase != store.IncidentPhaseResolved {
		t.Fatalf("resume Resolve(E) phase = %q, want RESOLVED", resE.Phase)
	}
	if !rowExists(t, client, "AParents", spanner.Key{pCrashDel}, "ParentId") ||
		!rowExists(t, client, "ZChildrenNoAction", spanner.Key{pCrashDel, "c1"}, "ChildId") ||
		rowExists(t, client, "AParents", spanner.Key{pCrashIns}, "ParentId") ||
		rowExists(t, client, "ZChildrenNoAction", spanner.Key{pCrashIns, "c1"}, "ChildId") {
		t.Fatal("I8: unexpected row state after cross-phase crash-resume")
	}
}

func TestM6_3_I6_I7_I8_I12_ForeignKeyUndoUntrackedCascadeAndSelfFK(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	uid := uuid.NewString()[:8]

	// --- A. ATargets -> ZFkRefs & ZFkRefsCascade insert undo + delete undo (BatchSize=1) ---
	tIns := "t-ins-" + uid
	rNA := "r-na-" + uid
	rCa := "r-ca-" + uid
	poisonA := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-fk-a",
		Writes: []testdb.RowMutation{
			{TableName: "ATargets", Op: store.OpInsert, RowKey: store.MustRowKey(tIns), Columns: map[string]any{"TargetId": tIns, "Label": "bad"}},
			{TableName: "ZFkRefs", Op: store.OpInsert, RowKey: store.MustRowKey(rNA), Columns: map[string]any{"RefId": rNA, "TargetId": tIns, "Note": "bad"}},
			{TableName: "ZFkRefsCascade", Op: store.OpInsert, RowKey: store.MustRowKey(rCa), Columns: map[string]any{"RefId": rCa, "TargetId": tIns, "Note": "bad"}},
		},
	})
	incA, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonA.StepID, Reason: "fk-a", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(FK-A): %v", err)
	}
	resA, err := resolve.ResolveWithOptions(ctx, client, incA.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil || resA.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(FK-A) = (%+v, %v), want RESOLVED", resA, err)
	}
	if rowExists(t, client, "ATargets", spanner.Key{tIns}, "TargetId") ||
		rowExists(t, client, "ZFkRefs", spanner.Key{rNA}, "RefId") ||
		rowExists(t, client, "ZFkRefsCascade", spanner.Key{rCa}, "RefId") {
		t.Fatal("expected FK insert undo to delete children before target")
	}

	tDel := "t-del-" + uid
	rdNA := "rd-na-" + uid
	rdCa := "rd-ca-" + uid
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "ATargets", Op: store.OpInsert, RowKey: store.MustRowKey(tDel), Columns: map[string]any{"TargetId": tDel, "Label": "orig"}},
			{TableName: "ZFkRefs", Op: store.OpInsert, RowKey: store.MustRowKey(rdNA), Columns: map[string]any{"RefId": rdNA, "TargetId": tDel, "Note": "orig"}},
			{TableName: "ZFkRefsCascade", Op: store.OpInsert, RowKey: store.MustRowKey(rdCa), Columns: map[string]any{"RefId": rdCa, "TargetId": tDel, "Note": "orig"}},
		},
	})
	poisonADel := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-fk-adel",
		Writes: []testdb.RowMutation{
			{TableName: "ZFkRefs", Op: store.OpDelete, RowKey: store.MustRowKey(rdNA), Key: spanner.Key{rdNA}},
			{TableName: "ZFkRefsCascade", Op: store.OpDelete, RowKey: store.MustRowKey(rdCa), Key: spanner.Key{rdCa}},
			{TableName: "ATargets", Op: store.OpDelete, RowKey: store.MustRowKey(tDel), Key: spanner.Key{tDel}},
		},
	})
	incADel, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonADel.StepID, Reason: "fk-adel", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(FK-ADel): %v", err)
	}
	resADel, err := resolve.ResolveWithOptions(ctx, client, incADel.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil || resADel.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(FK-ADel) = (%+v, %v), want RESOLVED", resADel, err)
	}
	if !rowExists(t, client, "ATargets", spanner.Key{tDel}, "TargetId") ||
		!rowExists(t, client, "ZFkRefs", spanner.Key{rdNA}, "RefId") ||
		!rowExists(t, client, "ZFkRefsCascade", spanner.Key{rdCa}, "RefId") {
		t.Fatal("expected FK delete undo to reinsert target before children")
	}

	// --- B. Untracked ON DELETE CASCADE child blocks target delete & ResolveReview(restore_base) until removed ---
	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	if _, ok := catalog["ZUntrackedChildren"]; ok {
		t.Fatal("untracked table ZUntrackedChildren must not appear in LoadCatalog")
	}
	sawUntrackedRef := false
	for _, ref := range catalog["ATargets"].ReferencingChildren {
		if ref.ChildTable == "ZUntrackedChildren" && ref.Kind == store.ChildRefKindForeignKey && ref.DeleteRule == "CASCADE" && !ref.ChildTracked {
			sawUntrackedRef = true
		}
	}
	if !sawUntrackedRef {
		t.Fatalf("ATargets.ReferencingChildren missing untracked ZUntrackedChildren: %+v", catalog["ATargets"].ReferencingChildren)
	}

	tUntr := "t-untr-" + uid
	rkTUntr := store.MustRowKey(tUntr)
	uChild := "uc-" + uid
	poisonB := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-fk-b",
		Writes: []testdb.RowMutation{
			{TableName: "ATargets", Op: store.OpInsert, RowKey: rkTUntr, Columns: map[string]any{"TargetId": tUntr, "Label": "has-untracked"}},
		},
	})
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("ZUntrackedChildren", []string{"ChildId", "TargetId"}, []any{uChild, tUntr}),
	}); err != nil {
		t.Fatalf("insert ZUntrackedChildren: %v", err)
	}
	t.Cleanup(func() {
		_, _ = client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Delete("ZUntrackedChildren", spanner.Key{uChild}),
		})
	})

	incB, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonB.StepID, Reason: "fk-b", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(FK-B): %v", err)
	}
	resB, err := resolve.Resolve(ctx, client, incB.IncidentID)
	if err != nil || resB.Phase != store.IncidentPhaseReview || resB.OpenReviews != 1 {
		t.Fatalf("Resolve(FK-B) = (%+v, %v), want REVIEW with 1 open review", resB, err)
	}
	revsB, err := resolve.ListReviews(ctx, client, incB.IncidentID)
	if err != nil || len(revsB) != 1 || revsB[0].Reason != store.ReviewReasonReferentialConflict {
		t.Fatalf("ListReviews(FK-B) = (%+v, %v), want REFERENTIAL_CONFLICT", revsB, err)
	}
	if !rowExists(t, client, "ZUntrackedChildren", spanner.Key{uChild}, "ChildId") {
		t.Fatal("I6 violated: untracked ON DELETE CASCADE child was destroyed")
	}

	// ResolveReview(restore_base) while blocking child exists -> ErrConflict.
	if _, err := resolve.ResolveReview(ctx, client, incB.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "ATargets",
		RowKey:     rkTUntr,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "ops-reviewer",
	}); !errors.Is(err, resolve.ErrConflict) {
		t.Fatalf("ResolveReview while child exists err = %v, want ErrConflict", err)
	}
	if !rowExists(t, client, "ATargets", spanner.Key{tUntr}, "TargetId") {
		t.Fatal("ATargets row should remain while blocked by child")
	}

	// Remove blocking child -> ResolveReview(restore_base) succeeds and transitions to RESOLVED.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("ZUntrackedChildren", spanner.Key{uChild}),
	}); err != nil {
		t.Fatalf("delete blocking ZUntrackedChildren: %v", err)
	}
	rrB, err := resolve.ResolveReview(ctx, client, incB.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "ATargets",
		RowKey:     rkTUntr,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil || rrB.IncidentPhase != store.IncidentPhaseResolved {
		t.Fatalf("ResolveReview after removing child = (%+v, %v), want RESOLVED", rrB, err)
	}
	if rowExists(t, client, "ATargets", spanner.Key{tUntr}, "TargetId") {
		t.Fatal("expected ATargets row deleted after ResolveReview(restore_base)")
	}

	// --- C. Self-referential FK (TreeNodes): 3-level insert undo & delete undo (BatchSize=1) ---
	nRoot := "a-root-" + uid
	nMid := "m-mid-" + uid
	nLeaf := "z-leaf-" + uid
	poisonTreeIns := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-tree-ins",
		Writes: []testdb.RowMutation{
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(nRoot), Columns: map[string]any{"NodeId": nRoot, "Label": "root"}},
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(nMid), Columns: map[string]any{"NodeId": nMid, "ParentNodeId": nRoot, "Label": "mid"}},
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(nLeaf), Columns: map[string]any{"NodeId": nLeaf, "ParentNodeId": nMid, "Label": "leaf"}},
		},
	})
	prevTree, err := resolve.Preview(ctx, client, poisonTreeIns.StepID)
	if err != nil || prevTree.Summary.InsertsToDelete != 3 {
		t.Fatalf("Preview(TreeIns) = (%+v, %v), want 3 deletes", prevTree, err)
	}
	if !rowExists(t, client, "TreeNodes", spanner.Key{nLeaf}, "NodeId") {
		t.Fatal("I12 violated: preview mutated TreeNodes")
	}
	incTreeIns, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonTreeIns.StepID, Reason: "tree-ins", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(TreeIns): %v", err)
	}
	resTreeIns, err := resolve.ResolveWithOptions(ctx, client, incTreeIns.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil || resTreeIns.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(TreeIns) = (%+v, %v), want RESOLVED", resTreeIns, err)
	}
	if rowExists(t, client, "TreeNodes", spanner.Key{nRoot}, "NodeId") ||
		rowExists(t, client, "TreeNodes", spanner.Key{nMid}, "NodeId") ||
		rowExists(t, client, "TreeNodes", spanner.Key{nLeaf}, "NodeId") {
		t.Fatal("expected all 3 TreeNodes deleted leaf-to-root")
	}

	dRoot := "a-droot-" + uid
	dMid := "m-dmid-" + uid
	dLeaf := "z-dleaf-" + uid
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(dRoot), Columns: map[string]any{"NodeId": dRoot, "Label": "root"}},
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(dMid), Columns: map[string]any{"NodeId": dMid, "ParentNodeId": dRoot, "Label": "mid"}},
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(dLeaf), Columns: map[string]any{"NodeId": dLeaf, "ParentNodeId": dMid, "Label": "leaf"}},
		},
	})
	poisonTreeDel := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-tree-del",
		Writes: []testdb.RowMutation{
			{TableName: "TreeNodes", Op: store.OpDelete, RowKey: store.MustRowKey(dLeaf), Key: spanner.Key{dLeaf}},
			{TableName: "TreeNodes", Op: store.OpDelete, RowKey: store.MustRowKey(dMid), Key: spanner.Key{dMid}},
			{TableName: "TreeNodes", Op: store.OpDelete, RowKey: store.MustRowKey(dRoot), Key: spanner.Key{dRoot}},
		},
	})
	incTreeDel, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonTreeDel.StepID, Reason: "tree-del", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(TreeDel): %v", err)
	}
	resTreeDel, err := resolve.ResolveWithOptions(ctx, client, incTreeDel.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil || resTreeDel.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(TreeDel) = (%+v, %v), want RESOLVED", resTreeDel, err)
	}
	if !rowExists(t, client, "TreeNodes", spanner.Key{dRoot}, "NodeId") ||
		!rowExists(t, client, "TreeNodes", spanner.Key{dMid}, "NodeId") ||
		!rowExists(t, client, "TreeNodes", spanner.Key{dLeaf}, "NodeId") {
		t.Fatal("expected all 3 TreeNodes reinserted root-to-leaf")
	}

	// --- D. Named-schema app.ScopedParents -> app.ScopedChildren catalog metadata & undo ---
	scopedChild := catalog["app.ScopedChildren"]
	if scopedChild.ParentTable != "app.ScopedParents" || scopedChild.OnDeleteAction != "NO ACTION" {
		t.Fatalf("app.ScopedChildren parent metadata = (%q, %q), want ('app.ScopedParents', 'NO ACTION')",
			scopedChild.ParentTable, scopedChild.OnDeleteAction)
	}
	sawScopedRef := false
	for _, ref := range catalog["app.ScopedParents"].ReferencingChildren {
		if ref.ChildTable == "app.ScopedChildren" && ref.Kind == store.ChildRefKindInterleave && ref.ChildTracked &&
			reflect.DeepEqual(ref.ChildColumns, []string{"ParentId"}) && reflect.DeepEqual(ref.ParentColumns, []string{"ParentId"}) {
			sawScopedRef = true
		}
	}
	if !sawScopedRef {
		t.Fatalf("app.ScopedParents.ReferencingChildren missing app.ScopedChildren: %+v", catalog["app.ScopedParents"].ReferencingChildren)
	}

	sp := "sp-" + uid
	rkSP := store.MustRowKey(sp)
	rkSC := store.MustRowKey(sp, "c1")
	poisonScoped := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-scoped",
		Writes: []testdb.RowMutation{
			{TableName: "app.ScopedParents", Op: store.OpInsert, RowKey: rkSP, Columns: map[string]any{"ParentId": sp, "Label": "bad"}},
			{TableName: "app.ScopedChildren", Op: store.OpInsert, RowKey: rkSC, Columns: map[string]any{"ParentId": sp, "ChildId": "c1", "Label": "bad-c"}},
		},
	})
	incScoped, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonScoped.StepID, Reason: "scoped", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(Scoped): %v", err)
	}
	resScoped, err := resolve.ResolveWithOptions(ctx, client, incScoped.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil || resScoped.Phase != store.IncidentPhaseResolved {
		t.Fatalf("Resolve(Scoped) = (%+v, %v), want RESOLVED", resScoped, err)
	}
	if rowExists(t, client, "app.ScopedParents", spanner.Key{sp}, "ParentId") ||
		rowExists(t, client, "app.ScopedChildren", spanner.Key{sp, "c1"}, "ChildId") {
		t.Fatal("expected named-schema app.ScopedParents and app.ScopedChildren deleted")
	}

	// Also verify crash-resume mid-resolve on a 3-level TreeNodes delete (I8).
	cRoot := "a-croot-" + uid
	cMid := "m-cmid-" + uid
	cLeaf := "z-cleaf-" + uid
	poisonTreeCrash := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-tree-crash",
		Writes: []testdb.RowMutation{
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(cRoot), Columns: map[string]any{"NodeId": cRoot, "Label": "root"}},
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(cMid), Columns: map[string]any{"NodeId": cMid, "ParentNodeId": cRoot, "Label": "mid"}},
			{TableName: "TreeNodes", Op: store.OpInsert, RowKey: store.MustRowKey(cLeaf), Columns: map[string]any{"NodeId": cLeaf, "ParentNodeId": cMid, "Label": "leaf"}},
		},
	})
	incTreeCrash, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{StepID: poisonTreeCrash.StepID, Reason: "tree-crash", FlaggedBy: "test"})
	if err != nil {
		t.Fatalf("FlagAndContain(TreeCrash): %v", err)
	}
	crashErr := errors.New("simulated crash mid tree undo")
	if _, err := resolve.ResolveWithOptions(ctx, client, incTreeCrash.IncidentID, resolve.Options{
		BatchSize: 1,
		AfterBatchHook: func(batchIndex int) error {
			if batchIndex == 0 {
				return crashErr
			}
			return nil
		},
	}); !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}
	resTreeCrash, err := resolve.ResolveWithOptions(ctx, client, incTreeCrash.IncidentID, resolve.Options{BatchSize: 1})
	if err != nil || resTreeCrash.Phase != store.IncidentPhaseResolved {
		t.Fatalf("resume Resolve(TreeCrash) = (%+v, %v), want RESOLVED", resTreeCrash, err)
	}
	if rowExists(t, client, "TreeNodes", spanner.Key{cRoot}, "NodeId") {
		t.Fatal("I8: expected TreeNodes root deleted after resume")
	}
}

func readRowHead(t *testing.T, client *spanner.Client, tableName, rowKey string) (found bool, lastStepID string) {
	t.Helper()
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(context.Background(), store.TableRowHeads, spanner.Key{tableName, rowKey}, []string{"LastStepId"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return false, ""
		}
		t.Fatalf("read retcon.RowHeads(%s, %s): %v", tableName, rowKey, err)
	}
	if err := row.Columns(&lastStepID); err != nil {
		t.Fatalf("scan retcon.RowHeads(%s, %s): %v", tableName, rowKey, err)
	}
	return true, lastStepID
}

func readSidecarItem(t *testing.T, client *spanner.Client, id string) (found bool, title, tag string, val int64) {
	t.Helper()
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(context.Background(), "SidecarItems", spanner.Key{id}, []string{"Title", "Tag", "Value"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return false, "", "", 0
		}
		t.Fatalf("read SidecarItems(%s): %v", id, err)
	}
	var titleNS, tagNS spanner.NullString
	var valNI spanner.NullInt64
	if err := row.Columns(&titleNS, &tagNS, &valNI); err != nil {
		t.Fatalf("scan SidecarItems(%s): %v", id, err)
	}
	return true, titleNS.StringVal, tagNS.StringVal, valNI.Int64
}

func countRowWritesForStep(t *testing.T, client *spanner.Client, stepID string) int64 {
	t.Helper()
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(context.Background(), spanner.Statement{
		SQL:    `SELECT COUNT(*) FROM retcon.RowWrites WHERE StepId = @sid`,
		Params: map[string]any{"sid": stepID},
	})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Fatalf("count RowWrites for %s: %v", stepID, err)
	}
	var n int64
	if err := row.Columns(&n); err != nil {
		t.Fatalf("scan RowWrites count for %s: %v", stepID, err)
	}
	return n
}

func TestM6_5_I1_I2_I6_I7_I12_SidecarMode_UndoMergeReviewAndRestamp(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)

	// 1. Register SidecarItems as SIDECAR and confirm zero tracking columns in INFORMATION_SCHEMA.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate(
			store.TableTrackedTables,
			[]string{"TableName", "TrackingMode", "AttachedAt"},
			[]any{"SidecarItems", store.TrackingModeSidecar, spanner.CommitTimestamp},
		),
	}); err != nil {
		t.Fatalf("register SidecarItems: %v", err)
	}

	colIter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
		      WHERE TABLE_SCHEMA = '' AND TABLE_NAME = 'SidecarItems'`,
	})
	var cols []string
	if err := colIter.Do(func(r *spanner.Row) error {
		var c string
		if err := r.Columns(&c); err != nil {
			return err
		}
		cols = append(cols, c)
		return nil
	}); err != nil {
		t.Fatalf("query SidecarItems columns: %v", err)
	}
	for _, c := range cols {
		if store.IsTrackingColumn(c) {
			t.Fatalf("SidecarItems must not carry tracking column %q", c)
		}
	}

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	if !catalog["SidecarItems"].IsSidecar() {
		t.Fatalf("SidecarItems TrackingMode = %q, want SIDECAR", catalog["SidecarItems"].TrackingMode)
	}

	uid := uuid.NewString()[:8]
	idIns := "sc-ins-" + uid
	idMerge := "sc-mrg-" + uid
	idDel := "sc-del-" + uid
	idKeep := "sc-keep-" + uid
	idRest := "sc-rest-" + uid
	idNoop := "sc-noop-" + uid
	idOk := "sc-ok-" + uid

	rkIns := store.MustRowKey(idIns)
	rkMerge := store.MustRowKey(idMerge)
	rkDel := store.MustRowKey(idDel)
	rkKeep := store.MustRowKey(idKeep)
	rkRest := store.MustRowKey(idRest)
	rkNoop := store.MustRowKey(idNoop)
	rkOk := store.MustRowKey(idOk)

	// 2. Seed initial clean sidecar rows.
	seed := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkMerge, Sidecar: true, Columns: map[string]any{"ItemId": idMerge, "Title": "m", "Tag": "base", "Value": int64(10)}},
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkDel, Sidecar: true, Columns: map[string]any{"ItemId": idDel, "Title": "d", "Tag": "orig", "Value": int64(20)}},
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkKeep, Sidecar: true, Columns: map[string]any{"ItemId": idKeep, "Title": "k", "Tag": "base", "Value": int64(30)}},
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkRest, Sidecar: true, Columns: map[string]any{"ItemId": idRest, "Title": "r", "Tag": "base", "Value": int64(40)}},
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkNoop, Sidecar: true, Columns: map[string]any{"ItemId": idNoop, "Title": "n", "Tag": "same", "Value": int64(50)}},
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkOk, Sidecar: true, Columns: map[string]any{"ItemId": idOk, "Title": "ok", "Tag": "healthy", "Value": int64(60)}},
		},
	})

	// 3. Poison step performs INSERT, UPDATE (merge), DELETE, UPDATE (keep), UPDATE (restore), and same-value NOOP update.
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-sc",
		Writes: []testdb.RowMutation{
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rkIns, Sidecar: true, Columns: map[string]any{"ItemId": idIns, "Title": "bad", "Tag": "bad", "Value": int64(99)}},
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rkMerge, Sidecar: true, Columns: map[string]any{"ItemId": idMerge, "Tag": "poison"}},
			{TableName: "SidecarItems", Op: store.OpDelete, RowKey: rkDel, Key: spanner.Key{idDel}, Sidecar: true},
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rkKeep, Sidecar: true, Columns: map[string]any{"ItemId": idKeep, "Tag": "poison"}},
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rkRest, Sidecar: true, Columns: map[string]any{"ItemId": idRest, "Tag": "poison"}},
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rkNoop, Sidecar: true, Columns: map[string]any{"ItemId": idNoop, "Tag": "same"}},
		},
	})

	// Verify atomic retcon.RowHeads updates on INSERT and DELETE (I1).
	if found, sid := readRowHead(t, client, "SidecarItems", rkIns); !found || sid != poison.StepID {
		t.Fatalf("RowHeads(rkIns) = (%v, %q), want (true, %q)", found, sid, poison.StepID)
	}
	if found, _ := readRowHead(t, client, "SidecarItems", rkDel); found {
		t.Fatal("RowHeads(rkDel) should be deleted on DELETE")
	}

	// 4. Disjoint healthy update on idMerge (Value=77) + overlapping healthy update on idRest (Tag=human).
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-ops",
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rkMerge, Sidecar: true, Columns: map[string]any{"ItemId": idMerge, "Value": int64(77)}},
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rkRest, Sidecar: true, Columns: map[string]any{"ItemId": idRest, "Tag": "human"}},
		},
	})
	// Direct rogue update on idKeep (leaves retcon.RowHeads.LastStepId = poison.StepID!) -> OVERLAP while head is quarantined.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.UpdateMap("SidecarItems", map[string]any{"ItemId": idKeep, "Tag": "rogue-keep"}),
	}); err != nil {
		t.Fatalf("rogue update idKeep: %v", err)
	}

	// 5. Dry-run preview (I12) mutates nothing.
	prev, err := resolve.Preview(ctx, client, poison.StepID)
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if prev.Summary.InsertsToDelete != 1 || prev.Summary.DeletesToReinsert != 1 ||
		prev.Summary.RowsToMerge != 1 || prev.Summary.NoopRows != 1 || prev.Summary.ReviewsRequired != 2 {
		t.Fatalf("unexpected sidecar preview summary: %+v", prev.Summary)
	}

	// 6. Contain & resolve (I6, I7).
	inc, err := contain.NewRunner(client).FlagAndContain(ctx, contain.FlagRequest{
		StepID:    poison.StepID,
		Reason:    "m6.5 sidecar test",
		FlaggedBy: "test",
	})
	if err != nil {
		t.Fatalf("FlagAndContain: %v", err)
	}
	res, err := resolve.Resolve(ctx, client, inc.IncidentID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Phase != store.IncidentPhaseReview || res.OpenReviews != 2 {
		t.Fatalf("Resolve = (phase=%q, open=%d), want (REVIEW, 2)", res.Phase, res.OpenReviews)
	}

	// INSERT undo: business row AND RowHeads deleted.
	if found, _, _, _ := readSidecarItem(t, client, idIns); found {
		t.Fatal("idIns should be deleted")
	}
	if found, _ := readRowHead(t, client, "SidecarItems", rkIns); found {
		t.Fatal("RowHeads(rkIns) should be deleted after INSERT undo")
	}

	// UPDATE 3-way merge: Tag restored to base, healthy Value=77 preserved, RowHeads updated to clean step.
	if found, _, tag, val := readSidecarItem(t, client, idMerge); !found || tag != "base" || val != 77 {
		t.Fatalf("idMerge = (%v, %q, %d), want (true, base, 77)", found, tag, val)
	}
	if found, sid := readRowHead(t, client, "SidecarItems", rkMerge); !found || sid == "" || sid == poison.StepID {
		t.Fatalf("RowHeads(rkMerge) = (%v, %q), want clean RETCON step", found, sid)
	}

	// DELETE undo: business row reinserted AND RowHeads upserted to clean step.
	if found, title, tag, val := readSidecarItem(t, client, idDel); !found || title != "d" || tag != "orig" || val != 20 {
		t.Fatalf("idDel = (%v, %q, %q, %d), want (true, d, orig, 20)", found, title, tag, val)
	}
	if found, sid := readRowHead(t, client, "SidecarItems", rkDel); !found || sid == "" || sid == poison.StepID {
		t.Fatalf("RowHeads(rkDel) = (%v, %q), want clean RETCON step", found, sid)
	}

	// PlanNoop restamp: RowHeads updated to clean RETCON step, SidecarItems untouched, zero RowWrites for rkNoop.
	if found, _, tag, val := readSidecarItem(t, client, idNoop); !found || tag != "same" || val != 50 {
		t.Fatalf("idNoop = (%v, %q, %d), want (true, same, 50)", found, tag, val)
	}
	foundNoop, noopHead := readRowHead(t, client, "SidecarItems", rkNoop)
	if !foundNoop || noopHead == "" || noopHead == poison.StepID {
		t.Fatalf("RowHeads(rkNoop) = (%v, %q), want clean RETCON step (restamped)", foundNoop, noopHead)
	}
	// Verify no RowWrites entry was created for rkNoop by noopHead.
	rwIter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL:    `SELECT COUNT(*) FROM retcon.RowWrites WHERE StepId = @sid AND TableName = 'SidecarItems' AND RowKey = @rk`,
		Params: map[string]any{"sid": noopHead, "rk": rkNoop},
	})
	rwRow, err := rwIter.Next()
	rwIter.Stop()
	if err != nil {
		t.Fatalf("check noop RowWrites: %v", err)
	}
	var noopRW int64
	if err := rwRow.Columns(&noopRW); err != nil || noopRW != 0 {
		t.Fatalf("PlanNoop restamp unexpectedly wrote %d RowWrites for sidecar row (err=%v)", noopRW, err)
	}

	// Healthy row untouched (I6).
	if found, sid := readRowHead(t, client, "SidecarItems", rkOk); !found || sid != seed.StepID {
		t.Fatalf("I6 violated: RowHeads(rkOk) = (%v, %q), want (true, %q)", found, sid, seed.StepID)
	}

	// 7. OVERLAP review -> keep_current while RowHeads.LastStepId == poison.StepID:
	//    restamps RowHeads to clean RETCON step with ZERO RowWrites and untouched SidecarItems!
	if found, sid := readRowHead(t, client, "SidecarItems", rkKeep); !found || sid != poison.StepID {
		t.Fatalf("pre-review RowHeads(rkKeep) = (%v, %q), want (true, %q)", found, sid, poison.StepID)
	}
	rrKeep, err := resolve.ResolveReview(ctx, client, inc.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "SidecarItems",
		RowKey:     rkKeep,
		Choice:     store.ReviewChoiceKeepCurrent,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil || rrKeep.RetconStepID == "" {
		t.Fatalf("ResolveReview keep_current = (%+v, %v), want RetconStepID set", rrKeep, err)
	}
	if found, sid := readRowHead(t, client, "SidecarItems", rkKeep); !found || sid != rrKeep.RetconStepID {
		t.Fatalf("post keep_current RowHeads(rkKeep) = (%v, %q), want (true, %q)", found, sid, rrKeep.RetconStepID)
	}
	if n := countRowWritesForStep(t, client, rrKeep.RetconStepID); n != 0 {
		t.Fatalf("sidecar keep_current restamp wrote %d RowWrites, want 0", n)
	}
	if found, _, tag, _ := readSidecarItem(t, client, idKeep); !found || tag != "rogue-keep" {
		t.Fatalf("keep_current altered idKeep: (%v, %q)", found, tag)
	}

	// 8. OVERLAP review -> restore_base: restores SidecarItems and updates RowHeads; incident becomes RESOLVED.
	rrRest, err := resolve.ResolveReview(ctx, client, inc.IncidentID, resolve.ResolveReviewRequest{
		TableName:  "SidecarItems",
		RowKey:     rkRest,
		Choice:     store.ReviewChoiceRestoreBase,
		ResolvedBy: "ops-reviewer",
	})
	if err != nil || rrRest.IncidentPhase != store.IncidentPhaseResolved || rrRest.RetconStepID == "" {
		t.Fatalf("ResolveReview restore_base = (%+v, %v), want RESOLVED with RetconStepID", rrRest, err)
	}
	if found, _, tag, val := readSidecarItem(t, client, idRest); !found || tag != "base" || val != 40 {
		t.Fatalf("restore_base on idRest = (%v, %q, %d), want (true, base, 40)", found, tag, val)
	}
	if found, sid := readRowHead(t, client, "SidecarItems", rkRest); !found || sid != rrRest.RetconStepID {
		t.Fatalf("post restore_base RowHeads(rkRest) = (%v, %q), want (true, %q)", found, sid, rrRest.RetconStepID)
	}
}
