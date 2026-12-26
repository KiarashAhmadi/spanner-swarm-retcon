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
	// - Updated row restored to BASE with clean RETCON step ID.
	if found, attrB, notes, sid := readEntity(t, client, entUpdateID); !found || attrB != "BASE" || notes != "initial" || sid != res.RetconSteps[0] {
		t.Fatalf("entUpdateID after resolve: found=%v attrB=%q notes=%q stepID=%q (want retcon %q)", found, attrB, notes, sid, res.RetconSteps[0])
	}
	// - Deleted row re-inserted with exact pre-image.
	if found, attrB, notes, sid := readEntity(t, client, entDeleteID); !found || attrB != "BASE" || notes != "do not lose" || sid != res.RetconSteps[0] {
		t.Fatalf("entDeleteID after resolve: found=%v attrB=%q notes=%q stepID=%q", found, attrB, notes, sid)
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

	// Verify RETCON step lineage (D7).
	var kind, agentID string
	stepRow, err := client.Single().ReadRow(ctx, store.TableAgentSteps, spanner.Key{res.RetconSteps[0]}, []string{"Kind", "AgentId"})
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
