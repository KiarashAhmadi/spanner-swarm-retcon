//go:build integration

package attach_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func randomAttachDBID(t *testing.T) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	// "rt_att_" (7) + 16 hex chars = 23 chars (within Spanner's 2..30 limit).
	return "rt_att_" + hex.EncodeToString(b[:])
}

func columnNames(t *testing.T, ctx context.Context, client *spanner.Client, schema, table string) []string {
	t.Helper()
	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: `SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
		      WHERE TABLE_SCHEMA = @schema AND TABLE_NAME = @table
		      ORDER BY ORDINAL_POSITION`,
		Params: map[string]any{"schema": schema, "table": table},
	})
	defer iter.Stop()
	var cols []string
	if err := iter.Do(func(r *spanner.Row) error {
		var c string
		if err := r.Columns(&c); err != nil {
			return err
		}
		cols = append(cols, c)
		return nil
	}); err != nil {
		t.Fatalf("list columns for %s.%s: %v", schema, table, err)
	}
	return cols
}

func TestM6_4_AttachInspectDetachLifecycle(t *testing.T) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	if project == "" || instance == "" {
		t.Fatal("RETCON_SPANNER_PROJECT and RETCON_SPANNER_INSTANCE must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	dbID := randomAttachDBID(t)
	plainDDL := []string{
		`CREATE TABLE PrimaryItems (
			ItemId STRING(64) NOT NULL,
			Title STRING(128)
		) PRIMARY KEY (ItemId)`,
		`CREATE SCHEMA ext`,
		`CREATE TABLE ext.SubItems (
			SubId STRING(64) NOT NULL,
			ItemId STRING(64) NOT NULL,
			CONSTRAINT FK_SubItems_Primary FOREIGN KEY (ItemId) REFERENCES PrimaryItems(ItemId)
		) PRIMARY KEY (SubId)`,
		`CREATE TABLE Actions (
			ActionId STRING(64) NOT NULL,
			Note STRING(128)
		) PRIMARY KEY (ActionId)`,
		`CREATE TABLE SidecarNote (
			NoteId STRING(64) NOT NULL,
			Body STRING(256)
		) PRIMARY KEY (NoteId)`,
		`CREATE TABLE Untouched (
			Id STRING(64) NOT NULL,
			Val INT64
		) PRIMARY KEY (Id)`,
	}

	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dropCancel()
		if err := migrate.DropDatabase(dropCtx, project, instance, dbID); err != nil {
			t.Logf("warning: drop database %s: %v", dbID, err)
		}
	})
	if err := migrate.CreateDatabaseRaw(ctx, project, instance, dbID, plainDDL); err != nil {
		t.Fatalf("CreateDatabaseRaw(%s): %v", dbID, err)
	}

	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, dbID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient: %v", err)
	}
	defer client.Close()

	// Pre-populate rows in all 5 plain tables before attaching Retcon.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("PrimaryItems", []string{"ItemId", "Title"}, []any{"p1", "first"}),
		spanner.Insert("ext.SubItems", []string{"SubId", "ItemId"}, []any{"s1", "p1"}),
		spanner.Insert("Actions", []string{"ActionId", "Note"}, []any{"a1", "user-action"}),
		spanner.Insert("SidecarNote", []string{"NoteId", "Body"}, []any{"n1", "keep-sidecar"}),
		spanner.Insert("Untouched", []string{"Id", "Val"}, []any{"u1", int64(42)}),
	}); err != nil {
		t.Fatalf("seed plain tables: %v", err)
	}

	// 1. Inspect before attach.
	rep0, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(before): %v", err)
	}
	if rep0.Dialect != attach.DialectGoogleSQL || rep0.Retcon.SchemaExists || rep0.Retcon.StreamExists {
		t.Fatalf("unexpected pre-attach report: dialect=%q retcon=%+v", rep0.Dialect, rep0.Retcon)
	}
	if rep0.Edition == attach.EditionUnknown && len(rep0.Warnings) == 0 {
		t.Fatal("expected warning when Edition is UNKNOWN")
	}
	if len(rep0.Tables) != 5 {
		t.Fatalf("expected 5 user tables, got %d: %+v", len(rep0.Tables), rep0.Tables)
	}
	for _, tbl := range rep0.Tables {
		if tbl.TrackingMode != attach.TrackingModeNone {
			t.Fatalf("table %s tracking mode = %q, want NONE", tbl.Name, tbl.TrackingMode)
		}
	}
	subRep, ok := rep0.TableByName("ext.SubItems")
	if !ok || len(subRep.ForeignKeys) != 1 || subRep.ForeignKeys[0].ReferencedTable != "PrimaryItems" {
		t.Fatalf("ext.SubItems FK inspection mismatch: ok=%v rep=%+v", ok, subRep)
	}
	if !reflect.DeepEqual(rep0.Retcon.IsolatedSameNameTables, []string{"Actions"}) {
		t.Fatalf("IsolatedSameNameTables = %v, want [Actions]", rep0.Retcon.IsolatedSameNameTables)
	}

	// 2. Plan & apply inline attach (HIDDEN) on PrimaryItems and ext.SubItems.
	plan1, err := attach.BuildAttachPlan(rep0, attach.AttachOptions{
		DatabaseID:    dbID,
		Tables:        []string{"PrimaryItems", "ext.SubItems"},
		Mode:          "inline",
		HiddenColumns: "auto",
		Retention:     "7d",
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan(1): %v", err)
	}
	if plan1.IsNoop() || len(plan1.DDL) == 0 {
		t.Fatal("expected non-empty dry-run plan")
	}
	if err := attach.ApplyAttach(ctx, project, instance, dbID, plan1); err != nil {
		t.Fatalf("ApplyAttach(1): %v", err)
	}

	// 3. Additive sidecar attach on SidecarNote.
	rep1, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(after inline): %v", err)
	}
	plan2, err := attach.BuildAttachPlan(rep1, attach.AttachOptions{
		DatabaseID: dbID,
		Tables:     []string{"SidecarNote"},
		Mode:       "sidecar",
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan(sidecar): %v", err)
	}
	if err := attach.ApplyAttach(ctx, project, instance, dbID, plan2); err != nil {
		t.Fatalf("ApplyAttach(sidecar): %v", err)
	}

	// 4. Verify HIDDEN columns omitted from SELECT *, explicit SELECT works, untouched tables have zero added cols,
	//    and store.LoadCatalog reports PrimaryItems (INLINE), ext.SubItems (INLINE), SidecarNote (SIDECAR).
	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT * FROM PrimaryItems"})
	row, err := iter.Next()
	iter.Stop()
	if err != nil {
		t.Fatalf("SELECT * FROM PrimaryItems: %v", err)
	}
	if gotCols := row.ColumnNames(); !reflect.DeepEqual(gotCols, []string{"ItemId", "Title"}) {
		t.Fatalf("SELECT * FROM PrimaryItems returned %v, want [ItemId Title] (HIDDEN cols must be omitted)", gotCols)
	}
	var itemID, title string
	if err := row.Columns(&itemID, &title); err != nil || itemID != "p1" || title != "first" {
		t.Fatalf("existing PrimaryItems row altered: (%q, %q, %v)", itemID, title, err)
	}

	expRow, err := client.Single().ReadRow(ctx, "PrimaryItems", spanner.Key{"p1"}, []string{"ItemId", store.ColRetconStepID, store.ColRetconCommitTs})
	if err != nil {
		t.Fatalf("explicit read of HIDDEN columns failed: %v", err)
	}
	var stepNS spanner.NullString
	var tsNT spanner.NullTime
	if err := expRow.Columns(&itemID, &stepNS, &tsNT); err != nil || stepNS.Valid || tsNT.Valid {
		t.Fatalf("expected NULL tracking columns on pre-existing row, got (%v, %v, %v)", stepNS, tsNT, err)
	}

	if got := columnNames(t, ctx, client, "", "SidecarNote"); !reflect.DeepEqual(got, []string{"NoteId", "Body"}) {
		t.Fatalf("SidecarNote columns altered: %v", got)
	}
	if got := columnNames(t, ctx, client, "", "Untouched"); !reflect.DeepEqual(got, []string{"Id", "Val"}) {
		t.Fatalf("Untouched columns altered: %v", got)
	}
	if got := columnNames(t, ctx, client, "", "Actions"); !reflect.DeepEqual(got, []string{"ActionId", "Note"}) {
		t.Fatalf("Actions columns altered: %v", got)
	}

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		t.Fatalf("store.LoadCatalog: %v", err)
	}
	if len(catalog) != 3 ||
		catalog["PrimaryItems"].TrackingMode != store.TrackingModeInline ||
		catalog["ext.SubItems"].TrackingMode != store.TrackingModeInline ||
		catalog["SidecarNote"].TrackingMode != store.TrackingModeSidecar {
		t.Fatalf("unexpected catalog after attach: %+v", catalog)
	}

	// 5. Inspect & verify idempotent re-attach is a noop, and Untouched/Actions are not watched.
	rep2, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(after sidecar): %v", err)
	}
	wantWatched := []string{
		"PrimaryItems", "SidecarNote", "ext.SubItems",
		store.TableActions, store.TableIncidents, store.TableQuarantinedRows, store.TableReviewItems,
	}
	if !reflect.DeepEqual(rep2.Retcon.WatchedTables, wantWatched) {
		t.Fatalf("WatchedTables = %v, want %v", rep2.Retcon.WatchedTables, wantWatched)
	}
	noopPlan, err := attach.BuildAttachPlan(rep2, attach.AttachOptions{
		DatabaseID: dbID,
		Tables:     []string{"PrimaryItems", "ext.SubItems"},
		Mode:       "inline",
	})
	if err != nil {
		t.Fatalf("BuildAttachPlan(idempotent): %v", err)
	}
	if !noopPlan.IsNoop() {
		t.Fatalf("expected idempotent re-attach noop, got DDL=%v upserts=%+v", noopPlan.DDL, noopPlan.Upserts)
	}

	// 6. Per-table detach on ext.SubItems with DropColumns=true keeps data intact.
	detSub, err := attach.BuildDetachPlan(rep2, attach.DetachOptions{
		Tables:      []string{"ext.SubItems"},
		DropColumns: true,
	}, attach.QueueCounts{})
	if err != nil {
		t.Fatalf("BuildDetachPlan(ext.SubItems): %v", err)
	}
	if err := attach.ApplyDetach(ctx, project, instance, dbID, detSub); err != nil {
		t.Fatalf("ApplyDetach(ext.SubItems): %v", err)
	}
	if got := columnNames(t, ctx, client, "ext", "SubItems"); !reflect.DeepEqual(got, []string{"SubId", "ItemId"}) {
		t.Fatalf("ext.SubItems columns after detach+drop = %v, want [SubId ItemId]", got)
	}
	if _, err := client.Single().ReadRow(ctx, "ext.SubItems", spanner.Key{"s1"}, []string{"ItemId"}); err != nil {
		t.Fatalf("ext.SubItems data lost after detach: %v", err)
	}

	// 7. Enqueue a message in retcon_ActionQueue -> full detach without Force fails; ack -> full detach succeeds!
	msgID := uuid.NewString()
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Send(store.QueueAction, spanner.Key{msgID}, spanner.NullJSON{Value: map[string]any{"k": "v"}, Valid: true}),
	}); err != nil {
		t.Fatalf("send to retcon_ActionQueue: %v", err)
	}
	rep3, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(before full detach): %v", err)
	}
	counts, err := attach.CountQueueMessages(ctx, client, rep3)
	if err != nil || counts.ActionQueue != 1 {
		t.Fatalf("CountQueueMessages = (%+v, %v), want ActionQueue=1", counts, err)
	}
	if _, err := attach.BuildDetachPlan(rep3, attach.DetachOptions{All: true, DropColumns: true}, counts); err == nil {
		t.Fatal("expected full detach to fail while retcon_ActionQueue is non-empty")
	}

	// Ack queued message, then apply full detach with DropColumns=true.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Ack(store.QueueAction, spanner.Key{msgID}),
	}); err != nil {
		t.Fatalf("ack retcon_ActionQueue: %v", err)
	}
	countsEmpty, err := attach.CountQueueMessages(ctx, client, rep3)
	if err != nil || countsEmpty.ActionQueue != 0 || countsEmpty.HandoffQueue != 0 {
		t.Fatalf("CountQueueMessages after ack = (%+v, %v), want zero", countsEmpty, err)
	}
	detAll, err := attach.BuildDetachPlan(rep3, attach.DetachOptions{All: true, DropColumns: true}, countsEmpty)
	if err != nil {
		t.Fatalf("BuildDetachPlan(all): %v", err)
	}
	if err := attach.ApplyDetach(ctx, project, instance, dbID, detAll); err != nil {
		t.Fatalf("ApplyDetach(all): %v", err)
	}

	repFinal, err := attach.Inspect(ctx, project, instance, dbID)
	if err != nil {
		t.Fatalf("Inspect(final): %v", err)
	}
	if repFinal.Retcon.SchemaExists || repFinal.Retcon.StreamExists || repFinal.Retcon.GraphExists || len(repFinal.Retcon.ExistingQueues) != 0 {
		t.Fatalf("expected all Retcon objects removed, got %+v", repFinal.Retcon)
	}
	if got := columnNames(t, ctx, client, "", "PrimaryItems"); !reflect.DeepEqual(got, []string{"ItemId", "Title"}) {
		t.Fatalf("PrimaryItems columns after full detach = %v, want [ItemId Title]", got)
	}

	// Verify all 5 original rows survived intact after full attach + detach lifecycle.
	for _, tc := range []struct {
		tbl string
		key spanner.Key
		col string
	}{
		{"PrimaryItems", spanner.Key{"p1"}, "Title"},
		{"ext.SubItems", spanner.Key{"s1"}, "ItemId"},
		{"Actions", spanner.Key{"a1"}, "Note"},
		{"SidecarNote", spanner.Key{"n1"}, "Body"},
		{"Untouched", spanner.Key{"u1"}, "Val"},
	} {
		if _, err := client.Single().ReadRow(ctx, tc.tbl, tc.key, []string{tc.col}); err != nil {
			t.Fatalf("row lost in %s after full detach: %v", tc.tbl, err)
		}
	}
}
