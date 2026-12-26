//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/resolve"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func getJSON(t *testing.T, rawURL string, dst any) int {
	t.Helper()
	resp, err := http.Get(rawURL)
	if err != nil {
		t.Fatalf("GET %s: %v", rawURL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", rawURL, err)
	}
	if dst != nil && resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(body, dst); err != nil {
			t.Fatalf("decode %s (%s): %v", rawURL, string(body), err)
		}
	}
	return resp.StatusCode
}

func snapshotTableCounts(t *testing.T, client *spanner.Client) map[string]int64 {
	t.Helper()
	tables := []string{
		store.TableAgentSteps, store.TableRowWrites, store.TableStepInputs, store.TableStepScopes,
		store.TableHandoffs, store.TableActions, store.TableIncidents, store.TableQuarantinedRows,
		store.TableReviewItems, store.TableDriftEvents, store.TableStreamPartitions,
		store.TableTrackedTables, store.TableRowHeads,
	}
	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()
	out := make(map[string]int64, len(tables))
	for _, tbl := range tables {
		quoted, err := store.QuoteTableName(tbl)
		if err != nil {
			t.Fatalf("quote %s: %v", tbl, err)
		}
		iter := ro.Query(context.Background(), spanner.Statement{SQL: "SELECT COUNT(*) FROM " + quoted})
		row, err := iter.Next()
		iter.Stop()
		if err != nil {
			t.Fatalf("count %s: %v", tbl, err)
		}
		var n int64
		if err := row.Columns(&n); err != nil {
			t.Fatalf("scan count %s: %v", tbl, err)
		}
		out[tbl] = n
	}
	return out
}

func TestI6_I12_DashboardReadOnly_AllEndpointsAndZeroMutations(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	srv := httptest.NewServer(api.NewServer(client))
	defer srv.Close()

	tag := "dash-" + uuid.NewString()[:8]
	agentID := "agent-" + tag
	runID := "run-" + tag
	entID := "ent-" + tag
	entRK := store.MustRowKey(entID)

	rowLimit := int64(25)
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: agentID,
		RunID:   runID,
		TurnSeq: 1,
		Scopes: []testdb.ScopeSpec{{
			TableName: "Entities",
			Kind:      store.ScopeKindGet,
			Filters:   map[string]any{"EntityId": entID},
			RowLimit:  &rowLimit,
		}},
		Writes: []testdb.RowMutation{{
			TableName: "Entities",
			Op:        store.OpInsert,
			RowKey:    entRK,
			Columns:   map[string]any{"EntityId": entID, "Label": "Alpha", "AttrB": "alpha"},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "worker-" + tag,
			Payload: map[string]any{"note": "check"},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "send_notice",
			Payload:    map[string]any{"to": "alpha@example.com"},
			Status:     store.ActionStatusSent,
		}},
	})
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    agentID,
		RunID:      runID,
		TurnSeq:    2,
		PrevStepID: s0.StepID,
		SnapshotTs: s0.CommitTs,
		Reads:      []testdb.ReadInput{{SourceStepID: s0.StepID, TableName: "Entities", RowKey: entRK, SnapshotTs: s0.CommitTs}},
	})
	s2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    agentID,
		RunID:      runID,
		TurnSeq:    3,
		PrevStepID: s1.StepID,
		SnapshotTs: s1.CommitTs,
	})

	// Seed a retcon.DriftEvents row and retcon.StreamPartitions row owned strictly by this test tag.
	streamName := "DashStream_" + uuid.NewString()[:8]
	partToken := "tok-" + tag
	driftTs := s0.CommitTs.UTC()
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert(store.TableDriftEvents,
			[]string{"TableName", "RowKey", "CommitTs", "ModType", "ServerTransactionId", "DetectedAt"},
			[]any{"Entities", entRK, driftTs, "UPDATE", "txn-" + tag, spanner.CommitTimestamp},
		),
		spanner.Insert(store.TableStreamPartitions,
			[]string{"StreamName", "PartitionToken", "StartTs", "Watermark", "State"},
			[]any{streamName, partToken, driftTs.Add(-2 * time.Second), driftTs, store.StreamStateRunning},
		),
	})
	if err != nil {
		t.Fatalf("seed drift/partition: %v", err)
	}
	t.Cleanup(func() {
		_, _ = client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Delete(store.TableDriftEvents, spanner.Key{"Entities", entRK, driftTs}),
			spanner.Delete(store.TableStreamPartitions, spanner.Key{streamName, partToken}),
		})
	})

	// Flag and contain s0 so we get a CONTAINED incident, quarantined rows, and a COMPENSATION_REQUIRED action.
	resp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+s0.StepID+`","reason":"`+tag+`","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("POST /v1/incidents: %v", err)
	}
	var inc contain.Incident
	if err := json.NewDecoder(resp.Body).Decode(&inc); err != nil {
		t.Fatalf("decode incident: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || inc.Phase != store.IncidentPhaseContained {
		t.Fatalf("POST /v1/incidents = %d %+v", resp.StatusCode, inc)
	}

	// Capture row counts across all Retcon tables before exercising read-only dashboard endpoints (I6, I12).
	beforeCounts := snapshotTableCounts(t, client)

	// 1. GET /v1/overview.
	var ov dashboard.Overview
	if code := getJSON(t, srv.URL+"/v1/overview", &ov); code != http.StatusOK {
		t.Fatalf("GET /v1/overview = %d", code)
	}
	if ov.IncidentsByPhase[store.IncidentPhaseContained] < 1 ||
		ov.ActionsByStatus[store.ActionStatusCompensationRequired] < 1 ||
		ov.ActiveQuarantinedRows < 1 || ov.TotalDriftEvents < 1 ||
		ov.TotalSteps < 3 || ov.QuarantinedSteps < 3 {
		t.Fatalf("unexpected overview counts: %+v", ov)
	}
	foundComp, foundDrift, foundPart := false, false, false
	for _, a := range ov.CompensationActions {
		if a.ActionID == s0.ActionIDs[0] {
			foundComp = true
		}
	}
	for _, d := range ov.RecentDrift {
		if d.Table == "Entities" && d.RowKey == entRK {
			foundDrift = true
		}
	}
	for _, p := range ov.Partitions {
		if p.StreamName == streamName && p.PartitionToken == partToken {
			foundPart = true
			if p.LagSeconds < 0 {
				t.Fatalf("expected non-negative lag_seconds, got %v", p.LagSeconds)
			}
		}
	}
	if !foundComp || !foundDrift || !foundPart {
		t.Fatalf("overview missing seeded rows: comp=%v drift=%v part=%v", foundComp, foundDrift, foundPart)
	}

	// 2. GET /v1/incidents with phase filter and pagination.
	var incList dashboard.IncidentList
	if code := getJSON(t, srv.URL+"/v1/incidents?phase=CONTAINED&limit=50&offset=0", &incList); code != http.StatusOK {
		t.Fatalf("GET /v1/incidents = %d", code)
	}
	foundInc := false
	for _, it := range incList.Incidents {
		if it.IncidentID == inc.IncidentID {
			foundInc = true
			if it.Steps != 3 || it.OpenReviews != 0 {
				t.Fatalf("incident summary = %+v, want steps=3 open_reviews=0", it)
			}
		}
	}
	if !foundInc {
		t.Fatalf("incident %s not found in GET /v1/incidents", inc.IncidentID)
	}

	// 3. GET /v1/steps filtered by run_id and incident_id with pagination (limit=2).
	var stepPage1 dashboard.StepList
	q := url.Values{"run_id": {runID}, "incident_id": {inc.IncidentID}, "status": {"QUARANTINED"}, "limit": {"2"}, "offset": {"0"}}
	if code := getJSON(t, srv.URL+"/v1/steps?"+q.Encode(), &stepPage1); code != http.StatusOK {
		t.Fatalf("GET /v1/steps page 1 = %d", code)
	}
	if len(stepPage1.Steps) != 2 || !stepPage1.HasMore || stepPage1.NextOffset != 2 {
		t.Fatalf("stepPage1 = %+v, want 2 rows has_more=true next_offset=2", stepPage1)
	}
	if stepPage1.Steps[0].StepID != s2.StepID || stepPage1.Steps[1].StepID != s1.StepID {
		t.Fatalf("unexpected DESC ordering: %+v", stepPage1.Steps)
	}
	q.Set("offset", "2")
	var stepPage2 dashboard.StepList
	if code := getJSON(t, srv.URL+"/v1/steps?"+q.Encode(), &stepPage2); code != http.StatusOK {
		t.Fatalf("GET /v1/steps page 2 = %d", code)
	}
	if len(stepPage2.Steps) != 1 || stepPage2.HasMore || stepPage2.Steps[0].StepID != s0.StepID {
		t.Fatalf("stepPage2 = %+v", stepPage2)
	}

	// 4. GET /v1/steps/{id} + 404.
	var detail dashboard.StepDetail
	if code := getJSON(t, srv.URL+"/v1/steps/"+s0.StepID, &detail); code != http.StatusOK {
		t.Fatalf("GET /v1/steps/{id} = %d", code)
	}
	if len(detail.NextStepIDs) != 1 || detail.NextStepIDs[0] != s1.StepID ||
		len(detail.Scopes) != 1 || len(detail.Writes) != 1 ||
		len(detail.Handoffs) != 1 || len(detail.Actions) != 1 {
		t.Fatalf("unexpected step detail: %+v", detail)
	}
	if code := getJSON(t, srv.URL+"/v1/steps/"+uuid.NewString(), nil); code != http.StatusNotFound {
		t.Fatalf("missing step = %d, want 404", code)
	}

	// 5. Verify zero mutations after reading (I6, I12).
	afterCounts := snapshotTableCounts(t, client)
	for tbl, before := range beforeCounts {
		if afterCounts[tbl] != before {
			t.Fatalf("read-only dashboard API mutated table %s: %d -> %d", tbl, before, afterCounts[tbl])
		}
	}
}

func TestI6_I12_DashboardReadOnly_LineageForwardUpstreamRowCarryAndRestoredCutoff(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	srv := httptest.NewServer(api.NewServer(client))
	defer srv.Close()

	tag := "lin-" + uuid.NewString()[:8]
	entID := "e-" + tag
	entRK := store.MustRowKey(entID)
	recID := "r-" + tag
	recRK := store.MustRowKey(recID)

	// s0 inserts Entity and Record.
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpInsert, RowKey: entRK, Columns: map[string]any{"EntityId": entID, "Label": "Beta", "AttrB": "alpha"}},
			{TableName: "Records", Op: store.OpInsert, RowKey: recRK, Columns: map[string]any{"RecordId": recID, "EntityId": entID, "Amount": int64(1000), "Score": int64(0), "State": "open"}},
		},
	})
	// sPoison (child turn of s0) poisons Records.Score.
	sPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "a-" + tag,
		RunID:      "run-" + tag,
		TurnSeq:    2,
		PrevStepID: s0.StepID,
		SnapshotTs: s0.CommitTs,
		Writes: []testdb.RowMutation{{
			TableName: "Records",
			Op:        store.OpUpdate,
			RowKey:    recRK,
			Columns:   map[string]any{"RecordId": recID, "Score": int64(90)},
		}},
	})
	// sClean blindly updates Records.State, overwriting RetconStepId.
	sClean := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "clean-" + tag,
		Writes: []testdb.RowMutation{{
			TableName: "Records",
			Op:        store.OpUpdate,
			RowKey:    recRK,
			Columns:   map[string]any{"RecordId": recID, "State": "queued"},
		}},
	})
	// sReader reads Records after sClean (SourceStepId = sClean) -> reached via ROW_CARRY from sPoison.
	sReader := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "reader-" + tag,
		SnapshotTs: sClean.CommitTs,
		Reads:      []testdb.ReadInput{{SourceStepID: sClean.StepID, TableName: "Records", RowKey: recRK, SnapshotTs: sClean.CommitTs}},
	})

	// Flag sPoison -> contains sPoison and sReader (not sClean), then resolve so RestoredTs is set.
	flagResp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+sPoison.StepID+`","reason":"`+tag+`","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("flag: %v", err)
	}
	var inc contain.Incident
	_ = json.NewDecoder(flagResp.Body).Decode(&inc)
	_ = flagResp.Body.Close()

	resResp, err := http.Post(srv.URL+"/v1/incidents/"+inc.IncidentID+"/resolve", "application/json", nil)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	_ = resResp.Body.Close()
	if resResp.StatusCode != http.StatusOK {
		t.Fatalf("resolve status = %d", resResp.StatusCode)
	}

	// Read a post-restore timestamp and commit sAfter reading Records after restore.
	var afterTs time.Time
	tsIter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT CURRENT_TIMESTAMP()"})
	row, err := tsIter.Next()
	tsIter.Stop()
	if err != nil {
		t.Fatalf("CURRENT_TIMESTAMP: %v", err)
	}
	if err := row.Columns(&afterTs); err != nil {
		t.Fatalf("scan CURRENT_TIMESTAMP: %v", err)
	}
	sAfter := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "after-" + tag,
		SnapshotTs: afterTs,
		Reads:      []testdb.ReadInput{{SourceStepID: sClean.StepID, TableName: "Records", RowKey: recRK, SnapshotTs: afterTs}},
	})

	// Forward + upstream from sPoison.
	var g dashboard.LineageGraph
	if code := getJSON(t, srv.URL+"/v1/lineage/"+sPoison.StepID+"?direction=both&max_depth=5&max_nodes=50", &g); code != http.StatusOK {
		t.Fatalf("GET lineage = %d", code)
	}
	nodes := map[string]dashboard.LineageNode{}
	for _, n := range g.Nodes {
		nodes[n.StepID] = n
	}
	if nodes[s0.StepID].Depth != -1 || nodes[sPoison.StepID].Depth != 0 || nodes[sReader.StepID].Depth != 1 {
		t.Fatalf("unexpected depths: %+v", nodes)
	}
	if _, leaked := nodes[sAfter.StepID]; leaked {
		t.Fatalf("post-restore reader sAfter should not appear in forward lineage past RestoredTs")
	}
	sawRowCarry := false
	for _, e := range g.Edges {
		if e.Source == sPoison.StepID && e.Target == sReader.StepID && e.Kind == dashboard.EdgeKindRowCarry {
			sawRowCarry = true
		}
	}
	if !sawRowCarry {
		t.Fatalf("expected forward ROW_CARRY edge from sPoison to sReader, got %+v", g.Edges)
	}

	// Upstream from sReader sees sClean (direct) and sPoison (reverse ROW_CARRY).
	var ug dashboard.LineageGraph
	if code := getJSON(t, srv.URL+"/v1/lineage/"+sReader.StepID+"?direction=upstream", &ug); code != http.StatusOK {
		t.Fatalf("GET upstream lineage = %d", code)
	}
	uNodes := map[string]bool{}
	for _, n := range ug.Nodes {
		uNodes[n.StepID] = true
	}
	if !uNodes[sClean.StepID] || !uNodes[sPoison.StepID] || !uNodes[s0.StepID] {
		t.Fatalf("upstream lineage missing expected ancestors: %+v", ug.Nodes)
	}

	// Truncation check: max_depth=0 from sPoison.
	var tg dashboard.LineageGraph
	if code := getJSON(t, srv.URL+"/v1/lineage/"+sPoison.StepID+"?direction=forward&max_depth=0", &tg); code != http.StatusOK {
		t.Fatalf("GET truncated lineage = %d", code)
	}
	if !tg.Truncated || len(tg.Nodes) != 1 {
		t.Fatalf("expected truncated=true with 1 node, got %+v", tg)
	}

	// Missing step -> 404.
	if code := getJSON(t, srv.URL+"/v1/lineage/"+uuid.NewString(), nil); code != http.StatusNotFound {
		t.Fatalf("missing lineage step = %d, want 404", code)
	}
}

func TestI6_I12_DashboardReadOnly_TablesFilterVectorSummaryHistoryAndMVCCDiff(t *testing.T) {
	client := testdb.Client(t)
	srv := httptest.NewServer(api.NewServer(client))
	defer srv.Close()

	// 1. GET /v1/tables discovers business tables (incl. app.Assets) and flags Embeddings.Embedding as vector.
	var tblList dashboard.TableList
	if code := getJSON(t, srv.URL+"/v1/tables", &tblList); code != http.StatusOK {
		t.Fatalf("GET /v1/tables = %d", code)
	}
	sawEntities, sawAssets, sawEmbeddingVec := false, false, false
	for _, tbl := range tblList.Tables {
		if tbl.Name == store.TableAgentSteps || tbl.Name == "AgentSteps" || tbl.Name == "Actions" || tbl.Name == "UntrackedNotes" {
			t.Fatalf("internal/untracked table %s must not appear in GET /v1/tables", tbl.Name)
		}
		if tbl.Name == "Entities" {
			sawEntities = true
		}
		if tbl.Name == "app.Assets" {
			sawAssets = true
		}
		if tbl.Name == "Embeddings" {
			for _, c := range tbl.Columns {
				if c.Name == "Embedding" && c.IsVector {
					sawEmbeddingVec = true
				}
			}
		}
	}
	if !sawEntities || !sawAssets || !sawEmbeddingVec {
		t.Fatalf("tables = %+v (sawEntities=%v sawAssets=%v sawEmbeddingVec=%v)", tblList.Tables, sawEntities, sawAssets, sawEmbeddingVec)
	}

	// Unknown, internal, untracked, and SQL-injection table names -> 404.
	for _, bad := range []string{"NoSuchTable", store.TableAgentSteps, "Actions", "UntrackedNotes", "a.b.c", "app.", url.PathEscape("Entities;DROP TABLE retcon.Incidents")} {
		if code := getJSON(t, srv.URL+"/v1/tables/"+bad+"/rows", nil); code != http.StatusNotFound {
			t.Fatalf("GET /v1/tables/%s/rows = %d, want 404", bad, code)
		}
	}

	// Seed Entities (insert -> update), EntityLinks (composite PK), and Embeddings (768-dim vector insert -> update).
	tag := "tbl-" + uuid.NewString()[:8]
	e1 := "e1-" + tag
	e2 := "e2-" + tag
	e1RK := store.MustRowKey(e1)
	linkRK := store.MustRowKey(e1, e2)
	embID := "m-" + tag
	embRK := store.MustRowKey(embID)

	vec1 := make([]float32, 768)
	vec1[0] = 0.5
	vec2 := make([]float32, 768)
	vec2[0] = 0.9

	sIns := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpInsert, RowKey: e1RK, Columns: map[string]any{"EntityId": e1, "Label": "Ada", "AttrB": "alpha"}},
			{TableName: "Entities", Op: store.OpInsert, RowKey: store.MustRowKey(e2), Columns: map[string]any{"EntityId": e2, "Label": "Grace", "AttrB": "beta"}},
			{TableName: "EntityLinks", Op: store.OpInsert, RowKey: linkRK, Columns: map[string]any{"EntityId": e1, "LinkedEntityId": e2, "Relation": "linked"}},
			{TableName: "Embeddings", Op: store.OpInsert, RowKey: embRK, Columns: map[string]any{"EmbeddingId": embID, "EntityId": e1, "OwnerId": "a-" + tag, "Content": "v1", "Embedding": vec1}},
		},
	})
	sUpd := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "Entities", Op: store.OpUpdate, RowKey: e1RK, Columns: map[string]any{"EntityId": e1, "AttrB": "gamma"}},
			{TableName: "Embeddings", Op: store.OpUpdate, RowKey: embRK, Columns: map[string]any{"EmbeddingId": embID, "Embedding": vec2}},
		},
	})

	// Quarantine sUpd so e1 is quarantined and e2 is not.
	flagResp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+sUpd.StepID+`","reason":"`+tag+`","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("flag sUpd: %v", err)
	}
	var inc contain.Incident
	_ = json.NewDecoder(flagResp.Body).Decode(&inc)
	_ = flagResp.Body.Close()

	// Exact RowKey on composite PK EntityLinks.
	var linkRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/EntityLinks/rows?pk="+url.QueryEscape(linkRK), &linkRows); code != http.StatusOK {
		t.Fatalf("GET EntityLinks rows = %d", code)
	}
	if len(linkRows.Rows) != 1 || linkRows.Rows[0].RowKey != linkRK {
		t.Fatalf("EntityLinks rows = %+v", linkRows.Rows)
	}

	// Substring PK + quarantined=true/false + step_id on Entities.
	var qRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/rows?pk="+url.QueryEscape(tag)+"&quarantined=true", &qRows); code != http.StatusOK {
		t.Fatalf("GET quarantined Entities = %d", code)
	}
	if len(qRows.Rows) != 1 || qRows.Rows[0].RowKey != e1RK || !qRows.Rows[0].Quarantined || len(qRows.Rows[0].IncidentIDs) != 1 {
		t.Fatalf("quarantined Entities = %+v", qRows.Rows)
	}

	var cleanRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/rows?pk="+url.QueryEscape(tag)+"&quarantined=false", &cleanRows); code != http.StatusOK {
		t.Fatalf("GET clean Entities = %d", code)
	}
	if len(cleanRows.Rows) != 1 || cleanRows.Rows[0].RowKey != store.MustRowKey(e2) || cleanRows.Rows[0].Quarantined {
		t.Fatalf("clean Entities = %+v", cleanRows.Rows)
	}

	// Vector summarization on Embeddings/rows.
	var embRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/Embeddings/rows?step_id="+url.QueryEscape(sUpd.StepID), &embRows); code != http.StatusOK {
		t.Fatalf("GET Embeddings rows = %d", code)
	}
	if len(embRows.Rows) != 1 {
		t.Fatalf("Embeddings rows = %+v", embRows.Rows)
	}
	embMap, ok := embRows.Rows[0].Values["Embedding"].(map[string]any)
	if !ok || embMap["__retcon_vector__"] != true || embMap["length"] != float64(768) || embMap["element_type"] != "FLOAT32" {
		t.Fatalf("Embedding not summarized: %#v", embRows.Rows[0].Values["Embedding"])
	}

	// History on e1 (ordered CommitTs DESC, includes quarantine interval).
	var hist dashboard.RowHistory
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/history?row_key="+url.QueryEscape(e1RK), &hist); code != http.StatusOK {
		t.Fatalf("GET history = %d", code)
	}
	if len(hist.Writes) != 2 || hist.Writes[0].StepID != sUpd.StepID || hist.Writes[1].StepID != sIns.StepID {
		t.Fatalf("unexpected history writes: %+v", hist.Writes)
	}
	if len(hist.QuarantineIntervals) != 1 || hist.QuarantineIntervals[0].IncidentID != inc.IncidentID || hist.QuarantineIntervals[0].RestoredTs != nil {
		t.Fatalf("unexpected quarantine intervals: %+v", hist.QuarantineIntervals)
	}

	// MVCC diff: insert (before == nil) and update (AttrB changed, tracking cols excluded).
	var diffIns dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/diff?row_key="+url.QueryEscape(e1RK)+"&commit_ts="+url.QueryEscape(sIns.CommitTs.UTC().Format(time.RFC3339Nano)), &diffIns); code != http.StatusOK {
		t.Fatalf("GET insert diff = %d", code)
	}
	if diffIns.RetentionExpired || diffIns.Before != nil || diffIns.After == nil || diffIns.After["AttrB"] != "alpha" {
		t.Fatalf("insert diff = %+v", diffIns)
	}

	var diffUpd dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/diff?row_key="+url.QueryEscape(e1RK)+"&commit_ts="+url.QueryEscape(sUpd.CommitTs.UTC().Format(time.RFC3339Nano)), &diffUpd); code != http.StatusOK {
		t.Fatalf("GET update diff = %d", code)
	}
	if diffUpd.RetentionExpired || len(diffUpd.ChangedColumns) != 1 || diffUpd.ChangedColumns[0] != "AttrB" ||
		diffUpd.Before["AttrB"] != "alpha" || diffUpd.After["AttrB"] != "gamma" {
		t.Fatalf("update diff = %+v", diffUpd)
	}

	// MVCC diff on Embeddings detects Embedding change while summarizing both sides.
	var diffVec dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Embeddings/diff?row_key="+url.QueryEscape(embRK)+"&commit_ts="+url.QueryEscape(sUpd.CommitTs.UTC().Format(time.RFC3339Nano)), &diffVec); code != http.StatusOK {
		t.Fatalf("GET vector diff = %d", code)
	}
	if len(diffVec.ChangedColumns) != 1 || diffVec.ChangedColumns[0] != "Embedding" {
		t.Fatalf("vector diff changed_columns = %v, want [Embedding]", diffVec.ChangedColumns)
	}
	if m, ok := diffVec.After["Embedding"].(map[string]any); !ok || m["__retcon_vector__"] != true {
		t.Fatalf("vector diff did not summarize after Embedding: %#v", diffVec.After["Embedding"])
	}

	// MVCC diff at a pre-creation/absent-row timestamp returns HTTP 200 with null before/after and empty changed_columns.
	var diffPre dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/diff?row_key="+url.QueryEscape(e1RK)+"&commit_ts=2020-01-01T00:00:00Z", &diffPre); code != http.StatusOK {
		t.Fatalf("GET pre-creation diff = %d, want 200", code)
	}
	if diffPre.Before != nil || diffPre.After != nil || len(diffPre.ChangedColumns) != 0 {
		t.Fatalf("pre-creation diff = %+v", diffPre)
	}

	// MVCC diff with future timestamp fails fast with HTTP 400 instead of stalling on TrueTime.
	if code := getJSON(t, srv.URL+"/v1/tables/Entities/diff?row_key="+url.QueryEscape(e1RK)+"&commit_ts=2099-01-01T00:00:00Z", nil); code != http.StatusBadRequest {
		t.Fatalf("GET future diff = %d, want 400", code)
	}
}

func TestM6_1_I6_I7_I12_NamedSchemaAsset_ContainResolveAndDashboard(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	srv := httptest.NewServer(api.NewServer(client))
	defer srv.Close()

	tag := "asset-" + uuid.NewString()[:8]
	assetID := "ast-" + tag
	healthyAssetID := "ast-ok-" + tag
	assetRK := store.MustRowKey(assetID)
	healthyAssetRK := store.MustRowKey(healthyAssetID)

	// 1. Seed initial clean rows in named-schema table app.Assets.
	seed := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "importer",
		Kind:    store.StepKindImport,
		Writes: []testdb.RowMutation{
			{
				TableName: "app.Assets",
				Op:        store.OpInsert,
				RowKey:    assetRK,
				Columns:   map[string]any{"AssetId": assetID, "OwnerEntityId": "ent-1", "Status": "ACTIVE", "Value": int64(100)},
			},
			{
				TableName: "app.Assets",
				Op:        store.OpInsert,
				RowKey:    healthyAssetRK,
				Columns:   map[string]any{"AssetId": healthyAssetID, "OwnerEntityId": "ent-2", "Status": "ACTIVE", "Value": int64(50)},
			},
		},
	})

	// 2. Poison step mutates Status on app.Assets[assetID].
	poison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "agent-" + tag,
		Writes: []testdb.RowMutation{{
			TableName: "app.Assets",
			Op:        store.OpUpdate,
			RowKey:    assetRK,
			Columns:   map[string]any{"AssetId": assetID, "Status": "COMPROMISED"},
		}},
	})

	// 3. Disjoint healthy edit updates Value on app.Assets[assetID] (I7 merge target).
	testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "human-" + tag,
		Kind:    store.StepKindHuman,
		Writes: []testdb.RowMutation{{
			TableName: "app.Assets",
			Op:        store.OpUpdate,
			RowKey:    assetRK,
			Columns:   map[string]any{"AssetId": assetID, "Value": int64(250)},
		}},
	})

	// 4. Dry-run preview (I12) plans MERGE on app.Assets without mutating it.
	prevResp, err := http.Post(srv.URL+"/v1/preview", "application/json",
		bytes.NewBufferString(`{"step_id":"`+poison.StepID+`"}`))
	if err != nil {
		t.Fatalf("POST /v1/preview: %v", err)
	}
	var preview resolve.PreviewResult
	if err := json.NewDecoder(prevResp.Body).Decode(&preview); err != nil {
		t.Fatalf("decode preview: %v", err)
	}
	_ = prevResp.Body.Close()
	if prevResp.StatusCode != http.StatusOK || preview.Summary.RowsToMerge != 1 {
		t.Fatalf("POST /v1/preview = %d summary=%+v", prevResp.StatusCode, preview.Summary)
	}
	var statusAfterPreview string
	if row, err := client.Single().ReadRow(ctx, "app.Assets", spanner.Key{assetID}, []string{"Status"}); err != nil || row.Columns(&statusAfterPreview) != nil || statusAfterPreview != "COMPROMISED" {
		t.Fatalf("I12 violated on app.Assets: status=%q err=%v", statusAfterPreview, err)
	}

	// 5. Flag & contain poison step.
	flagResp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+poison.StepID+`","reason":"`+tag+`","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("POST /v1/incidents: %v", err)
	}
	var inc contain.Incident
	if err := json.NewDecoder(flagResp.Body).Decode(&inc); err != nil {
		t.Fatalf("decode incident: %v", err)
	}
	_ = flagResp.Body.Close()
	if flagResp.StatusCode != http.StatusOK || inc.Phase != store.IncidentPhaseContained {
		t.Fatalf("POST /v1/incidents = %d %+v", flagResp.StatusCode, inc)
	}

	// 6. Dashboard browsing endpoints on named-schema app.Assets (I12).
	var tblList dashboard.TableList
	if code := getJSON(t, srv.URL+"/v1/tables", &tblList); code != http.StatusOK {
		t.Fatalf("GET /v1/tables = %d", code)
	}
	foundAssetTbl := false
	for _, tbl := range tblList.Tables {
		if tbl.Name == "app.Assets" {
			foundAssetTbl = true
			break
		}
	}
	if !foundAssetTbl {
		t.Fatalf("GET /v1/tables missing app.Assets: %+v", tblList.Tables)
	}

	var qRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/app.Assets/rows?pk="+url.QueryEscape(tag)+"&quarantined=true", &qRows); code != http.StatusOK {
		t.Fatalf("GET /v1/tables/app.Assets/rows (quarantined) = %d", code)
	}
	if len(qRows.Rows) != 1 || qRows.Rows[0].RowKey != assetRK || !qRows.Rows[0].Quarantined {
		t.Fatalf("unexpected quarantined app.Assets rows: %+v", qRows.Rows)
	}

	var hist dashboard.RowHistory
	if code := getJSON(t, srv.URL+"/v1/tables/app.Assets/history?row_key="+url.QueryEscape(assetRK), &hist); code != http.StatusOK {
		t.Fatalf("GET /v1/tables/app.Assets/history = %d", code)
	}
	if len(hist.Writes) != 3 || len(hist.QuarantineIntervals) != 1 || hist.QuarantineIntervals[0].IncidentID != inc.IncidentID {
		t.Fatalf("unexpected app.Assets history: writes=%d intervals=%+v", len(hist.Writes), hist.QuarantineIntervals)
	}

	var diff dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/app.Assets/diff?row_key="+url.QueryEscape(assetRK)+"&commit_ts="+url.QueryEscape(poison.CommitTs.UTC().Format(time.RFC3339Nano)), &diff); code != http.StatusOK {
		t.Fatalf("GET /v1/tables/app.Assets/diff = %d", code)
	}
	if diff.RetentionExpired || len(diff.ChangedColumns) != 1 || diff.ChangedColumns[0] != "Status" ||
		diff.Before["Status"] != "ACTIVE" || diff.After["Status"] != "COMPROMISED" {
		t.Fatalf("unexpected app.Assets diff: %+v", diff)
	}

	// 7. Resolve incident -> MVCC column-level merge restores Status=ACTIVE while keeping Value=250 (I6, I7).
	resResp, err := http.Post(srv.URL+"/v1/incidents/"+inc.IncidentID+"/resolve", "application/json", nil)
	if err != nil {
		t.Fatalf("POST resolve: %v", err)
	}
	var res resolve.ResolveResult
	if err := json.NewDecoder(resResp.Body).Decode(&res); err != nil {
		t.Fatalf("decode resolve: %v", err)
	}
	_ = resResp.Body.Close()
	if resResp.StatusCode != http.StatusOK || res.Phase != store.IncidentPhaseResolved {
		t.Fatalf("POST resolve = %d %+v", resResp.StatusCode, res)
	}

	var gotStatus string
	var gotValue int64
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "app.Assets", spanner.Key{assetID}, []string{"Status", "Value"})
	if err != nil || row.Columns(&gotStatus, &gotValue) != nil {
		t.Fatalf("read app.Assets after resolve: err=%v", err)
	}
	if gotStatus != "ACTIVE" || gotValue != 250 {
		t.Fatalf("I7 merge failed on app.Assets: status=%q value=%d, want (ACTIVE, 250)", gotStatus, gotValue)
	}

	// Healthy row in app.Assets outside the cone must remain untouched (I6).
	var hStatus, hStep string
	var hValue int64
	hRow, err := client.Single().WithTimestampBound(spanner.StrongRead()).
		ReadRow(ctx, "app.Assets", spanner.Key{healthyAssetID}, []string{"Status", "Value", store.ColRetconStepID})
	if err != nil || hRow.Columns(&hStatus, &hValue, &hStep) != nil {
		t.Fatalf("read healthy app.Assets: err=%v", err)
	}
	if hStatus != "ACTIVE" || hValue != 50 || hStep != seed.StepID {
		t.Fatalf("I6 violated on healthy app.Assets: (%q, %d, %q), want (ACTIVE, 50, %q)", hStatus, hValue, hStep, seed.StepID)
	}
}

func mustRat(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("invalid numeric literal %q", s)
	}
	return r
}

func TestM6_2_I6_I12_Dashboard_TypedItemsAndBinaryKeys(t *testing.T) {
	client := testdb.Client(t)
	srv := httptest.NewServer(api.NewServer(client))
	defer srv.Close()

	// 1. GET /v1/tables discovers TypedItems (7 PKs) and BinaryKeys (BYTES PK).
	var tblList dashboard.TableList
	if code := getJSON(t, srv.URL+"/v1/tables", &tblList); code != http.StatusOK {
		t.Fatalf("GET /v1/tables = %d", code)
	}
	var sawTyped, sawBinary bool
	for _, tbl := range tblList.Tables {
		if tbl.Name == "TypedItems" && len(tbl.PrimaryKeys) == 7 {
			sawTyped = true
		}
		if tbl.Name == "BinaryKeys" && len(tbl.PrimaryKeys) == 1 && tbl.PrimaryKeys[0] == "KeyBytes" {
			sawBinary = true
		}
	}
	if !sawTyped || !sawBinary {
		t.Fatalf("expected TypedItems(7 PKs) and BinaryKeys in GET /v1/tables (sawTyped=%v sawBinary=%v)", sawTyped, sawBinary)
	}

	// 2. Seed two TypedItems rows sharing the same UUID (differing in KeyStr) plus a BinaryKeys row with non-UTF8 bytes.
	sharedUUID := uuid.New()
	ts1 := time.Date(2026, 12, 26, 12, 0, 0, 500_000_000, time.UTC)
	ts2 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	d := civil.Date{Year: 2026, Month: time.December, Day: 26}
	raw1 := []byte{0xde, 0xad, 0xbe, 0xef, 0x11, 0x22}
	raw2 := []byte{}
	binRaw := append([]byte{0xca, 0xfe, 0xba, 0xbe}, sharedUUID[:6]...)
	binB64 := base64.StdEncoding.EncodeToString(binRaw)

	pkTypes := []string{"UUID", "TIMESTAMP", "DATE", "BYTES", "BOOL", "INT64", "STRING"}
	rk1, err := store.RowKeyTyped([]any{sharedUUID, ts1, d, raw1, true, int64(-10), "q-row"}, pkTypes)
	if err != nil {
		t.Fatalf("RowKeyTyped rk1: %v", err)
	}
	rk2, err := store.RowKeyTyped([]any{sharedUUID, ts2, d, raw2, false, int64(20), "clean-row"}, pkTypes)
	if err != nil {
		t.Fatalf("RowKeyTyped rk2: %v", err)
	}
	rkBin, err := store.RowKeyTyped([]any{binRaw}, []string{"BYTES"})
	if err != nil {
		t.Fatalf("RowKeyTyped rkBin: %v", err)
	}

	sIns := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "typed-seed",
		Writes: []testdb.RowMutation{
			{
				TableName: "TypedItems",
				Op:        store.OpInsert,
				RowKey:    rk1,
				Columns: map[string]any{
					"KeyUuid": sharedUUID, "KeyTs": ts1, "KeyDate": d, "KeyBytes": raw1,
					"KeyBool": true, "KeyInt": int64(-10), "KeyStr": "q-row",
					"Payload": "v1", "Amount": mustRat(t, "12.50"),
				},
			},
			{
				TableName: "TypedItems",
				Op:        store.OpInsert,
				RowKey:    rk2,
				Columns: map[string]any{
					"KeyUuid": sharedUUID, "KeyTs": ts2, "KeyDate": d, "KeyBytes": raw2,
					"KeyBool": false, "KeyInt": int64(20), "KeyStr": "clean-row",
					"Payload": "ok", "Amount": mustRat(t, "99.00"),
				},
			},
			{
				TableName: "BinaryKeys",
				Op:        store.OpInsert,
				RowKey:    rkBin,
				Columns:   map[string]any{"KeyBytes": binRaw, "Label": "bin-v1"},
			},
		},
	})

	sUpd := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "typed-upd",
		Writes: []testdb.RowMutation{{
			TableName: "TypedItems",
			Op:        store.OpUpdate,
			RowKey:    rk1,
			Columns: map[string]any{
				"KeyUuid": sharedUUID, "KeyTs": ts1, "KeyDate": d, "KeyBytes": raw1,
				"KeyBool": true, "KeyInt": int64(-10), "KeyStr": "q-row",
				"Payload": "v2",
			},
		}},
	})

	// 3. Flag & contain sUpd so rk1 is quarantined while rk2 stays clean (I6).
	flagResp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+sUpd.StepID+`","reason":"typed-pk-test","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("POST /v1/incidents: %v", err)
	}
	var inc contain.Incident
	_ = json.NewDecoder(flagResp.Body).Decode(&inc)
	_ = flagResp.Body.Close()
	if flagResp.StatusCode != http.StatusOK || inc.Phase != store.IncidentPhaseContained {
		t.Fatalf("POST /v1/incidents = %d %+v", flagResp.StatusCode, inc)
	}

	// 4. Exact pk= lookup + quarantined=true/false 7-type UNNEST CTE filters on TypedItems (I12).
	var exactRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/TypedItems/rows?pk="+url.QueryEscape(rk1), &exactRows); code != http.StatusOK {
		t.Fatalf("GET TypedItems exact pk = %d", code)
	}
	if len(exactRows.Rows) != 1 || exactRows.Rows[0].RowKey != rk1 || !exactRows.Rows[0].Quarantined {
		t.Fatalf("TypedItems exact pk rows = %+v", exactRows.Rows)
	}

	var qRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/TypedItems/rows?pk="+url.QueryEscape(sharedUUID.String())+"&quarantined=true", &qRows); code != http.StatusOK {
		t.Fatalf("GET TypedItems quarantined=true = %d", code)
	}
	if len(qRows.Rows) != 1 || qRows.Rows[0].RowKey != rk1 {
		t.Fatalf("TypedItems quarantined=true = %+v, want [%s]", qRows.Rows, rk1)
	}

	var cleanRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/TypedItems/rows?pk="+url.QueryEscape(sharedUUID.String())+"&quarantined=false", &cleanRows); code != http.StatusOK {
		t.Fatalf("GET TypedItems quarantined=false = %d", code)
	}
	if len(cleanRows.Rows) != 1 || cleanRows.Rows[0].RowKey != rk2 || cleanRows.Rows[0].Quarantined {
		t.Fatalf("TypedItems quarantined=false = %+v, want [%s]", cleanRows.Rows, rk2)
	}

	// 5. Substring pk= filter on BinaryKeys (exercises TO_BASE64 on non-UTF8 BYTES).
	var binRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/BinaryKeys/rows?pk="+url.QueryEscape(binB64[:10]), &binRows); code != http.StatusOK {
		t.Fatalf("GET BinaryKeys rows = %d", code)
	}
	if len(binRows.Rows) != 1 || binRows.Rows[0].RowKey != rkBin {
		t.Fatalf("BinaryKeys rows = %+v, want [%s]", binRows.Rows, rkBin)
	}

	// 6. History and MVCC diff on TypedItems (I12).
	var hist dashboard.RowHistory
	if code := getJSON(t, srv.URL+"/v1/tables/TypedItems/history?row_key="+url.QueryEscape(rk1), &hist); code != http.StatusOK {
		t.Fatalf("GET TypedItems history = %d", code)
	}
	if len(hist.Writes) != 2 || hist.Writes[0].StepID != sUpd.StepID || hist.Writes[1].StepID != sIns.StepID || len(hist.QuarantineIntervals) != 1 {
		t.Fatalf("unexpected TypedItems history: %+v", hist)
	}

	var diff dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/TypedItems/diff?row_key="+url.QueryEscape(rk1)+"&commit_ts="+url.QueryEscape(sUpd.CommitTs.UTC().Format(time.RFC3339Nano)), &diff); code != http.StatusOK {
		t.Fatalf("GET TypedItems diff = %d", code)
	}
	if diff.RetentionExpired || len(diff.ChangedColumns) != 1 || diff.ChangedColumns[0] != "Payload" ||
		diff.Before["Payload"] != "v1" || diff.After["Payload"] != "v2" {
		t.Fatalf("unexpected TypedItems diff: %+v", diff)
	}
}

func TestM6_5_I6_I12_Dashboard_SidecarTableRowsStepFilterAndDiff(t *testing.T) {
	ctx := context.Background()
	client := testdb.Client(t)
	srv := httptest.NewServer(api.NewServer(client))
	defer srv.Close()

	// Register SidecarItems as SIDECAR in retcon.TrackedTables.
	if _, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate(
			store.TableTrackedTables,
			[]string{"TableName", "TrackingMode", "AttachedAt"},
			[]any{"SidecarItems", store.TrackingModeSidecar, spanner.CommitTimestamp},
		),
	}); err != nil {
		t.Fatalf("register SidecarItems: %v", err)
	}

	// 1. GET /v1/tables returns SidecarItems with tracking_mode == "SIDECAR".
	var tblList dashboard.TableList
	if code := getJSON(t, srv.URL+"/v1/tables", &tblList); code != http.StatusOK {
		t.Fatalf("GET /v1/tables = %d", code)
	}
	var sawSidecar bool
	for _, tbl := range tblList.Tables {
		if tbl.Name == "SidecarItems" {
			if tbl.TrackingMode != store.TrackingModeSidecar {
				t.Fatalf("SidecarItems TrackingMode = %q, want SIDECAR", tbl.TrackingMode)
			}
			sawSidecar = true
		}
	}
	if !sawSidecar {
		t.Fatalf("SidecarItems missing from GET /v1/tables: %+v", tblList.Tables)
	}

	tag := "scdash-" + uuid.NewString()[:8]
	id1 := "sc1-" + tag
	id2 := "sc2-" + tag
	rk1 := store.MustRowKey(id1)
	rk2 := store.MustRowKey(id2)

	sIns := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rk1, Sidecar: true, Columns: map[string]any{"ItemId": id1, "Title": "one", "Tag": "v1", "Value": int64(1)}},
			{TableName: "SidecarItems", Op: store.OpInsert, RowKey: rk2, Sidecar: true, Columns: map[string]any{"ItemId": id2, "Title": "two", "Tag": "v1", "Value": int64(2)}},
		},
	})
	sUpd := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "SidecarItems", Op: store.OpUpdate, RowKey: rk1, Sidecar: true, Columns: map[string]any{"ItemId": id1, "Tag": "v2"}},
		},
	})

	// Flag & contain sUpd so id1 is quarantined while id2 stays clean.
	flagResp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+sUpd.StepID+`","reason":"`+tag+`","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("POST /v1/incidents: %v", err)
	}
	var inc contain.Incident
	_ = json.NewDecoder(flagResp.Body).Decode(&inc)
	_ = flagResp.Body.Close()

	// 2. /rows populates RetconStepID and RetconCommitTs from retcon.RowHeads.
	var rows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/SidecarItems/rows?pk="+url.QueryEscape(tag), &rows); code != http.StatusOK {
		t.Fatalf("GET SidecarItems rows = %d", code)
	}
	if len(rows.Rows) != 2 {
		t.Fatalf("SidecarItems rows len = %d, want 2: %+v", len(rows.Rows), rows.Rows)
	}
	byRK := map[string]dashboard.TableRow{}
	for _, r := range rows.Rows {
		byRK[r.RowKey] = r
	}
	if r := byRK[rk1]; r.RetconStepID != sUpd.StepID || r.RetconCommitTs == nil || !r.Quarantined {
		t.Fatalf("unexpected sidecar row rk1: %+v", r)
	}
	if r := byRK[rk2]; r.RetconStepID != sIns.StepID || r.RetconCommitTs == nil || r.Quarantined {
		t.Fatalf("unexpected sidecar row rk2: %+v", r)
	}

	// 3. step_id= filter, step_id= + quarantined=true composition, and empty step_id match.
	var byStep dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/SidecarItems/rows?step_id="+url.QueryEscape(sUpd.StepID)+"&quarantined=true", &byStep); code != http.StatusOK {
		t.Fatalf("GET SidecarItems step_id+quarantined = %d", code)
	}
	if len(byStep.Rows) != 1 || byStep.Rows[0].RowKey != rk1 {
		t.Fatalf("step_id+quarantined rows = %+v, want [%s]", byStep.Rows, rk1)
	}

	var emptyStep dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/SidecarItems/rows?step_id="+url.QueryEscape(uuid.NewString()), &emptyStep); code != http.StatusOK {
		t.Fatalf("GET SidecarItems missing step_id = %d", code)
	}
	if len(emptyStep.Rows) != 0 || emptyStep.HasMore {
		t.Fatalf("missing step_id rows = %+v, want empty", emptyStep)
	}

	// 4. /history and /diff on SidecarItems (I12).
	var hist dashboard.RowHistory
	if code := getJSON(t, srv.URL+"/v1/tables/SidecarItems/history?row_key="+url.QueryEscape(rk1), &hist); code != http.StatusOK {
		t.Fatalf("GET SidecarItems history = %d", code)
	}
	if len(hist.Writes) != 2 || len(hist.QuarantineIntervals) != 1 || hist.QuarantineIntervals[0].IncidentID != inc.IncidentID {
		t.Fatalf("unexpected SidecarItems history: %+v", hist)
	}

	var diff dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/SidecarItems/diff?row_key="+url.QueryEscape(rk1)+"&commit_ts="+url.QueryEscape(sUpd.CommitTs.UTC().Format(time.RFC3339Nano)), &diff); code != http.StatusOK {
		t.Fatalf("GET SidecarItems diff = %d", code)
	}
	if diff.RetentionExpired || len(diff.ChangedColumns) != 1 || diff.ChangedColumns[0] != "Tag" ||
		diff.Before["Tag"] != "v1" || diff.After["Tag"] != "v2" {
		t.Fatalf("unexpected SidecarItems diff: %+v", diff)
	}
}
