//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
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
		"AgentSteps", "RowWrites", "StepInputs", "StepScopes",
		"Handoffs", "Actions", "Incidents", "QuarantinedRows",
		"ReviewItems", "DriftEvents", "StreamPartitions",
	}
	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()
	out := make(map[string]int64, len(tables))
	for _, tbl := range tables {
		iter := ro.Query(context.Background(), spanner.Statement{SQL: "SELECT COUNT(*) FROM `" + tbl + "`"})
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
	custID := "cust-" + tag
	custRK := store.MustRowKey(custID)

	rowLimit := int64(25)
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: agentID,
		RunID:   runID,
		TurnSeq: 1,
		Scopes: []testdb.ScopeSpec{{
			TableName: "Customers",
			Kind:      store.ScopeKindGet,
			Filters:   map[string]any{"CustomerId": custID},
			RowLimit:  &rowLimit,
		}},
		Writes: []testdb.RowMutation{{
			TableName: "Customers",
			Op:        store.OpInsert,
			RowKey:    custRK,
			Columns:   map[string]any{"CustomerId": custID, "Name": "Alice", "Tier": "standard"},
		}},
		Handoffs: []testdb.HandoffSpec{{
			ToAgent: "billing-" + tag,
			Payload: map[string]any{"note": "check"},
		}},
		Actions: []testdb.ActionSpec{{
			ActionType: "email_customer",
			Payload:    map[string]any{"to": "alice@example.com"},
			Status:     store.ActionStatusSent,
		}},
	})
	s1 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    agentID,
		RunID:      runID,
		TurnSeq:    2,
		PrevStepID: s0.StepID,
		SnapshotTs: s0.CommitTs,
		Reads:      []testdb.ReadInput{{SourceStepID: s0.StepID, TableName: "Customers", RowKey: custRK, SnapshotTs: s0.CommitTs}},
	})
	s2 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    agentID,
		RunID:      runID,
		TurnSeq:    3,
		PrevStepID: s1.StepID,
		SnapshotTs: s1.CommitTs,
	})

	// Seed a DriftEvents row and StreamPartitions rows owned strictly by this test tag.
	streamName := "DashStream_" + uuid.NewString()[:8]
	partToken := "tok-" + tag
	driftTs := s0.CommitTs.UTC()
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("DriftEvents",
			[]string{"TableName", "RowKey", "CommitTs", "ModType", "ServerTransactionId", "DetectedAt"},
			[]any{"Customers", custRK, driftTs, "UPDATE", "txn-" + tag, spanner.CommitTimestamp},
		),
		spanner.Insert("StreamPartitions",
			[]string{"StreamName", "PartitionToken", "StartTs", "Watermark", "State"},
			[]any{streamName, partToken, driftTs.Add(-2 * time.Second), driftTs, store.StreamStateRunning},
		),
	})
	if err != nil {
		t.Fatalf("seed drift/partition: %v", err)
	}
	t.Cleanup(func() {
		_, _ = client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Delete("DriftEvents", spanner.Key{"Customers", custRK, driftTs}),
			spanner.Delete("StreamPartitions", spanner.Key{streamName, partToken}),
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
		if d.Table == "Customers" && d.RowKey == custRK {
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
	custID := "c-" + tag
	custRK := store.MustRowKey(custID)
	orderID := "o-" + tag
	orderRK := store.MustRowKey(orderID)

	// s0 inserts Customer and Order.
	s0 := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "Customers", Op: store.OpInsert, RowKey: custRK, Columns: map[string]any{"CustomerId": custID, "Name": "Bob", "Tier": "basic"}},
			{TableName: "Orders", Op: store.OpInsert, RowKey: orderRK, Columns: map[string]any{"OrderId": orderID, "CustomerId": custID, "AmountCents": int64(1000), "DiscountPct": int64(0), "Status": "open"}},
		},
	})
	// sPoison (child turn of s0) poisons Orders.DiscountPct.
	sPoison := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "a-" + tag,
		RunID:      "run-" + tag,
		TurnSeq:    2,
		PrevStepID: s0.StepID,
		SnapshotTs: s0.CommitTs,
		Writes: []testdb.RowMutation{{
			TableName: "Orders",
			Op:        store.OpUpdate,
			RowKey:    orderRK,
			Columns:   map[string]any{"OrderId": orderID, "DiscountPct": int64(90)},
		}},
	})
	// sClean blindly updates Orders.Status, overwriting RetconStepId.
	sClean := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "clean-" + tag,
		Writes: []testdb.RowMutation{{
			TableName: "Orders",
			Op:        store.OpUpdate,
			RowKey:    orderRK,
			Columns:   map[string]any{"OrderId": orderID, "Status": "packed"},
		}},
	})
	// sReader reads Orders after sClean (SourceStepId = sClean) -> reached via ROW_CARRY from sPoison.
	sReader := testdb.Commit(t, client, testdb.StepSpec{
		AgentID:    "reader-" + tag,
		SnapshotTs: sClean.CommitTs,
		Reads:      []testdb.ReadInput{{SourceStepID: sClean.StepID, TableName: "Orders", RowKey: orderRK, SnapshotTs: sClean.CommitTs}},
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

	// Read a post-restore timestamp and commit sAfter reading Orders after restore.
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
		Reads:      []testdb.ReadInput{{SourceStepID: sClean.StepID, TableName: "Orders", RowKey: orderRK, SnapshotTs: afterTs}},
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

	// 1. GET /v1/tables discovers business tables and flags AgentMemory.Embedding as vector.
	var tblList dashboard.TableList
	if code := getJSON(t, srv.URL+"/v1/tables", &tblList); code != http.StatusOK {
		t.Fatalf("GET /v1/tables = %d", code)
	}
	sawCustomers, sawEmbeddingVec := false, false
	for _, tbl := range tblList.Tables {
		if tbl.Name == "AgentSteps" {
			t.Fatalf("internal table AgentSteps must not appear in GET /v1/tables")
		}
		if tbl.Name == "Customers" {
			sawCustomers = true
		}
		if tbl.Name == "AgentMemory" {
			for _, c := range tbl.Columns {
				if c.Name == "Embedding" && c.IsVector {
					sawEmbeddingVec = true
				}
			}
		}
	}
	if !sawCustomers || !sawEmbeddingVec {
		t.Fatalf("tables = %+v (sawCustomers=%v sawEmbeddingVec=%v)", tblList.Tables, sawCustomers, sawEmbeddingVec)
	}

	// Unknown, internal, and SQL-injection table names -> 404.
	for _, bad := range []string{"NoSuchTable", "AgentSteps", url.PathEscape("Customers;DROP TABLE Incidents")} {
		if code := getJSON(t, srv.URL+"/v1/tables/"+bad+"/rows", nil); code != http.StatusNotFound {
			t.Fatalf("GET /v1/tables/%s/rows = %d, want 404", bad, code)
		}
	}

	// Seed Customers (insert -> update), CustomerLinks (composite PK), and AgentMemory (768-dim vector insert -> update).
	tag := "tbl-" + uuid.NewString()[:8]
	c1 := "c1-" + tag
	c2 := "c2-" + tag
	c1RK := store.MustRowKey(c1)
	linkRK := store.MustRowKey(c1, c2)
	memID := "m-" + tag
	memRK := store.MustRowKey(memID)

	vec1 := make([]float32, 768)
	vec1[0] = 0.5
	vec2 := make([]float32, 768)
	vec2[0] = 0.9

	sIns := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "Customers", Op: store.OpInsert, RowKey: c1RK, Columns: map[string]any{"CustomerId": c1, "Name": "Ada", "Tier": "bronze"}},
			{TableName: "Customers", Op: store.OpInsert, RowKey: store.MustRowKey(c2), Columns: map[string]any{"CustomerId": c2, "Name": "Grace", "Tier": "gold"}},
			{TableName: "CustomerLinks", Op: store.OpInsert, RowKey: linkRK, Columns: map[string]any{"CustomerId": c1, "LinkedCustomerId": c2, "Relation": "referral"}},
			{TableName: "AgentMemory", Op: store.OpInsert, RowKey: memRK, Columns: map[string]any{"MemoryId": memID, "CustomerId": c1, "AgentId": "a-" + tag, "Content": "v1", "Embedding": vec1}},
		},
	})
	sUpd := testdb.Commit(t, client, testdb.StepSpec{
		AgentID: "a-" + tag,
		Writes: []testdb.RowMutation{
			{TableName: "Customers", Op: store.OpUpdate, RowKey: c1RK, Columns: map[string]any{"CustomerId": c1, "Tier": "platinum"}},
			{TableName: "AgentMemory", Op: store.OpUpdate, RowKey: memRK, Columns: map[string]any{"MemoryId": memID, "Embedding": vec2}},
		},
	})

	// Quarantine sUpd so c1 is quarantined and c2 is not.
	flagResp, err := http.Post(srv.URL+"/v1/incidents", "application/json",
		bytes.NewBufferString(`{"step_id":"`+sUpd.StepID+`","reason":"`+tag+`","flagged_by":"op@example.com"}`))
	if err != nil {
		t.Fatalf("flag sUpd: %v", err)
	}
	var inc contain.Incident
	_ = json.NewDecoder(flagResp.Body).Decode(&inc)
	_ = flagResp.Body.Close()

	// Exact RowKey on composite PK CustomerLinks.
	var linkRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/CustomerLinks/rows?pk="+url.QueryEscape(linkRK), &linkRows); code != http.StatusOK {
		t.Fatalf("GET CustomerLinks rows = %d", code)
	}
	if len(linkRows.Rows) != 1 || linkRows.Rows[0].RowKey != linkRK {
		t.Fatalf("CustomerLinks rows = %+v", linkRows.Rows)
	}

	// Substring PK + quarantined=true/false + step_id on Customers.
	var qRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/rows?pk="+url.QueryEscape(tag)+"&quarantined=true", &qRows); code != http.StatusOK {
		t.Fatalf("GET quarantined Customers = %d", code)
	}
	if len(qRows.Rows) != 1 || qRows.Rows[0].RowKey != c1RK || !qRows.Rows[0].Quarantined || len(qRows.Rows[0].IncidentIDs) != 1 {
		t.Fatalf("quarantined Customers = %+v", qRows.Rows)
	}

	var cleanRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/rows?pk="+url.QueryEscape(tag)+"&quarantined=false", &cleanRows); code != http.StatusOK {
		t.Fatalf("GET clean Customers = %d", code)
	}
	if len(cleanRows.Rows) != 1 || cleanRows.Rows[0].RowKey != store.MustRowKey(c2) || cleanRows.Rows[0].Quarantined {
		t.Fatalf("clean Customers = %+v", cleanRows.Rows)
	}

	// Vector summarization on AgentMemory/rows.
	var memRows dashboard.TableRowList
	if code := getJSON(t, srv.URL+"/v1/tables/AgentMemory/rows?step_id="+url.QueryEscape(sUpd.StepID), &memRows); code != http.StatusOK {
		t.Fatalf("GET AgentMemory rows = %d", code)
	}
	if len(memRows.Rows) != 1 {
		t.Fatalf("AgentMemory rows = %+v", memRows.Rows)
	}
	embMap, ok := memRows.Rows[0].Values["Embedding"].(map[string]any)
	if !ok || embMap["__retcon_vector__"] != true || embMap["length"] != float64(768) || embMap["element_type"] != "FLOAT32" {
		t.Fatalf("Embedding not summarized: %#v", memRows.Rows[0].Values["Embedding"])
	}

	// History on c1 (ordered CommitTs DESC, includes quarantine interval).
	var hist dashboard.RowHistory
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/history?row_key="+url.QueryEscape(c1RK), &hist); code != http.StatusOK {
		t.Fatalf("GET history = %d", code)
	}
	if len(hist.Writes) != 2 || hist.Writes[0].StepID != sUpd.StepID || hist.Writes[1].StepID != sIns.StepID {
		t.Fatalf("unexpected history writes: %+v", hist.Writes)
	}
	if len(hist.QuarantineIntervals) != 1 || hist.QuarantineIntervals[0].IncidentID != inc.IncidentID || hist.QuarantineIntervals[0].RestoredTs != nil {
		t.Fatalf("unexpected quarantine intervals: %+v", hist.QuarantineIntervals)
	}

	// MVCC diff: insert (before == nil) and update (Tier changed, tracking cols excluded).
	var diffIns dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/diff?row_key="+url.QueryEscape(c1RK)+"&commit_ts="+url.QueryEscape(sIns.CommitTs.UTC().Format(time.RFC3339Nano)), &diffIns); code != http.StatusOK {
		t.Fatalf("GET insert diff = %d", code)
	}
	if diffIns.RetentionExpired || diffIns.Before != nil || diffIns.After == nil || diffIns.After["Tier"] != "bronze" {
		t.Fatalf("insert diff = %+v", diffIns)
	}

	var diffUpd dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/diff?row_key="+url.QueryEscape(c1RK)+"&commit_ts="+url.QueryEscape(sUpd.CommitTs.UTC().Format(time.RFC3339Nano)), &diffUpd); code != http.StatusOK {
		t.Fatalf("GET update diff = %d", code)
	}
	if diffUpd.RetentionExpired || len(diffUpd.ChangedColumns) != 1 || diffUpd.ChangedColumns[0] != "Tier" ||
		diffUpd.Before["Tier"] != "bronze" || diffUpd.After["Tier"] != "platinum" {
		t.Fatalf("update diff = %+v", diffUpd)
	}

	// MVCC diff on AgentMemory detects Embedding change while summarizing both sides.
	var diffVec dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/AgentMemory/diff?row_key="+url.QueryEscape(memRK)+"&commit_ts="+url.QueryEscape(sUpd.CommitTs.UTC().Format(time.RFC3339Nano)), &diffVec); code != http.StatusOK {
		t.Fatalf("GET vector diff = %d", code)
	}
	if len(diffVec.ChangedColumns) != 1 || diffVec.ChangedColumns[0] != "Embedding" {
		t.Fatalf("vector diff changed_columns = %v, want [Embedding]", diffVec.ChangedColumns)
	}
	if m, ok := diffVec.After["Embedding"].(map[string]any); !ok || m["__retcon_vector__"] != true {
		t.Fatalf("vector diff did not summarize after Embedding: %#v", diffVec.After["Embedding"])
	}

	// MVCC diff at a pre-creation/absent-row timestamp on a fresh temp DB (7d retention,
	// no version GC yet) returns HTTP 200 with null before/after and empty changed_columns
	// (Spanner ReadRow returns NotFound rather than FailedPrecondition/OutOfRange; the
	// retention_expired=true branch is verified offline in TestComputeTableRowDiff_RetentionExpiredAndTimestamps
	// and resolve.TestIsRetentionExpiredError).
	var diffPre dashboard.RowDiff
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/diff?row_key="+url.QueryEscape(c1RK)+"&commit_ts=2020-01-01T00:00:00Z", &diffPre); code != http.StatusOK {
		t.Fatalf("GET pre-creation diff = %d, want 200", code)
	}
	if diffPre.Before != nil || diffPre.After != nil || len(diffPre.ChangedColumns) != 0 {
		t.Fatalf("pre-creation diff = %+v", diffPre)
	}

	// MVCC diff with future timestamp fails fast with HTTP 400 instead of stalling on TrueTime.
	if code := getJSON(t, srv.URL+"/v1/tables/Customers/diff?row_key="+url.QueryEscape(c1RK)+"&commit_ts=2099-01-01T00:00:00Z", nil); code != http.StatusBadRequest {
		t.Fatalf("GET future diff = %d, want 400", code)
	}
}
