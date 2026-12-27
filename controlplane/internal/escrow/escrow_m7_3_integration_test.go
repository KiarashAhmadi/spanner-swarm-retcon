//go:build integration

package escrow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/escrow"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

func setupPSTestIntegration(t *testing.T, project string, topics ...string) (*pstest.Server, []option.ClientOption) {
	t.Helper()
	srv := pstest.NewServer()
	t.Cleanup(func() { _ = srv.Close() })

	conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial pstest: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	ctx := context.Background()
	admin, err := pubsub.NewClient(ctx, project, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatalf("new pstest pubsub client: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	for _, topic := range topics {
		_, err := admin.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{
			Name: "projects/" + project + "/topics/" + topic,
		})
		if err != nil {
			t.Fatalf("create pstest topic %s: %v", topic, err)
		}
	}
	return srv, []option.ClientOption{option.WithGRPCConn(conn)}
}

func upsertEscrowPolicy(t *testing.T, client *spanner.Client, cols map[string]any) {
	t.Helper()
	if _, err := client.Apply(context.Background(), []*spanner.Mutation{
		spanner.InsertOrUpdateMap(store.TableEscrowPolicies, cols),
	}); err != nil {
		t.Fatalf("upsert retcon.EscrowPolicies: %v", err)
	}
}

func TestI9_EscrowMultiSinkRouterPubSubAndHTTP(t *testing.T) {
	client := testdb.Client(t)
	ctx := context.Background()
	suffix := uuid.NewString()[:8]
	psType := "m73_pubsub_" + suffix
	httpType := "m73_http_" + suffix

	const project = "retcon-pstest"
	topicID := "actions-" + suffix
	psSrv, psOpts := setupPSTestIntegration(t, project, topicID)

	var (
		mu       sync.Mutex
		gotHTTP  []capturedHTTP
		gotAuths []string
	)
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req escrow.DispatchRequest
		_ = json.Unmarshal(body, &req)
		mu.Lock()
		gotHTTP = append(gotHTTP, capturedHTTP{
			idempotencyKey: r.Header.Get("Idempotency-Key"),
			req:            req,
		})
		gotAuths = append(gotAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer httpSrv.Close()

	upsertEscrowPolicy(t, client, map[string]any{
		"ActionType":  psType,
		"RiskTier":    store.RiskTierLow,
		"HoldSeconds": int64(0),
		"SinkType":    escrow.SinkTypePubSub,
		"SinkConfig":  spanner.NullJSON{Value: map[string]any{"topic": topicID}, Valid: true},
	})
	upsertEscrowPolicy(t, client, map[string]any{
		"ActionType":  httpType,
		"RiskTier":    store.RiskTierMedium,
		"HoldSeconds": int64(0),
		"SinkType":    escrow.SinkTypeHTTP,
		"SinkConfig": spanner.NullJSON{Value: map[string]any{
			"url":  httpSrv.URL,
			"auth": "oidc",
		}, Valid: true},
	})

	past := spannerNow(t, client).Add(-2 * time.Second)
	res := testdb.Commit(t, client, testdb.StepSpec{
		Actions: []testdb.ActionSpec{
			{ActionType: psType, Payload: map[string]any{"kind": "ps", "amount": 42}, HoldUntil: &past},
			{ActionType: httpType, Payload: map[string]any{"kind": "http", "amount": 99}, HoldUntil: &past},
		},
	})
	psActionID, httpActionID := res.ActionIDs[0], res.ActionIDs[1]

	st, err := escrow.NewSpannerStore(client)
	if err != nil {
		t.Fatalf("NewSpannerStore: %v", err)
	}
	router, err := escrow.NewRouter(st, escrow.RouterOptions{
		DefaultSink:    escrow.NewLogSink(io.Discard),
		DefaultProject: project,
		HTTPClient:     httpSrv.Client(),
		PubSubOptions:  psOpts,
		TokenProvider: func(_ context.Context, _ string) (string, error) {
			return "integration-oidc-token", nil
		},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer func() { _ = router.Close() }()

	disp, err := escrow.NewDispatcher(st, router, escrow.Config{})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	if dec, err := disp.ProcessAction(ctx, psActionID); err != nil || dec != escrow.ClaimProceed {
		t.Fatalf("ProcessAction(pubsub) = (%v, %v), want (ClaimProceed, nil)", dec, err)
	}
	if dec, err := disp.ProcessAction(ctx, httpActionID); err != nil || dec != escrow.ClaimProceed {
		t.Fatalf("ProcessAction(http) = (%v, %v), want (ClaimProceed, nil)", dec, err)
	}

	// Verify Pub/Sub delivery via pstest (D26).
	msgs := psSrv.Messages()
	if len(msgs) != 1 {
		t.Fatalf("expected 1 pstest message, got %d", len(msgs))
	}
	if msgs[0].Attributes["action_id"] != psActionID || msgs[0].Attributes["idempotency_key"] != psActionID {
		t.Fatalf("unexpected pstest attributes: %+v", msgs[0].Attributes)
	}
	var psBody escrow.DispatchRequest
	if err := json.Unmarshal(msgs[0].Data, &psBody); err != nil {
		t.Fatalf("unmarshal pstest data: %v", err)
	}
	if psBody.ActionID != psActionID || psBody.ActionType != psType {
		t.Fatalf("unexpected pstest body: %+v", psBody)
	}

	// Verify HTTP delivery with OIDC Bearer token.
	mu.Lock()
	defer mu.Unlock()
	if len(gotHTTP) != 1 || gotHTTP[0].req.ActionID != httpActionID || gotHTTP[0].idempotencyKey != httpActionID {
		t.Fatalf("unexpected HTTP deliveries: %+v", gotHTTP)
	}
	if len(gotAuths) != 1 || gotAuths[0] != "Bearer integration-oidc-token" {
		t.Fatalf("unexpected HTTP Authorization headers: %v", gotAuths)
	}

	// Both actions marked SENT and acked.
	for _, aid := range []string{psActionID, httpActionID} {
		status, sendingAt, sentAt, qExists := readActionState(t, client, aid)
		if status != store.ActionStatusSent || !sendingAt.Valid || !sentAt.Valid || qExists {
			t.Fatalf("action %s final state = (status=%s sendingAt=%v sentAt=%v queueExists=%v)", aid, status, sendingAt.Valid, sentAt.Valid, qExists)
		}
	}
}

func TestI9_EscrowDynamicHoldDelaysDispatch(t *testing.T) {
	client := testdb.Client(t)
	ctx := context.Background()
	actionType := "m73_dynhold_" + uuid.NewString()[:8]

	// Policy has 0s base hold, but amount >= 1000 requires a 4s dynamic hold.
	upsertEscrowPolicy(t, client, map[string]any{
		"ActionType":  actionType,
		"RiskTier":    store.RiskTierMedium,
		"HoldSeconds": int64(0),
		"HoldRules": spanner.NullJSON{Value: []map[string]any{
			{"path": "amount", "op": ">=", "value": 1000, "hold_seconds": 4, "require_approval": false},
		}, Valid: true},
	})

	// Simulate an out-of-date SDK that wrote HoldUntil = now - 5s (attempting to shorten hold).
	past := spannerNow(t, client).Add(-5 * time.Second)
	res := testdb.Commit(t, client, testdb.StepSpec{
		Actions: []testdb.ActionSpec{
			{
				ActionType: actionType,
				Payload:    map[string]any{"amount": 2500},
				HoldUntil:  &past,
			},
		},
	})
	actionID := res.ActionIDs[0]

	var delivered atomic.Int32
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer httpSrv.Close()

	st, _ := escrow.NewSpannerStore(client)
	sink, _ := escrow.NewHTTPSink(httpSrv.URL, httpSrv.Client())
	disp, _ := escrow.NewDispatcher(st, sink, escrow.Config{})

	// Immediately after commit: dispatcher re-evaluates HoldRules against CreatedAt -> must skip (I9)!
	dec, err := disp.ProcessAction(ctx, actionID)
	if err != nil {
		t.Fatalf("ProcessAction early: %v", err)
	}
	if dec != escrow.ClaimSkipHoldNotExpired {
		t.Fatalf("early decision = %v, want ClaimSkipHoldNotExpired", dec)
	}
	if delivered.Load() != 0 {
		t.Fatalf("action dispatched before dynamic hold expired")
	}

	// Wait for the 4s dynamic hold to elapse from CreatedAt, then process -> must succeed.
	time.Sleep(4500 * time.Millisecond)
	dec, err = disp.ProcessAction(ctx, actionID)
	if err != nil {
		t.Fatalf("ProcessAction after dynamic hold: %v", err)
	}
	if dec != escrow.ClaimProceed {
		t.Fatalf("post-hold decision = %v, want ClaimProceed", dec)
	}
	if delivered.Load() != 1 {
		t.Fatalf("delivered = %d, want 1", delivered.Load())
	}
}

func TestI9_EscrowApprovalGatingLifecycle(t *testing.T) {
	client := testdb.Client(t)
	ctx := context.Background()
	actionType := "m73_approval_" + uuid.NewString()[:8]

	upsertEscrowPolicy(t, client, map[string]any{
		"ActionType":  actionType,
		"RiskTier":    store.RiskTierHigh,
		"HoldSeconds": int64(0),
		"HoldRules": spanner.NullJSON{Value: []map[string]any{
			{"path": "amount", "op": ">=", "value": 1000, "hold_seconds": 0, "require_approval": true},
		}, Valid: true},
	})

	past := spannerNow(t, client).Add(-2 * time.Second)

	// Helper to insert an approval-gated action without sending a queue message (matching SDK D23).
	insertGatedAction := func(stepStatus string) (stepID, actionID string) {
		stepRes := testdb.Commit(t, client, testdb.StepSpec{Status: stepStatus})
		actionID = uuid.NewString()
		_, err := client.Apply(ctx, []*spanner.Mutation{
			spanner.InsertMap(store.TableActions, map[string]any{
				"ActionId":       actionID,
				"StepId":         stepRes.StepID,
				"ActionType":     actionType,
				"Payload":        spanner.NullJSON{Value: map[string]any{"amount": 5000}, Valid: true},
				"Status":         store.ActionStatusPending,
				"ApprovalStatus": escrow.ApprovalStatusRequired,
				"HoldUntil":      past,
				"CreatedAt":      spanner.CommitTimestamp,
			}),
		})
		if err != nil {
			t.Fatalf("insert approval-gated action: %v", err)
		}
		return stepRes.StepID, actionID
	}

	_, approveID := insertGatedAction(store.StepStatusClean)
	_, rejectID := insertGatedAction(store.StepStatusClean)
	_, quarantinedID := insertGatedAction(store.StepStatusQuarantined)

	var (
		mu      sync.Mutex
		sentIDs []string
		sentCh  = make(chan string, 4)
	)
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req escrow.DispatchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		sentIDs = append(sentIDs, req.ActionID)
		mu.Unlock()
		sentCh <- req.ActionID
		w.WriteHeader(http.StatusOK)
	}))
	defer httpSrv.Close()

	st, _ := escrow.NewSpannerStore(client)
	sink, _ := escrow.NewHTTPSink(httpSrv.URL, httpSrv.Client())
	disp, _ := escrow.NewDispatcher(st, sink, escrow.Config{})

	// 1. Before approval: ProcessAction must refuse to send (I9) and queue row does not exist.
	dec, err := disp.ProcessAction(ctx, approveID)
	if err != nil {
		t.Fatalf("ProcessAction before approval: %v", err)
	}
	if dec != escrow.ClaimSkipApprovalRequired {
		t.Fatalf("decision before approval = %v, want ClaimSkipApprovalRequired", dec)
	}
	_, _, _, qExists := readActionState(t, client, approveID)
	if qExists {
		t.Fatalf("approval-gated action %s must not be queued before approval", approveID)
	}

	// 2. Coordinator API: GET /v1/actions?approval_status=REQUIRED lists our gated actions.
	coordSrv := api.NewServer(client)
	rec := httptest.NewRecorder()
	coordSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/actions?approval_status=REQUIRED&limit=200", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/actions status = %d: %s", rec.Code, rec.Body.String())
	}
	var list escrow.ActionList
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode ActionList: %v", err)
	}
	found := map[string]bool{}
	for _, a := range list.Actions {
		found[a.ActionID] = true
	}
	if !found[approveID] || !found[rejectID] {
		t.Fatalf("expected %s and %s in GET /v1/actions?approval_status=REQUIRED", approveID, rejectID)
	}

	// 3. Approving an action whose source step is QUARANTINED returns 409 Conflict (I9).
	rec = httptest.NewRecorder()
	coordSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/"+quarantinedID+"/approval",
		bytes.NewBufferString(`{"decision":"approve","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusConflict {
		t.Fatalf("approve quarantined action status = %d, want 409: %s", rec.Code, rec.Body.String())
	}

	// 4. Rejecting rejectID marks REJECTED + CANCELLED and never enqueues.
	rec = httptest.NewRecorder()
	coordSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/"+rejectID+"/approval",
		bytes.NewBufferString(`{"decision":"reject","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("reject action status = %d: %s", rec.Code, rec.Body.String())
	}
	var rejected escrow.ActionRecord
	_ = json.Unmarshal(rec.Body.Bytes(), &rejected)
	if rejected.Status != store.ActionStatusCancelled || rejected.ApprovalStatus != escrow.ApprovalStatusRejected || rejected.ApprovedBy != "op@example.com" {
		t.Fatalf("unexpected rejected record: %+v", rejected)
	}

	// 5. Approving approveID atomically sets APPROVED + ApprovedBy + enqueues to retcon_ActionQueue.
	rec = httptest.NewRecorder()
	coordSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actions/"+approveID+"/approval",
		bytes.NewBufferString(`{"decision":"approve","decided_by":"op@example.com"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("approve action status = %d: %s", rec.Code, rec.Body.String())
	}
	var approved escrow.ActionRecord
	_ = json.Unmarshal(rec.Body.Bytes(), &approved)
	if approved.ApprovalStatus != escrow.ApprovalStatusApproved || approved.ApprovedBy != "op@example.com" || approved.ApprovedAt == nil {
		t.Fatalf("unexpected approved record: %+v", approved)
	}
	_, _, _, qExists = readActionState(t, client, approveID)
	if !qExists {
		t.Fatalf("expected approved action %s to be enqueued in retcon_ActionQueue", approveID)
	}

	// 6. Dispatcher now claims and delivers approveID!
	dec, err = disp.ProcessAction(ctx, approveID)
	if err != nil || dec != escrow.ClaimProceed {
		t.Fatalf("ProcessAction after approval = (%v, %v), want (ClaimProceed, nil)", dec, err)
	}
	select {
	case gotID := <-sentCh:
		if gotID != approveID {
			t.Fatalf("dispatched %q, want %q", gotID, approveID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for approved action dispatch")
	}
	status, _, sentAt, qExists := readActionState(t, client, approveID)
	if status != store.ActionStatusSent || !sentAt.Valid || qExists {
		t.Fatalf("approved action final state = (status=%s sentAt=%v queueExists=%v)", status, sentAt.Valid, qExists)
	}
}

func TestI9_EscrowCompensationDeliveryAndCrashRecovery(t *testing.T) {
	client := testdb.Client(t)
	ctx := context.Background()
	suffix := uuid.NewString()[:8]
	actionType := "m73_comp_" + suffix

	var (
		mu              sync.Mutex
		primaryReceived []string
		compAttempts    []capturedHTTP
		failFirstComp   atomic.Bool
	)
	failFirstComp.Store(true)

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req escrow.DispatchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		primaryReceived = append(primaryReceived, req.ActionID)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer primarySrv.Close()

	compSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req escrow.DispatchRequest
		_ = json.Unmarshal(body, &req)
		mu.Lock()
		compAttempts = append(compAttempts, capturedHTTP{
			idempotencyKey: r.Header.Get("Idempotency-Key"),
			req:            req,
		})
		mu.Unlock()
		if failFirstComp.Swap(false) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("simulated crash during compensation"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer compSrv.Close()

	upsertEscrowPolicy(t, client, map[string]any{
		"ActionType":             actionType,
		"RiskTier":               store.RiskTierMedium,
		"HoldSeconds":            int64(0),
		"SinkType":               escrow.SinkTypeHTTP,
		"SinkConfig":             spanner.NullJSON{Value: map[string]any{"url": primarySrv.URL}, Valid: true},
		"CompensationSinkType":   escrow.SinkTypeHTTP,
		"CompensationSinkConfig": spanner.NullJSON{Value: map[string]any{"url": compSrv.URL}, Valid: true},
	})

	past := spannerNow(t, client).Add(-2 * time.Second)
	res := testdb.Commit(t, client, testdb.StepSpec{
		Actions: []testdb.ActionSpec{
			{
				ActionType: actionType,
				Payload:    map[string]any{"refund_id": "ref-" + suffix, "amount": 400},
				HoldUntil:  &past,
			},
		},
	})
	actionID := res.ActionIDs[0]

	st, _ := escrow.NewSpannerStore(client)
	newDisp := func() (*escrow.Dispatcher, *escrow.Router) {
		router, err := escrow.NewRouter(st, escrow.RouterOptions{
			DefaultSink: escrow.NewLogSink(io.Discard),
			HTTPClient:  primarySrv.Client(),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}
		d, err := escrow.NewDispatcher(st, router, escrow.Config{})
		if err != nil {
			t.Fatalf("NewDispatcher: %v", err)
		}
		return d, router
	}

	disp1, router1 := newDisp()
	defer func() { _ = router1.Close() }()

	// 1. Dispatch the action normally -> SENT with SentAt set.
	if dec, err := disp1.ProcessAction(ctx, actionID); err != nil || dec != escrow.ClaimProceed {
		t.Fatalf("ProcessAction = (%v, %v), want (ClaimProceed, nil)", dec, err)
	}

	// 2. Containment flags the source step AFTER dispatch -> moves SENT action to COMPENSATION_REQUIRED.
	runner := contain.NewRunner(client)
	inc, err := runner.FlagAndContain(ctx, contain.FlagRequest{
		StepID:    res.StepID,
		Reason:    "M7.3 compensation integration test",
		FlaggedBy: "test-op",
	})
	if err != nil {
		t.Fatalf("FlagAndContain: %v", err)
	}

	// 3. First compensation sweep hits simulated failure -> CompensationStatus='SENDING', CompensationSentAt NULL.
	_, err = disp1.SweepCompensations(ctx)
	if err == nil {
		t.Fatal("expected error on simulated first compensation failure")
	}

	readCompState := func() (status, compStatus string, compSentAt spanner.NullTime) {
		row, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
			ctx, store.TableActions, spanner.Key{actionID},
			[]string{"Status", "CompensationStatus", "CompensationSentAt"},
		)
		if err != nil {
			t.Fatalf("read compensation state: %v", err)
		}
		var cs spanner.NullString
		if err := row.Columns(&status, &cs, &compSentAt); err != nil {
			t.Fatalf("scan compensation state: %v", err)
		}
		return status, cs.StringVal, compSentAt
	}

	status, compStatus, compSentAt := readCompState()
	if status != store.ActionStatusCompensationRequired || compStatus != escrow.CompensationStatusSending || compSentAt.Valid {
		t.Fatalf("mid-crash state = (status=%s compStatus=%s compSentAt=%v), want (COMPENSATION_REQUIRED, SENDING, invalid)",
			status, compStatus, compSentAt.Valid)
	}

	// 4. Fresh dispatcher (post-crash restart) sweeps again -> succeeds with same Idempotency-Key and records CompensationSentAt.
	disp2, router2 := newDisp()
	defer func() { _ = router2.Close() }()
	n, err := disp2.SweepCompensations(ctx)
	if err != nil {
		t.Fatalf("post-crash SweepCompensations: %v", err)
	}
	if n < 1 {
		t.Fatalf("post-crash SweepCompensations delivered = %d, want >= 1", n)
	}

	status, compStatus, compSentAt = readCompState()
	if status != store.ActionStatusCompensationRequired || compStatus != escrow.CompensationStatusSent || !compSentAt.Valid {
		t.Fatalf("final state = (status=%s compStatus=%s compSentAt=%v), want (COMPENSATION_REQUIRED, SENT, valid)",
			status, compStatus, compSentAt.Valid)
	}

	// 5. Subsequent sweep sends nothing further.
	n, err = disp2.SweepCompensations(ctx)
	if err != nil || n != 0 {
		t.Fatalf("idempotent re-sweep = (%d, %v), want (0, nil)", n, err)
	}

	// Verify compensation requests: 2 HTTP calls (1 failed 500 + 1 succeeded 200), identical Idempotency-Key.
	mu.Lock()
	defer mu.Unlock()
	var ours []capturedHTTP
	for _, c := range compAttempts {
		if c.req.ActionID == actionID {
			ours = append(ours, c)
		}
	}
	if len(ours) != 2 {
		t.Fatalf("expected 2 compensation HTTP attempts (1 crash + 1 retry), got %d", len(ours))
	}
	wantKey := escrow.CompensationIdempotencyKey(actionID)
	for i, c := range ours {
		if c.idempotencyKey != wantKey {
			t.Fatalf("attempt %d Idempotency-Key = %q, want %q", i, c.idempotencyKey, wantKey)
		}
		if c.req.StepID != res.StepID || c.req.IncidentID != inc.IncidentID || c.req.ActionType != actionType || c.req.SentAt == nil {
			t.Fatalf("attempt %d unexpected compensation body: %+v", i, c.req)
		}
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected context cancellation")
	}
}
