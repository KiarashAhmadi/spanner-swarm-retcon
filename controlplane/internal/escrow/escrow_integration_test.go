//go:build integration

package escrow_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/escrow"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/testdb"
)

type capturedHTTP struct {
	idempotencyKey string
	req            escrow.DispatchRequest
}

func readActionState(t *testing.T, client *spanner.Client, actionID string) (status string, sendingAt, sentAt spanner.NullTime, queueExists bool) {
	t.Helper()
	ctx := context.Background()
	row, err := client.Single().WithTimestampBound(spanner.StrongRead()).ReadRow(
		ctx, store.TableActions, spanner.Key{actionID}, []string{"Status", "SendingAt", "SentAt"},
	)
	if err != nil {
		t.Fatalf("read retcon.Actions(%s): %v", actionID, err)
	}
	if err := row.Columns(&status, &sendingAt, &sentAt); err != nil {
		t.Fatalf("scan retcon.Actions(%s): %v", actionID, err)
	}

	stmt := spanner.Statement{
		SQL:    "SELECT ActionId FROM " + store.QueueAction + " WHERE ActionId = @id",
		Params: map[string]any{"id": actionID},
	}
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()
	_, err = iter.Next()
	if err == nil {
		queueExists = true
	} else if err != iterator.Done {
		t.Fatalf("query retcon_ActionQueue(%s): %v", actionID, err)
	}
	return status, sendingAt, sentAt, queueExists
}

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
	return now
}

func TestI9_EscrowHoldWindowAndReceiveDispatch(t *testing.T) {
	client := testdb.Client(t)
	now := spannerNow(t, client)
	holdUntil := now.Add(4 * time.Second)

	res := testdb.Commit(t, client, testdb.StepSpec{
		Actions: []testdb.ActionSpec{
			{
				ActionType: "dispatch_webhook",
				Payload:    map[string]any{"record_id": "rec-1", "amount": 2500},
				HoldUntil:  &holdUntil,
			},
		},
	})
	actionID := res.ActionIDs[0]

	var (
		mu       sync.Mutex
		received []capturedHTTP
		gotCh    = make(chan struct{}, 1)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req escrow.DispatchRequest
		_ = json.Unmarshal(body, &req)
		mu.Lock()
		received = append(received, capturedHTTP{
			idempotencyKey: r.Header.Get("Idempotency-Key"),
			req:            req,
		})
		mu.Unlock()
		if req.ActionID == actionID {
			select {
			case gotCh <- struct{}{}:
			default:
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st, err := escrow.NewSpannerStore(client)
	if err != nil {
		t.Fatalf("NewSpannerStore: %v", err)
	}
	sink, err := escrow.NewHTTPSink(srv.URL, srv.Client())
	if err != nil {
		t.Fatalf("NewHTTPSink: %v", err)
	}
	disp, err := escrow.NewDispatcher(st, sink, escrow.Config{
		ReceiveDuration: "20s",
		StuckThreshold:  30 * time.Second,
		SweepInterval:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	// 1. Attempting to process before HoldUntil must skip without sending or acking (I9).
	dec, err := disp.ProcessAction(context.Background(), actionID)
	if err != nil {
		t.Fatalf("ProcessAction before hold: %v", err)
	}
	if dec != escrow.ClaimSkipHoldNotExpired {
		t.Fatalf("early claim decision = %v, want ClaimSkipHoldNotExpired", dec)
	}
	status, _, _, qExists := readActionState(t, client, actionID)
	if status != store.ActionStatusPending || !qExists {
		t.Fatalf("expected PENDING with queue row intact before hold expiry; got status=%s queueExists=%v", status, qExists)
	}

	// 2. Run the real RECEIVE_retcon_ActionQueue loop; wait for delivery after HoldUntil.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- disp.Run(ctx)
	}()

	select {
	case <-gotCh:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for RECEIVE_retcon_ActionQueue delivery of %s", actionID)
	}

	// Allow MarkSent to commit before canceling.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		stNow, sendAtNow, sentAtNow, qNow := readActionState(t, client, actionID)
		if stNow == store.ActionStatusSent && sendAtNow.Valid && sentAtNow.Valid && !qNow {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-runDone

	var sendingAt, sentAt spanner.NullTime
	status, sendingAt, sentAt, qExists = readActionState(t, client, actionID)
	if status != store.ActionStatusSent || !sendingAt.Valid || !sentAt.Valid || qExists {
		t.Fatalf("final state = (status=%s sendingAt=%v sentAt=%v queueExists=%v), want (SENT, valid, valid, false)",
			status, sendingAt.Valid, sentAt.Valid, qExists)
	}

	mu.Lock()
	defer mu.Unlock()
	var match *capturedHTTP
	for i := range received {
		if received[i].req.ActionID == actionID {
			match = &received[i]
			break
		}
	}
	if match == nil {
		t.Fatalf("did not receive HTTP callback for %s", actionID)
	}
	if match.idempotencyKey != actionID {
		t.Fatalf("Idempotency-Key = %q, want %q", match.idempotencyKey, actionID)
	}
	if match.req.StepID != res.StepID || match.req.ActionType != "dispatch_webhook" {
		t.Fatalf("unexpected request metadata: %+v", match.req)
	}
}

func TestI9_EscrowQuarantinedActionNeverSent(t *testing.T) {
	client := testdb.Client(t)
	past := spannerNow(t, client).Add(-5 * time.Second)

	res := testdb.Commit(t, client, testdb.StepSpec{
		Status: store.StepStatusQuarantined,
		Actions: []testdb.ActionSpec{
			{
				ActionType: "dispatch_webhook",
				Payload:    map[string]any{"record_id": "rec-q"},
				HoldUntil:  &past,
			},
		},
	})
	actionID := res.ActionIDs[0]

	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st, _ := escrow.NewSpannerStore(client)
	sink, _ := escrow.NewHTTPSink(srv.URL, srv.Client())
	disp, _ := escrow.NewDispatcher(st, sink, escrow.Config{})

	dec, err := disp.ProcessAction(context.Background(), actionID)
	if err != nil {
		t.Fatalf("ProcessAction: %v", err)
	}
	if dec != escrow.ClaimSkipQuarantined {
		t.Fatalf("decision = %v, want ClaimSkipQuarantined", dec)
	}
	if calls != 0 {
		t.Fatalf("quarantined action triggered %d external calls, want 0", calls)
	}
	status, _, _, qExists := readActionState(t, client, actionID)
	if status != store.ActionStatusPending || !qExists {
		t.Fatalf("expected PENDING and queue message left for containment; got status=%s queueExists=%v", status, qExists)
	}

	// Clean up queue message so later tests using RECEIVE_retcon_ActionQueue don't see it.
	_, err = client.Apply(context.Background(), []*spanner.Mutation{
		spanner.Ack(store.QueueAction, spanner.Key{actionID}, spanner.WithIgnoreNotFound(true)),
	})
	if err != nil {
		t.Fatalf("cleanup ack: %v", err)
	}
}

func TestI9_EscrowCrashRecoveryResendsWithSameIdempotencyKey(t *testing.T) {
	client := testdb.Client(t)
	past := spannerNow(t, client).Add(-5 * time.Second)

	res := testdb.Commit(t, client, testdb.StepSpec{
		Actions: []testdb.ActionSpec{
			{
				ActionType: "send_notice",
				Payload:    map[string]any{"to": "recipient@example.com"},
				HoldUntil:  &past,
			},
		},
	})
	actionID := res.ActionIDs[0]

	var (
		mu   sync.Mutex
		keys []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		attempt := len(keys)
		mu.Unlock()
		if attempt == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("simulated crash"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st, _ := escrow.NewSpannerStore(client)
	sink, _ := escrow.NewHTTPSink(srv.URL, srv.Client())
	disp, _ := escrow.NewDispatcher(st, sink, escrow.Config{
		StuckThreshold: time.Second,
	})

	// First attempt claims (SENDING + ack) and fails external call.
	if _, err := disp.ProcessAction(context.Background(), actionID); err == nil {
		t.Fatal("expected error when external sink returned 500")
	}

	status, sendingAt, sentAt, qExists := readActionState(t, client, actionID)
	if status != store.ActionStatusSending || !sendingAt.Valid || sentAt.Valid || qExists {
		t.Fatalf("post-crash state = (status=%s sendingAt=%v sentAt=%v queueExists=%v), want (SENDING, valid, invalid, false)",
			status, sendingAt.Valid, sentAt.Valid, qExists)
	}

	// Wait past StuckThreshold, then run crash-recovery sweeper.
	time.Sleep(1500 * time.Millisecond)
	delivered, err := disp.SweepStuck(context.Background())
	if err != nil {
		t.Fatalf("SweepStuck: %v", err)
	}
	if delivered < 1 {
		t.Fatalf("SweepStuck delivered = %d, want >= 1", delivered)
	}

	status, sendingAt, sentAt, _ = readActionState(t, client, actionID)
	if status != store.ActionStatusSent || !sendingAt.Valid || !sentAt.Valid {
		t.Fatalf("post-sweep state = (status=%s sendingAt=%v sentAt=%v), want (SENT, valid, valid)",
			status, sendingAt.Valid, sentAt.Valid)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 2 || keys[0] != actionID || keys[1] != actionID {
		t.Fatalf("expected 2 attempts with identical Idempotency-Key %q, got %v", actionID, keys)
	}
}

func TestI9_EscrowQuarantineDuringSendingMarksCompensationRequiredWithSentAt(t *testing.T) {
	client := testdb.Client(t)
	past := spannerNow(t, client).Add(-5 * time.Second)

	res := testdb.Commit(t, client, testdb.StepSpec{
		Actions: []testdb.ActionSpec{
			{
				ActionType: "dispatch_webhook",
				Payload:    map[string]any{"record_id": "rec-race"},
				HoldUntil:  &past,
			},
		},
	})
	actionID := res.ActionIDs[0]

	// While external HTTP call is in-flight, containment marks the step QUARANTINED
	// and the SENDING action COMPENSATION_REQUIRED.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, err := client.Apply(context.Background(), []*spanner.Mutation{
			spanner.Update(store.TableAgentSteps, []string{"StepId", "Status"}, []any{res.StepID, store.StepStatusQuarantined}),
			spanner.Update(store.TableActions, []string{"ActionId", "Status"}, []any{actionID, store.ActionStatusCompensationRequired}),
		})
		if err != nil {
			t.Errorf("simulate containment during SENDING: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st, _ := escrow.NewSpannerStore(client)
	sink, _ := escrow.NewHTTPSink(srv.URL, srv.Client())
	disp, _ := escrow.NewDispatcher(st, sink, escrow.Config{})

	dec, err := disp.ProcessAction(context.Background(), actionID)
	if err != nil {
		t.Fatalf("ProcessAction: %v", err)
	}
	if dec != escrow.ClaimProceed {
		t.Fatalf("decision = %v, want ClaimProceed", dec)
	}

	status, sendingAt, sentAt, qExists := readActionState(t, client, actionID)
	if status != store.ActionStatusCompensationRequired {
		t.Fatalf("status = %q, want COMPENSATION_REQUIRED", status)
	}
	if !sendingAt.Valid || !sentAt.Valid || qExists {
		t.Fatalf("expected SendingAt valid, SentAt valid, queue acked; got sendingAt=%v sentAt=%v queueExists=%v",
			sendingAt.Valid, sentAt.Valid, qExists)
	}
}
