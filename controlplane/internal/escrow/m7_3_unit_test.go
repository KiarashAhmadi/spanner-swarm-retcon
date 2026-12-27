package escrow

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type holdRuleVector struct {
	Name                    string          `json:"name"`
	BaseHoldSeconds         int64           `json:"base_hold_seconds"`
	Rules                   []HoldRule      `json:"rules"`
	Payload                 json.RawMessage `json:"payload"`
	ExpectedHoldSeconds     int64           `json:"expected_hold_seconds"`
	ExpectedRequireApproval bool            `json:"expected_require_approval"`
}

func TestI9_HoldRuleVectors(t *testing.T) {
	path := filepath.Join("..", "..", "..", "schema", "hold_rule_vectors.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var vectors []holdRuleVector
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	if len(vectors) < 10 {
		t.Fatalf("expected at least 10 hold rule vectors, got %d", len(vectors))
	}

	for _, tc := range vectors {
		t.Run(tc.Name, func(t *testing.T) {
			got := EvaluateHoldRules(tc.BaseHoldSeconds, tc.Rules, tc.Payload)
			if got.HoldSeconds != tc.ExpectedHoldSeconds {
				t.Errorf("HoldSeconds = %d, want %d", got.HoldSeconds, tc.ExpectedHoldSeconds)
			}
			if got.RequireApproval != tc.ExpectedRequireApproval {
				t.Errorf("RequireApproval = %v, want %v", got.RequireApproval, tc.ExpectedRequireApproval)
			}
		})
	}
}

func TestI9_EvaluateClaimGateWithApprovalAndHoldRules(t *testing.T) {
	createdAt := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	rules := []HoldRule{
		{
			Path:            "amount",
			Op:              ">=",
			Value:           json.RawMessage(`1000`),
			HoldSeconds:     3600,
			RequireApproval: true,
		},
	}

	tests := []struct {
		name string
		in   ClaimInput
		want ClaimDecision
	}{
		{
			name: "approval REQUIRED blocks dispatch even after hold expires",
			in: ClaimInput{
				ActionStatus:   "PENDING",
				StepStatus:     "CLEAN",
				ApprovalStatus: ApprovalStatusRequired,
				HoldUntil:      createdAt.Add(10 * time.Second),
				CreatedAt:      createdAt,
				Now:            createdAt.Add(2 * time.Hour),
			},
			want: ClaimSkipApprovalRequired,
		},
		{
			name: "approval REJECTED blocks dispatch",
			in: ClaimInput{
				ActionStatus:   "PENDING",
				StepStatus:     "CLEAN",
				ApprovalStatus: ApprovalStatusRejected,
				HoldUntil:      createdAt,
				CreatedAt:      createdAt,
				Now:            createdAt.Add(time.Hour),
			},
			want: ClaimSkipApprovalRequired,
		},
		{
			name: "outdated SDK without approval_status still blocked by live HoldRules",
			in: ClaimInput{
				ActionStatus:    "PENDING",
				StepStatus:      "CLEAN",
				ApprovalStatus:  "",
				HoldUntil:       createdAt.Add(10 * time.Second),
				CreatedAt:       createdAt,
				Now:             createdAt.Add(2 * time.Hour),
				Payload:         json.RawMessage(`{"amount":2000}`),
				HasPolicy:       true,
				PolicyHoldSec:   60,
				PolicyHoldRules: rules,
			},
			want: ClaimSkipApprovalRequired,
		},
		{
			name: "outdated SDK shortened hold still delayed by CreatedAt + evaluated HoldSeconds",
			in: ClaimInput{
				ActionStatus:    "PENDING",
				StepStatus:      "CLEAN",
				ApprovalStatus:  ApprovalStatusApproved,
				HoldUntil:       createdAt.Add(10 * time.Second),
				CreatedAt:       createdAt,
				Now:             createdAt.Add(30 * time.Minute),
				Payload:         json.RawMessage(`{"amount":2000}`),
				HasPolicy:       true,
				PolicyHoldSec:   60,
				PolicyHoldRules: rules,
			},
			want: ClaimSkipHoldNotExpired,
		},
		{
			name: "approved action after dynamic hold window proceeds",
			in: ClaimInput{
				ActionStatus:    "PENDING",
				StepStatus:      "CLEAN",
				ApprovalStatus:  ApprovalStatusApproved,
				HoldUntil:       createdAt.Add(10 * time.Second),
				CreatedAt:       createdAt,
				Now:             createdAt.Add(time.Hour),
				Payload:         json.RawMessage(`{"amount":2000}`),
				HasPolicy:       true,
				PolicyHoldSec:   60,
				PolicyHoldRules: rules,
			},
			want: ClaimProceed,
		},
		{
			name: "quarantined step still blocks even when approved",
			in: ClaimInput{
				ActionStatus:   "PENDING",
				StepStatus:     "QUARANTINED",
				ApprovalStatus: ApprovalStatusApproved,
				HoldUntil:      createdAt,
				CreatedAt:      createdAt,
				Now:            createdAt.Add(2 * time.Hour),
			},
			want: ClaimSkipQuarantined,
		},
		{
			name: "below-threshold payload proceeds after base policy hold",
			in: ClaimInput{
				ActionStatus:    "PENDING",
				StepStatus:      "CLEAN",
				ApprovalStatus:  "",
				HoldUntil:       createdAt.Add(60 * time.Second),
				CreatedAt:       createdAt,
				Now:             createdAt.Add(61 * time.Second),
				Payload:         json.RawMessage(`{"amount":50}`),
				HasPolicy:       true,
				PolicyHoldSec:   60,
				PolicyHoldRules: rules,
			},
			want: ClaimProceed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := EvaluateClaimFull(tc.in); got != tc.want {
				t.Fatalf("EvaluateClaimFull() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestI9_CanClaimCompensation(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	threshold := 30 * time.Second

	tests := []struct {
		name          string
		actionStatus  string
		sentAtSet     bool
		compStatus    string
		compSentAtSet bool
		compSendingAt time.Time
		threshold     time.Duration
		want          bool
	}{
		{
			name:          "COMPENSATION_REQUIRED with SentAt and NULL CompensationStatus is claimable",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    "",
			compSentAtSet: false,
			threshold:     threshold,
			want:          true,
		},
		{
			name:          "SENDING with NULL CompensationSendingAt is claimable (legacy row)",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    CompensationStatusSending,
			compSentAtSet: false,
			compSendingAt: time.Time{},
			threshold:     threshold,
			want:          true,
		},
		{
			name:          "SENDING younger than stuck threshold is NOT claimable",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    CompensationStatusSending,
			compSentAtSet: false,
			compSendingAt: now.Add(-29 * time.Second),
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "SENDING at exact stuck threshold is claimable",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    CompensationStatusSending,
			compSentAtSet: false,
			compSendingAt: now.Add(-30 * time.Second),
			threshold:     threshold,
			want:          true,
		},
		{
			name:          "SENDING older than stuck threshold is claimable",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    CompensationStatusSending,
			compSentAtSet: false,
			compSendingAt: now.Add(-2 * time.Minute),
			threshold:     threshold,
			want:          true,
		},
		{
			name:          "action without SentAt is NOT claimable (D23)",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     false,
			compStatus:    "",
			compSentAtSet: false,
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "already compensated action (CompensationSentAt set) is NOT claimable",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    CompensationStatusSent,
			compSentAtSet: true,
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "CompensationSentAt set blocks claim even if CompensationStatus is empty",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    "",
			compSentAtSet: true,
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "CompensationStatus SENT is NOT claimable even if CompensationSentAt unset",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    CompensationStatusSent,
			compSentAtSet: false,
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "unknown CompensationStatus is NOT claimable",
			actionStatus:  "COMPENSATION_REQUIRED",
			sentAtSet:     true,
			compStatus:    "UNKNOWN",
			compSentAtSet: false,
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "SENT action is NOT claimable",
			actionStatus:  "SENT",
			sentAtSet:     true,
			compStatus:    "",
			compSentAtSet: false,
			threshold:     threshold,
			want:          false,
		},
		{
			name:          "PENDING action is NOT claimable",
			actionStatus:  "PENDING",
			sentAtSet:     true,
			compStatus:    "",
			compSentAtSet: false,
			threshold:     threshold,
			want:          false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CanClaimCompensation(
				tc.actionStatus,
				tc.sentAtSet,
				tc.compStatus,
				tc.compSentAtSet,
				tc.compSendingAt,
				now,
				tc.threshold,
			)
			if got != tc.want {
				t.Fatalf("CanClaimCompensation(...) = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestI9_HTTPSinkOIDCAndSecretAuth(t *testing.T) {
	t.Run("oidc auth attaches bearer token and custom headers", func(t *testing.T) {
		var gotAuth, gotCustom, gotKey, gotAudience string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotCustom = r.Header.Get("X-Custom")
			gotKey = r.Header.Get("Idempotency-Key")
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		sink, err := NewHTTPSinkWithConfig(HTTPSinkConfig{
			URL:     srv.URL + "/hooks/refund",
			Auth:    HTTPAuthOIDC,
			Headers: map[string]string{"X-Custom": "abc", "Authorization": "should-be-ignored"},
		}, HTTPSinkOptions{
			Client: srv.Client(),
			TokenProvider: func(_ context.Context, audience string) (string, error) {
				gotAudience = audience
				return "oidc-jwt-token", nil
			},
		})
		if err != nil {
			t.Fatalf("NewHTTPSinkWithConfig: %v", err)
		}
		if err := sink.Send(context.Background(), DispatchRequest{
			ActionID:   "act-oidc",
			ActionType: "refund.issue",
			StepID:     "step-1",
			Payload:    json.RawMessage(`{"amount":50}`),
		}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if gotAudience != srv.URL {
			t.Fatalf("OIDC audience = %q, want %q", gotAudience, srv.URL)
		}
		if gotAuth != "Bearer oidc-jwt-token" {
			t.Fatalf("Authorization = %q, want Bearer oidc-jwt-token", gotAuth)
		}
		if gotCustom != "abc" || gotKey != "act-oidc" {
			t.Fatalf("unexpected headers: X-Custom=%q Idempotency-Key=%q", gotCustom, gotKey)
		}
	})

	t.Run("secret manager auth fetches, caches, and trims bearer secret", func(t *testing.T) {
		var smCalls atomic.Int32
		smSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			smCalls.Add(1)
			wantPath := "/v1/projects/test-proj/secrets/retcon-sink-token/versions/latest:access"
			if r.URL.Path != wantPath {
				t.Errorf("secret manager path = %q, want %q", r.URL.Path, wantPath)
			}
			encoded := base64.StdEncoding.EncodeToString([]byte("super-secret-value\n"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"payload": map[string]any{"data": encoded},
			})
		}))
		defer smSrv.Close()

		var gotAuths []string
		hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuths = append(gotAuths, r.Header.Get("Authorization"))
			w.WriteHeader(http.StatusOK)
		}))
		defer hookSrv.Close()

		fetcher := NewGCPSecretFetcher(smSrv.URL, smSrv.Client())
		sink, err := NewHTTPSinkWithConfig(HTTPSinkConfig{
			URL:    hookSrv.URL,
			Auth:   HTTPAuthSecret,
			Secret: "retcon-sink-token",
		}, HTTPSinkOptions{
			Client:         hookSrv.Client(),
			DefaultProject: "test-proj",
			SecretFetcher:  fetcher,
		})
		if err != nil {
			t.Fatalf("NewHTTPSinkWithConfig: %v", err)
		}
		for _, id := range []string{"act-s1", "act-s2"} {
			if err := sink.Send(context.Background(), DispatchRequest{ActionID: id}); err != nil {
				t.Fatalf("Send(%s): %v", id, err)
			}
		}
		if smCalls.Load() != 1 {
			t.Fatalf("expected Secret Manager to be called once due to cache, got %d", smCalls.Load())
		}
		if len(gotAuths) != 2 || gotAuths[0] != "Bearer super-secret-value" || gotAuths[1] != "Bearer super-secret-value" {
			t.Fatalf("unexpected Authorization headers: %v", gotAuths)
		}
	})
}

func TestI9_WorkflowSinkExecutionArgument(t *testing.T) {
	var gotPath string
	var gotExecReq createExecutionRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &gotExecReq)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"projects/p/locations/europe-west1/workflows/retcon-action-sink/executions/ex1"}`))
	}))
	defer srv.Close()

	sink, err := NewWorkflowSink(WorkflowSinkConfig{
		Workflow: "retcon-action-sink",
	}, WorkflowSinkOptions{
		DefaultProject: "demo-proj",
		DefaultRegion:  "europe-west1",
		Endpoint:       srv.URL,
		Client:         srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewWorkflowSink: %v", err)
	}

	if err := sink.Send(context.Background(), DispatchRequest{
		ActionID:   "act-wf-1",
		ActionType: "workflow.trigger",
		StepID:     "step-wf",
		Payload:    json.RawMessage(`{"order_id":"o1"}`),
	}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	wantPath := "/v1/projects/demo-proj/locations/europe-west1/workflows/retcon-action-sink/executions"
	if gotPath != wantPath {
		t.Fatalf("workflow path = %q, want %q", gotPath, wantPath)
	}
	var arg workflowArgument
	if err := json.Unmarshal([]byte(gotExecReq.Argument), &arg); err != nil {
		t.Fatalf("unmarshal workflow argument %q: %v", gotExecReq.Argument, err)
	}
	if arg.ActionID != "act-wf-1" || arg.IdempotencyKey != "act-wf-1" || arg.ActionType != "workflow.trigger" {
		t.Fatalf("unexpected workflow argument: %+v", arg)
	}
}

func startTestPSTest(t *testing.T, project string, topics ...string) (*pstest.Server, []option.ClientOption) {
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

func TestI9_RouterMultiSinkFallbackAndRefresh(t *testing.T) {
	const project = "test-proj"
	psSrv, psOpts := startTestPSTest(t, project, "retcon-actions", "retcon-compensations")

	var httpCalls []DispatchRequest
	var httpMu sync.Mutex
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req DispatchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		httpMu.Lock()
		httpCalls = append(httpCalls, req)
		httpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer httpSrv.Close()

	var defaultBuf bytes.Buffer
	defaultSink := NewLogSink(&defaultBuf)

	policies := map[string]EscrowPolicy{
		"refund.pubsub": {
			ActionType:             "refund.pubsub",
			SinkType:               "PUBSUB",
			SinkConfig:             json.RawMessage(`{"topic":"retcon-actions"}`),
			CompensationSinkType:   "pubsub",
			CompensationSinkConfig: json.RawMessage(`{"topic":"retcon-compensations"}`),
		},
		"refund.http": {
			ActionType: "refund.http",
			SinkType:   "http",
			SinkConfig: json.RawMessage(`{"url":"` + httpSrv.URL + `"}`),
		},
	}

	router, err := NewRouter(PolicyLoaderFunc(func(_ context.Context) (map[string]EscrowPolicy, error) {
		return policies, nil
	}), RouterOptions{
		DefaultSink:    defaultSink,
		DefaultProject: project,
		HTTPClient:     httpSrv.Client(),
		PubSubOptions:  psOpts,
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer func() { _ = router.Close() }()

	ctx := context.Background()
	if err := router.Send(ctx, DispatchRequest{ActionID: "a-ps", ActionType: "refund.pubsub", StepID: "s1", Payload: json.RawMessage(`{"x":1}`)}); err != nil {
		t.Fatalf("Send pubsub: %v", err)
	}
	if err := router.Send(ctx, DispatchRequest{ActionID: "a-http", ActionType: "refund.http", StepID: "s2", Payload: json.RawMessage(`{"x":2}`)}); err != nil {
		t.Fatalf("Send http: %v", err)
	}
	if err := router.Send(ctx, DispatchRequest{ActionID: "a-def", ActionType: "unconfigured", StepID: "s3", Payload: json.RawMessage(`{"x":3}`)}); err != nil {
		t.Fatalf("Send default: %v", err)
	}

	sentAt := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	if err := router.SendCompensation(ctx, DispatchRequest{
		ActionID:       "a-ps",
		ActionType:     "refund.pubsub",
		StepID:         "s1",
		IncidentID:     "inc-1",
		Payload:        json.RawMessage(`{"x":1}`),
		SentAt:         &sentAt,
		IdempotencyKey: CompensationIdempotencyKey("a-ps"),
		IsCompensation: true,
	}); err != nil {
		t.Fatalf("SendCompensation: %v", err)
	}
	if err := router.SendCompensation(ctx, DispatchRequest{ActionID: "a-http", ActionType: "refund.http"}); !errors.Is(err, ErrNoCompensationSink) {
		t.Fatalf("expected ErrNoCompensationSink for refund.http, got %v", err)
	}

	msgs := psSrv.Messages()
	if len(msgs) != 2 {
		t.Fatalf("expected 2 pstest messages (1 primary + 1 compensation), got %d", len(msgs))
	}
	if msgs[0].Attributes["action_id"] != "a-ps" || msgs[0].Attributes["idempotency_key"] != "a-ps" {
		t.Fatalf("unexpected primary pubsub attrs: %+v", msgs[0].Attributes)
	}
	if msgs[1].Attributes["action_id"] != "a-ps" || msgs[1].Attributes["idempotency_key"] != "a-ps:compensation" || msgs[1].Attributes["compensation"] != "true" {
		t.Fatalf("unexpected compensation pubsub attrs: %+v", msgs[1].Attributes)
	}

	httpMu.Lock()
	if len(httpCalls) != 1 || httpCalls[0].ActionID != "a-http" {
		t.Fatalf("unexpected http calls: %+v", httpCalls)
	}
	httpMu.Unlock()

	if !bytes.Contains(defaultBuf.Bytes(), []byte(`"a-def"`)) {
		t.Fatalf("expected fallback log sink to receive a-def, got %q", defaultBuf.String())
	}

	// Verify live refresh picks up newly added route on cache miss after MissRefreshBackoff.
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var loadCount atomic.Int32
	dynamicPolicies := map[string]EscrowPolicy{}
	dynRouter, err := NewRouter(PolicyLoaderFunc(func(_ context.Context) (map[string]EscrowPolicy, error) {
		loadCount.Add(1)
		cp := make(map[string]EscrowPolicy, len(dynamicPolicies))
		for k, v := range dynamicPolicies {
			cp[k] = v
		}
		return cp, nil
	}), RouterOptions{
		DefaultSink:        defaultSink,
		DefaultProject:     project,
		HTTPClient:         httpSrv.Client(),
		RefreshInterval:    30 * time.Second,
		MissRefreshBackoff: 2 * time.Second,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewRouter dynamic: %v", err)
	}
	defer func() { _ = dynRouter.Close() }()

	if err := dynRouter.Send(ctx, DispatchRequest{ActionID: "a-dyn-1", ActionType: "brand.new"}); err != nil {
		t.Fatalf("Send before route added: %v", err)
	}
	dynamicPolicies["brand.new"] = EscrowPolicy{
		ActionType: "brand.new",
		SinkType:   "HTTP",
		SinkConfig: json.RawMessage(`{"url":"` + httpSrv.URL + `"}`),
	}
	now = now.Add(3 * time.Second)
	if err := dynRouter.Send(ctx, DispatchRequest{ActionID: "a-dyn-2", ActionType: "brand.new"}); err != nil {
		t.Fatalf("Send after route added: %v", err)
	}
	if loadCount.Load() != 2 {
		t.Fatalf("expected 2 policy loads (initial + miss refresh), got %d", loadCount.Load())
	}
	httpMu.Lock()
	if len(httpCalls) != 2 || httpCalls[1].ActionID != "a-dyn-2" {
		t.Fatalf("expected dynamic route to deliver a-dyn-2 to HTTP sink, got %+v", httpCalls)
	}
	httpMu.Unlock()
}

type fakeCompRow struct {
	actionID              string
	stepID                string
	actionType            string
	incidentID            string
	payload               json.RawMessage
	status                string
	sentAt                time.Time
	compensationStatus    string
	compensationSendingAt time.Time
	compensationSentAt    time.Time
}

type fakeCompStore struct {
	*fakeStore
	compRows map[string]*fakeCompRow
}

func (s *fakeCompStore) ListPendingCompensations(_ context.Context, stuckThreshold time.Duration) ([]CompensationAction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []CompensationAction
	for _, r := range s.compRows {
		if CanClaimCompensation(
			r.status,
			!r.sentAt.IsZero(),
			r.compensationStatus,
			!r.compensationSentAt.IsZero(),
			r.compensationSendingAt,
			s.now,
			stuckThreshold,
		) {
			out = append(out, CompensationAction{
				ActionID:   r.actionID,
				StepID:     r.stepID,
				ActionType: r.actionType,
				IncidentID: r.incidentID,
				Payload:    r.payload,
				SentAt:     r.sentAt,
			})
		}
	}
	return out, nil
}

func (s *fakeCompStore) ClaimCompensation(_ context.Context, actionID string, stuckThreshold time.Duration) (*CompensationAction, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.compRows[actionID]
	if !ok || !CanClaimCompensation(
		r.status,
		!r.sentAt.IsZero(),
		r.compensationStatus,
		!r.compensationSentAt.IsZero(),
		r.compensationSendingAt,
		s.now,
		stuckThreshold,
	) {
		return nil, false, nil
	}
	r.compensationStatus = CompensationStatusSending
	r.compensationSendingAt = s.now
	return &CompensationAction{
		ActionID:   r.actionID,
		StepID:     r.stepID,
		ActionType: r.actionType,
		IncidentID: r.incidentID,
		Payload:    r.payload,
		SentAt:     r.sentAt,
	}, true, nil
}

func (s *fakeCompStore) MarkCompensationSent(_ context.Context, actionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.compRows[actionID]; ok && r.compensationSentAt.IsZero() {
		r.compensationStatus = CompensationStatusSent
		r.compensationSentAt = s.now
	}
	return nil
}

type recordingCompSink struct {
	mu          sync.Mutex
	compTypes   map[string]bool
	compCalls   []DispatchRequest
	compHook    func(req DispatchRequest) error
	primarySink recordingSink
}

func (s *recordingCompSink) Send(ctx context.Context, req DispatchRequest) error {
	return s.primarySink.Send(ctx, req)
}

func (s *recordingCompSink) HasCompensationSink(_ context.Context, actionType string) (bool, error) {
	return s.compTypes[actionType], nil
}

func (s *recordingCompSink) SendCompensation(_ context.Context, req DispatchRequest) error {
	s.mu.Lock()
	s.compCalls = append(s.compCalls, req)
	hook := s.compHook
	s.mu.Unlock()
	if hook != nil {
		return hook(req)
	}
	return nil
}

func TestI9_DispatcherCompensationSweeperAndCrashRecovery(t *testing.T) {
	now := time.Date(2026, 12, 27, 11, 0, 0, 0, time.UTC)
	st := &fakeCompStore{
		fakeStore: newFakeStore(now),
		compRows: map[string]*fakeCompRow{
			"act-eligible": {
				actionID:   "act-eligible",
				stepID:     "step-1",
				actionType: "refund.issue",
				incidentID: "inc-1",
				payload:    json.RawMessage(`{"amount":500}`),
				status:     "COMPENSATION_REQUIRED",
				sentAt:     now.Add(-time.Minute),
			},
			"act-never-sent": {
				actionID:   "act-never-sent",
				stepID:     "step-2",
				actionType: "refund.issue",
				incidentID: "inc-1",
				payload:    json.RawMessage(`{"amount":200}`),
				status:     "COMPENSATION_REQUIRED",
				// SentAt is zero -> D23 must NOT compensate
			},
			"act-no-sink": {
				actionID:   "act-no-sink",
				stepID:     "step-3",
				actionType: "email.send",
				incidentID: "inc-1",
				payload:    json.RawMessage(`{}`),
				status:     "COMPENSATION_REQUIRED",
				sentAt:     now.Add(-time.Minute),
			},
		},
	}

	failFirst := true
	sink := &recordingCompSink{
		compTypes: map[string]bool{"refund.issue": true},
		compHook: func(_ DispatchRequest) error {
			if failFirst {
				failFirst = false
				return errors.New("simulated dispatcher crash during compensation send")
			}
			return nil
		},
	}

	disp, err := NewDispatcher(st, sink, Config{})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	// First sweep fails mid-delivery; CompensationStatus is SENDING with CompensationSendingAt set, CompensationSentAt still zero.
	n, err := disp.SweepCompensations(context.Background())
	if err == nil || n != 0 {
		t.Fatalf("first SweepCompensations = (%d, %v), want (0, err)", n, err)
	}
	if st.compRows["act-eligible"].compensationStatus != CompensationStatusSending ||
		st.compRows["act-eligible"].compensationSendingAt.IsZero() ||
		!st.compRows["act-eligible"].compensationSentAt.IsZero() {
		t.Fatalf("unexpected mid-crash state: %+v", st.compRows["act-eligible"])
	}

	// Before StuckThreshold elapses, a concurrent/early sweep must NOT re-claim or re-send.
	disp2, _ := NewDispatcher(st, sink, Config{})
	st.now = now.Add(DefaultStuckThreshold - time.Second)
	n, err = disp2.SweepCompensations(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("early SweepCompensations before threshold = (%d, %v), want (0, nil)", n, err)
	}
	if len(sink.compCalls) != 1 {
		t.Fatalf("expected 1 sink attempt before threshold, got %d", len(sink.compCalls))
	}

	// After StuckThreshold elapses, fresh dispatcher retries with identical Idempotency-Key and completes.
	st.now = now.Add(DefaultStuckThreshold)
	n, err = disp2.SweepCompensations(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("second SweepCompensations = (%d, %v), want (1, nil)", n, err)
	}
	if st.compRows["act-eligible"].compensationStatus != CompensationStatusSent || st.compRows["act-eligible"].compensationSentAt.IsZero() {
		t.Fatalf("unexpected post-recovery state: %+v", st.compRows["act-eligible"])
	}
	if st.compRows["act-never-sent"].compensationStatus != "" {
		t.Fatalf("action without SentAt must stay untouched: %+v", st.compRows["act-never-sent"])
	}
	if st.compRows["act-no-sink"].compensationStatus != "" {
		t.Fatalf("action without compensation sink must stay untouched: %+v", st.compRows["act-no-sink"])
	}

	// Third sweep produces zero additional deliveries.
	n, err = disp2.SweepCompensations(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("third SweepCompensations = (%d, %v), want (0, nil)", n, err)
	}

	if len(sink.compCalls) != 2 {
		t.Fatalf("expected 2 attempts (1 failed + 1 succeeded), got %d", len(sink.compCalls))
	}
	for i, c := range sink.compCalls {
		if c.EffectiveIdempotencyKey() != "act-eligible:compensation" {
			t.Fatalf("attempt %d idempotency key = %q, want act-eligible:compensation", i, c.EffectiveIdempotencyKey())
		}
		if c.IncidentID != "inc-1" || c.SentAt == nil {
			t.Fatalf("attempt %d missing incident_id or sent_at: %+v", i, c)
		}
	}
}
