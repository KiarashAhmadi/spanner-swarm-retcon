package main

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
)

// observedImpersonation403Body matches the redacted live Cloud Run 403 JSON
// returned by iamcredentials.googleapis.com during fresh-binding propagation.
const observedImpersonation403Body = `{
  "error": {
    "code": 403,
    "message": "Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist). Remediate access with this Troubleshooter URL or share it with your administrator - https://console.cloud.google.com/iam-admin/troubleshooter/summary;errorId=redacted-err-id .",
    "status": "PERMISSION_DENIED",
    "details": [
      {
        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
        "reason": "IAM_PERMISSION_DENIED",
        "domain": "iam.googleapis.com",
        "metadata": {
          "error_info_id": "redacted-err-id",
          "permission": "iam.serviceAccounts.getAccessToken",
          "troubleshooter_url": "https://console.cloud.google.com/iam-admin/troubleshooter/summary;errorId=redacted-err-id"
        }
      }
    ]
  }
}
`

func wrapImpersonation403(body string) error {
	grpcErr := status.Errorf(
		codes.Unauthenticated,
		"transport: per-RPC creds failed due to error: impersonate: status code 403: %s",
		body,
	)
	return fmt.Errorf("contain: list incomplete incidents: %w", spanner.ToSpannerError(grpcErr))
}

type fakeClock struct {
	now    time.Time
	sleeps []time.Duration
	logs   []string
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) config(budget time.Duration, jitter float64) startupResumeConfig {
	return startupResumeConfig{
		budget:         budget,
		initialBackoff: startupResumeInitialBackoff,
		maxBackoff:     startupResumeMaxBackoff,
		now:            func() time.Time { return c.now },
		sleep: func(ctx context.Context, d time.Duration) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			c.sleeps = append(c.sleeps, d)
			c.now = c.now.Add(d)
			return nil
		},
		jitterFraction: func() float64 { return jitter },
		logf: func(format string, args ...any) {
			c.logs = append(c.logs, fmt.Sprintf(format, args...))
		},
	}
}

func TestDefaultStartupResumeConfig(t *testing.T) {
	cfg := defaultStartupResumeConfig()
	if cfg.budget != 180*time.Second {
		t.Fatalf("budget = %s, want 180s", cfg.budget)
	}
	if cfg.initialBackoff != 1*time.Second || cfg.maxBackoff != 10*time.Second {
		t.Fatalf("backoff = (%s, %s), want (1s, 10s)", cfg.initialBackoff, cfg.maxBackoff)
	}
	if cfg.now == nil || cfg.sleep == nil || cfg.jitterFraction == nil || cfg.logf == nil {
		t.Fatalf("default config has nil hook: %+v", cfg)
	}
}

func TestI8_StartupResume_ImmediateSuccessNoSleep(t *testing.T) {
	clk := newFakeClock()
	var order []string
	wantA := &contain.ResumeResult{Resumed: []string{"inc-a"}, Contained: []string{"inc-a"}}
	wantB := &contain.ResumeResult{Resumed: []string{"inc-b"}, Resolved: []string{"inc-b"}}

	got, err := resumeDatabasesOnStartup(context.Background(), []string{"db-a", "db-b"}, func(_ context.Context, id string) (*contain.ResumeResult, error) {
		order = append(order, id)
		if id == "db-a" {
			return wantA, nil
		}
		return wantB, nil
	}, clk.config(startupResumeRetryBudget, 0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(order, []string{"db-a", "db-b"}) {
		t.Fatalf("call order = %v, want [db-a db-b]", order)
	}
	if len(clk.sleeps) != 0 || len(clk.logs) != 0 {
		t.Fatalf("expected 0 sleeps and 0 retry logs, got sleeps=%v logs=%v", clk.sleeps, clk.logs)
	}
	if !reflect.DeepEqual(got["db-a"], wantA) || !reflect.DeepEqual(got["db-b"], wantB) {
		t.Fatalf("unexpected results: %+v", got)
	}
}

func TestI8_StartupResume_TransientImpersonation403RecoversWithBackoffAndSafeLogging(t *testing.T) {
	sensitiveBody := strings.ReplaceAll(observedImpersonation403Body, "redacted-err-id", "Bearer-secret-token-xyz")
	transientErr := wrapImpersonation403(sensitiveBody)

	t.Run("zero jitter caps at 10s", func(t *testing.T) {
		clk := newFakeClock()
		calls := 0
		want := &contain.ResumeResult{Resumed: []string{"inc-1"}}
		got, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
			calls++
			if calls <= 6 {
				return nil, transientErr
			}
			return want, nil
		}, clk.config(startupResumeRetryBudget, 0))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if calls != 7 {
			t.Fatalf("calls = %d, want 7", calls)
		}
		wantSleeps := []time.Duration{
			1 * time.Second,
			2 * time.Second,
			4 * time.Second,
			8 * time.Second,
			10 * time.Second,
			10 * time.Second,
		}
		if !reflect.DeepEqual(clk.sleeps, wantSleeps) {
			t.Fatalf("sleeps = %v, want %v", clk.sleeps, wantSleeps)
		}
		if !reflect.DeepEqual(got["primary"], want) {
			t.Fatalf("got = %+v, want %+v", got["primary"], want)
		}
		if len(clk.logs) != 6 {
			t.Fatalf("len(logs) = %d, want 6", len(clk.logs))
		}
		for _, line := range clk.logs {
			if !strings.Contains(line, "db=primary") || !strings.Contains(line, impersonatePermission) {
				t.Fatalf("retry log missing expected metadata: %q", line)
			}
			for _, forbidden := range []string{"Bearer-secret-token-xyz", "troubleshooter_url", `"error"`, "error_info_id"} {
				if strings.Contains(line, forbidden) {
					t.Fatalf("retry log leaked %q: %q", forbidden, line)
				}
			}
		}
	})

	t.Run("max jitter adds 25 percent and out-of-range jitter clamps", func(t *testing.T) {
		clk := newFakeClock()
		calls := 0
		_, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
			calls++
			if calls <= 5 {
				return nil, wrapImpersonation403(observedImpersonation403Body)
			}
			return &contain.ResumeResult{}, nil
		}, clk.config(startupResumeRetryBudget, 5.0))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantSleeps := []time.Duration{
			1250 * time.Millisecond,
			2500 * time.Millisecond,
			5 * time.Second,
			10 * time.Second,
			12500 * time.Millisecond,
		}
		if !reflect.DeepEqual(clk.sleeps, wantSleeps) {
			t.Fatalf("sleeps = %v, want %v", clk.sleeps, wantSleeps)
		}
	})
}

func TestI8_StartupResume_BudgetExhaustedFailsClosed(t *testing.T) {
	clk := newFakeClock()
	transientErr := wrapImpersonation403(observedImpersonation403Body)
	start := clk.now
	calls := 0

	_, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
		calls++
		return nil, transientErr
	}, clk.config(12*time.Second, 0))
	if err == nil {
		t.Fatal("expected error after budget exhaustion, got nil")
	}
	if !strings.Contains(err.Error(), "startup retry budget (12s) exhausted") {
		t.Fatalf("unexpected error: %v", err)
	}
	if !errors.Is(err, transientErr) {
		t.Fatalf("expected wrapped original error, got: %v", err)
	}
	// Backoffs: 1s, 2s, 4s, remaining 5s (clamped from 8s) -> total 12s, 5 attempts.
	wantSleeps := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second}
	if !reflect.DeepEqual(clk.sleeps, wantSleeps) {
		t.Fatalf("sleeps = %v, want %v", clk.sleeps, wantSleeps)
	}
	if calls != 5 {
		t.Fatalf("calls = %d, want 5", calls)
	}
	if elapsed := clk.now.Sub(start); elapsed != 12*time.Second {
		t.Fatalf("elapsed = %s, want 12s", elapsed)
	}

	t.Run("default 180s budget stops exactly at 180s", func(t *testing.T) {
		clk180 := newFakeClock()
		start180 := clk180.now
		_, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
			return nil, transientErr
		}, clk180.config(startupResumeRetryBudget, 0))
		if err == nil || !strings.Contains(err.Error(), "startup retry budget (3m0s) exhausted") {
			t.Fatalf("unexpected error: %v", err)
		}
		if elapsed := clk180.now.Sub(start180); elapsed != startupResumeRetryBudget {
			t.Fatalf("elapsed = %s, want %s", elapsed, startupResumeRetryBudget)
		}
	})

	t.Run("zero or negative budget does 1 attempt and 0 sleeps", func(t *testing.T) {
		clkZero := newFakeClock()
		zeroCalls := 0
		_, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
			zeroCalls++
			return nil, transientErr
		}, clkZero.config(-5*time.Second, 0))
		if err == nil || zeroCalls != 1 || len(clkZero.sleeps) != 0 {
			t.Fatalf("err=%v calls=%d sleeps=%v, want error, 1 call, 0 sleeps", err, zeroCalls, clkZero.sleeps)
		}
	})
}

func TestI8_StartupResume_ContextCanceledDuringSleepAborts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	clk := newFakeClock()
	cfg := clk.config(startupResumeRetryBudget, 0)
	cfg.sleep = func(ctx context.Context, d time.Duration) error {
		clk.sleeps = append(clk.sleeps, d)
		cancel()
		return ctx.Err()
	}

	calls := 0
	_, err := resumeDatabasesOnStartup(ctx, []string{"db-a", "db-b"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
		calls++
		return nil, wrapImpersonation403(observedImpersonation403Body)
	}, cfg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if calls != 1 || len(clk.sleeps) != 1 {
		t.Fatalf("calls=%d sleeps=%v, want 1 call and 1 canceled sleep", calls, clk.sleeps)
	}

	t.Run("context canceled during resumeFn skips sleep", func(t *testing.T) {
		ctx2, cancel2 := context.WithCancel(context.Background())
		clk2 := newFakeClock()
		calls2 := 0
		_, err := resumeDatabasesOnStartup(ctx2, []string{"db-a", "db-b"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
			calls2++
			cancel2()
			return nil, wrapImpersonation403(observedImpersonation403Body)
		}, clk2.config(startupResumeRetryBudget, 0))
		if err == nil || calls2 != 1 || len(clk2.sleeps) != 0 {
			t.Fatalf("err=%v calls=%d sleeps=%v, want error, 1 call, 0 sleeps", err, calls2, clk2.sleeps)
		}
	})
}

func TestStartupResume_FailFastNonRetryableErrors(t *testing.T) {
	retryable := wrapImpersonation403(observedImpersonation403Body)
	notFound := fmt.Errorf("contain: %w", spanner.ToSpannerError(status.Error(codes.NotFound, "database not found")))

	cases := []struct {
		name string
		err  error
	}{
		{
			name: "plain unauthenticated",
			err:  spanner.ToSpannerError(status.Error(codes.Unauthenticated, "invalid token")),
		},
		{
			name: "outer wrapper cannot spoof inner unauthenticated message",
			err:  fmt.Errorf("transport: per-RPC creds failed due to error: impersonate: status code 403: %s: %w", observedImpersonation403Body, status.Error(codes.Unauthenticated, "invalid token")),
		},
		{
			name: "impersonate 403 without per-RPC creds prefix",
			err:  spanner.ToSpannerError(status.Errorf(codes.Unauthenticated, "impersonate: status code 403: %s", observedImpersonation403Body)),
		},
		{
			name: "impersonate 400",
			err:  spanner.ToSpannerError(status.Error(codes.Unauthenticated, "transport: per-RPC creds failed due to error: impersonate: status code 400: bad request")),
		},
		{
			name: "impersonate 401",
			err:  spanner.ToSpannerError(status.Error(codes.Unauthenticated, "transport: per-RPC creds failed due to error: impersonate: status code 401: unauthorized")),
		},
		{
			name: "impersonate 404",
			err:  spanner.ToSpannerError(status.Error(codes.Unauthenticated, "transport: per-RPC creds failed due to error: impersonate: status code 404: not found")),
		},
		{
			name: "generic spanner permission denied sessions create",
			err:  spanner.ToSpannerError(status.Error(codes.PermissionDenied, "Caller is missing IAM permission spanner.sessions.create on resource")),
		},
		{
			name: "generic spanner permission denied databases select",
			err:  spanner.ToSpannerError(status.Error(codes.PermissionDenied, "Caller is missing IAM permission spanner.databases.select on resource")),
		},
		{
			name: "permission denied code with impersonation body",
			err:  spanner.ToSpannerError(status.Errorf(codes.PermissionDenied, "transport: per-RPC creds failed due to error: impersonate: status code 403: %s", observedImpersonation403Body)),
		},
		{
			name: "403 SERVICE_DISABLED",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, "IAM_PERMISSION_DENIED", "SERVICE_DISABLED")),
		},
		{
			name: "403 API has not been used",
			err:  wrapImpersonation403(`{"error":{"code":403,"message":"IAM Service Account Credentials API has not been used in project for iam.serviceAccounts.getAccessToken","status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"SERVICE_DISABLED","domain":"googleapis.com"}]}}`),
		},
		{
			name: "403 ACCESS_TOKEN_SCOPE_INSUFFICIENT",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, "IAM_PERMISSION_DENIED", "ACCESS_TOKEN_SCOPE_INSUFFICIENT")),
		},
		{
			name: "403 VPC-SC denial",
			err:  wrapImpersonation403(`{"error":{"code":403,"message":"Request is prohibited by organization's policy. vpcServiceControlsUniqueIdentifier: abc iam.serviceAccounts.getAccessToken","status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"SECURITY_POLICY_VIOLATION","domain":"iam.googleapis.com"}]}}`),
		},
		{
			name: "403 org policy denial",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, "IAM_PERMISSION_DENIED", "ORG_POLICY_VIOLATION")),
		},
		{
			name: "403 disabled service account",
			err:  wrapImpersonation403(`{"error":{"code":403,"message":"Service account is disabled while checking iam.serviceAccounts.getAccessToken","status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"IAM_PERMISSION_DENIED","domain":"iam.googleapis.com"}]}}`),
		},
		{
			name: "403 SERVICE_ACCOUNT_DISABLED",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, "IAM_PERMISSION_DENIED", "SERVICE_ACCOUNT_DISABLED")),
		},
		{
			name: "403 wrong metadata permission",
			err:  wrapImpersonation403(strings.Replace(observedImpersonation403Body, `"permission": "iam.serviceAccounts.getAccessToken"`, `"permission": "iam.serviceAccounts.signBlob"`, 1)),
		},
		{
			name: "403 wrong domain",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, "iam.googleapis.com", "spanner.googleapis.com")),
		},
		{
			name: "403 missing ErrorInfo details",
			err:  wrapImpersonation403(`{"error":{"code":403,"message":"Permission 'iam.serviceAccounts.getAccessToken' denied","status":"PERMISSION_DENIED","details":[]}}`),
		},
		{
			name: "403 mixed ErrorInfo reasons",
			err:  wrapImpersonation403(`{"error":{"code":403,"message":"Permission 'iam.serviceAccounts.getAccessToken' denied","status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"IAM_PERMISSION_DENIED","domain":"iam.googleapis.com","metadata":{"permission":"iam.serviceAccounts.getAccessToken"}},{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED","domain":"iam.googleapis.com"}]}}`),
		},
		{
			name: "403 mismatched JSON status",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, `"status": "PERMISSION_DENIED"`, `"status": "UNAUTHENTICATED"`)),
		},
		{
			name: "403 mismatched JSON code",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, `"code": 403`, `"code": 401`)),
		},
		{
			name: "403 non-JSON proxy body",
			err:  wrapImpersonation403("<html>403 Forbidden</html>"),
		},
		{
			name: "403 different permission in message",
			err:  wrapImpersonation403(strings.ReplaceAll(observedImpersonation403Body, "iam.serviceAccounts.getAccessToken", "iam.serviceAccounts.get")),
		},
		{
			name: "NotFound",
			err:  notFound,
		},
		{
			name: "InvalidArgument",
			err:  spanner.ToSpannerError(status.Error(codes.InvalidArgument, "bad arg")),
		},
		{
			name: "FailedPrecondition",
			err:  spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "precond")),
		},
		{
			name: "AlreadyExists",
			err:  spanner.ToSpannerError(status.Error(codes.AlreadyExists, "exists")),
		},
		{
			name: "Unimplemented",
			err:  spanner.ToSpannerError(status.Error(codes.Unimplemented, "nope")),
		},
		{
			name: "Unavailable",
			err:  spanner.ToSpannerError(status.Error(codes.Unavailable, "try later")),
		},
		{
			name: "plain error without grpc status",
			err:  errors.New("transport: per-RPC creds failed due to error: impersonate: status code 403: " + observedImpersonation403Body),
		},
		{
			name: "joined retryable then non-retryable",
			err:  errors.Join(retryable, notFound),
		},
		{
			name: "joined non-retryable then retryable",
			err:  errors.Join(notFound, retryable),
		},
		{
			name: "wrapped joined mixed errors",
			err:  fmt.Errorf("outer: %w", errors.Join(retryable, notFound)),
		},
		{
			name: "context canceled",
			err:  context.Canceled,
		},
		{
			name: "context deadline exceeded",
			err:  context.DeadlineExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			calls := 0
			_, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
				calls++
				return nil, tc.err
			}, clk.config(startupResumeRetryBudget, 0))
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if calls != 1 || len(clk.sleeps) != 0 {
				t.Fatalf("calls=%d sleeps=%v, want 1 call and 0 sleeps", calls, clk.sleeps)
			}
		})
	}
}

func TestStartupResume_ClassifierAcceptsJoinedRetryableAndExtraDetails(t *testing.T) {
	retryable := wrapImpersonation403(observedImpersonation403Body)
	if !isTransientImpersonationError(errors.Join(retryable, retryable)) {
		t.Fatal("expected joined retryable errors to be retryable")
	}
	withHelp := wrapImpersonation403(`{"error":{"code":403,"message":"Permission 'iam.serviceAccounts.getAccessToken' denied","status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.Help","links":[]},{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"IAM_PERMISSION_DENIED","domain":"iam.googleapis.com"}]}}`)
	if !isTransientImpersonationError(withHelp) {
		t.Fatal("expected valid ErrorInfo alongside extra non-ErrorInfo detail to be retryable")
	}
	if isTransientImpersonationError(nil) {
		t.Fatal("expected nil error to return false")
	}
}

func TestI8_StartupResume_MultiDBNoDuplicateResumeAndSharedBudget(t *testing.T) {
	transientErr := wrapImpersonation403(observedImpersonation403Body)

	t.Run("db-a succeeds once and db-b retries and succeeds", func(t *testing.T) {
		clk := newFakeClock()
		counts := map[string]int{}
		got, err := resumeDatabasesOnStartup(context.Background(), []string{"db-a", "db-b"}, func(_ context.Context, id string) (*contain.ResumeResult, error) {
			counts[id]++
			if id == "db-b" && counts[id] <= 2 {
				return nil, transientErr
			}
			return &contain.ResumeResult{Resumed: []string{id}}, nil
		}, clk.config(startupResumeRetryBudget, 0))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if counts["db-a"] != 1 || counts["db-b"] != 3 {
			t.Fatalf("counts = %v, want db-a=1 db-b=3", counts)
		}
		if !reflect.DeepEqual(clk.sleeps, []time.Duration{1 * time.Second, 2 * time.Second}) {
			t.Fatalf("sleeps = %v, want [1s 2s]", clk.sleeps)
		}
		if len(got) != 2 {
			t.Fatalf("results = %+v, want 2 entries", got)
		}
	})

	t.Run("shared budget enforced and backoff resets per database", func(t *testing.T) {
		clk := newFakeClock()
		counts := map[string]int{}
		// Budget is 10s. db-a fails twice (sleeps 1s + 2s = 3s) then succeeds.
		// db-b resets backoff to 1s and has 7s remaining (sleeps 1s + 2s + 4s = 7s), then fails closed.
		_, err := resumeDatabasesOnStartup(context.Background(), []string{"db-a", "db-b"}, func(_ context.Context, id string) (*contain.ResumeResult, error) {
			counts[id]++
			if id == "db-a" && counts[id] == 3 {
				return &contain.ResumeResult{}, nil
			}
			return nil, transientErr
		}, clk.config(10*time.Second, 0))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !strings.Contains(err.Error(), "database db-b:") || strings.Contains(err.Error(), "database db-a:") {
			t.Fatalf("unexpected error: %v", err)
		}
		if counts["db-a"] != 3 || counts["db-b"] != 4 {
			t.Fatalf("counts = %v, want db-a=3 db-b=4", counts)
		}
		wantSleeps := []time.Duration{1 * time.Second, 2 * time.Second, 1 * time.Second, 2 * time.Second, 4 * time.Second}
		if !reflect.DeepEqual(clk.sleeps, wantSleeps) {
			t.Fatalf("sleeps = %v, want %v", clk.sleeps, wantSleeps)
		}
	})

	t.Run("budget exhaustion on db-a stops before db-b", func(t *testing.T) {
		clk := newFakeClock()
		counts := map[string]int{}
		_, err := resumeDatabasesOnStartup(context.Background(), []string{"db-a", "db-b"}, func(_ context.Context, id string) (*contain.ResumeResult, error) {
			counts[id]++
			return nil, transientErr
		}, clk.config(3*time.Second, 0))
		if err == nil || !strings.Contains(err.Error(), "database db-a:") {
			t.Fatalf("unexpected error: %v", err)
		}
		if counts["db-b"] != 0 {
			t.Fatalf("expected db-b not to be called after db-a exhausted budget, got counts=%v", counts)
		}
	})

	t.Run("non-retryable error on db-a joins db-b without retrying db-b", func(t *testing.T) {
		clk := newFakeClock()
		counts := map[string]int{}
		notFound := spanner.ToSpannerError(status.Error(codes.NotFound, "missing"))
		_, err := resumeDatabasesOnStartup(context.Background(), []string{"db-a", "db-b"}, func(_ context.Context, id string) (*contain.ResumeResult, error) {
			counts[id]++
			if id == "db-a" {
				return nil, notFound
			}
			return nil, transientErr
		}, clk.config(startupResumeRetryBudget, 0))
		if err == nil {
			t.Fatal("expected joined error, got nil")
		}
		if !strings.Contains(err.Error(), "database db-a:") || !strings.Contains(err.Error(), "database db-b:") {
			t.Fatalf("expected both databases in joined error, got: %v", err)
		}
		if counts["db-a"] != 1 || counts["db-b"] != 1 || len(clk.sleeps) != 0 {
			t.Fatalf("counts=%v sleeps=%v, want 1 call each and 0 sleeps", counts, clk.sleeps)
		}
	})
}

func TestI8_StartupResume_HealthyLongRunningResumeNotCutShortByBudget(t *testing.T) {
	t.Run("first attempt exceeds 180s budget", func(t *testing.T) {
		clk := newFakeClock()
		got, err := resumeDatabasesOnStartup(context.Background(), []string{"db-a", "db-b"}, func(ctx context.Context, id string) (*contain.ResumeResult, error) {
			if _, hasDeadline := ctx.Deadline(); hasDeadline {
				t.Fatalf("db=%s received ctx with deadline; retry budget must not cut short healthy Resume", id)
			}
			if id == "db-a" {
				clk.now = clk.now.Add(240 * time.Second)
			}
			return &contain.ResumeResult{Resumed: []string{id}}, nil
		}, clk.config(startupResumeRetryBudget, 0))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(got) != 2 || len(clk.sleeps) != 0 {
			t.Fatalf("got=%+v sleeps=%v, want 2 results and 0 sleeps", got, clk.sleeps)
		}
	})

	t.Run("retry succeeds after long recovery exceeding 180s budget", func(t *testing.T) {
		clk := newFakeClock()
		calls := 0
		got, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(ctx context.Context, _ string) (*contain.ResumeResult, error) {
			if _, hasDeadline := ctx.Deadline(); hasDeadline {
				t.Fatal("received ctx with deadline on retry")
			}
			calls++
			if calls == 1 {
				return nil, wrapImpersonation403(observedImpersonation403Body)
			}
			clk.now = clk.now.Add(240 * time.Second)
			return &contain.ResumeResult{Resumed: []string{"inc-long"}}, nil
		}, clk.config(startupResumeRetryBudget, 0))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if calls != 2 || !reflect.DeepEqual(got["primary"].Resumed, []string{"inc-long"}) {
			t.Fatalf("calls=%d got=%+v", calls, got)
		}
	})
}

func TestI8_StartupResume_NonFatalIncidentErrorsNotRetried(t *testing.T) {
	clk := newFakeClock()
	calls := 0
	want := &contain.ResumeResult{
		Resumed: []string{"inc-ok"},
		Errors:  map[string]string{"inc-bad": "transient incident error"},
	}
	got, err := resumeDatabasesOnStartup(context.Background(), []string{"primary"}, func(_ context.Context, _ string) (*contain.ResumeResult, error) {
		calls++
		return want, nil
	}, clk.config(startupResumeRetryBudget, 0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 1 || len(clk.sleeps) != 0 || !reflect.DeepEqual(got["primary"], want) {
		t.Fatalf("calls=%d sleeps=%v got=%+v", calls, clk.sleeps, got)
	}
}

func TestStartupResume_SleepWithContext(t *testing.T) {
	if err := sleepWithContext(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sleepWithContext(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
