// Command coordinator runs the stateless Retcon recovery coordinator service
// (live containment, surgical resolution, replay, and multi-database routing).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/api"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/registry"
)

const (
	// Keep startupResumeRetryBudget strictly below the Cloud Run coordinator
	// startup_probe window (infra/terraform/modules/retcon/services.tf).
	startupResumeRetryBudget    = 180 * time.Second
	startupResumeInitialBackoff = 1 * time.Second
	startupResumeMaxBackoff     = 10 * time.Second
	startupResumeJitterRatio    = 0.25

	impersonate403Marker     = "impersonate: status code 403:"
	impersonatePermission    = "iam.serviceAccounts.getAccessToken"
	impersonateErrorInfoType = "type.googleapis.com/google.rpc.ErrorInfo"
	impersonateErrorReason   = "IAM_PERMISSION_DENIED"
	impersonateErrorDomain   = "iam.googleapis.com"
)

var nonRetryableImpersonationTokens = []string{
	"service_disabled",
	"api has not been used",
	"access_token_scope_insufficient",
	"vpc_service_controls",
	"vpc service controls",
	"vpcservicecontrols",
	"security_policy_violation",
	"org_policy",
	"organization policy",
	"organization's policy",
	"account_disabled",
	"service_account_disabled",
	"user_disabled",
	"account disabled",
	"has been disabled",
	"is disabled",
	"user_project_denied",
	"billing_disabled",
}

type startupResumeConfig struct {
	budget         time.Duration
	initialBackoff time.Duration
	maxBackoff     time.Duration
	now            func() time.Time
	sleep          func(context.Context, time.Duration) error
	jitterFraction func() float64
	logf           func(string, ...any)
}

func defaultStartupResumeConfig() startupResumeConfig {
	return startupResumeConfig{
		budget:         startupResumeRetryBudget,
		initialBackoff: startupResumeInitialBackoff,
		maxBackoff:     startupResumeMaxBackoff,
		now:            time.Now,
		sleep:          sleepWithContext,
		jitterFraction: rand.Float64,
		logf:           log.Printf,
	}
}

type dbResumeFunc func(context.Context, string) (*contain.ResumeResult, error)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "coordinator: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	entries, err := registry.LoadFromEnv()
	if err != nil {
		return err
	}

	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg, err := registry.Open(ctx, entries)
	if err != nil {
		return err
	}
	defer reg.Close()

	srv, err := api.NewMultiServerFromRegistry(reg)
	if err != nil {
		return err
	}

	// Resume any incomplete incidents (FLAGGED, CONTAINING, RESOLVING) across
	// every registered database on startup (I8). Retry only the narrow IAM
	// impersonation 403 seen during fresh-binding propagation using a shared
	// startup budget, without placing a deadline on ctx so healthy long-running
	// recovery is not cut short.
	ids := srv.DatabaseIDs()
	resumeByDB, err := resumeDatabasesOnStartup(ctx, ids, func(ctx context.Context, id string) (*contain.ResumeResult, error) {
		dbSrv, ok := srv.Server(id)
		if !ok {
			return nil, fmt.Errorf("database %q not found", id)
		}
		return dbSrv.Resume(ctx)
	}, defaultStartupResumeConfig())
	if err != nil {
		return fmt.Errorf("startup resume failed: %w", err)
	}
	for _, id := range ids {
		dbRes := resumeByDB[id]
		if dbRes == nil {
			continue
		}
		if len(dbRes.Errors) > 0 {
			log.Printf("coordinator: startup resume db=%s completed with errors: resumed=%v errors=%v", id, dbRes.Resumed, dbRes.Errors)
		} else if len(dbRes.Resumed) > 0 {
			log.Printf("coordinator: startup resumed db=%s incidents: contained=%v resolved=%v", id, dbRes.Contained, dbRes.Resolved)
		}
	}

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("coordinator: listening on :%s (databases=%v default=%s)", port, srv.DatabaseIDs(), srv.DefaultID())
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Printf("coordinator: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	}
}

func resumeDatabasesOnStartup(
	ctx context.Context,
	ids []string,
	resumeFn dbResumeFunc,
	cfg startupResumeConfig,
) (map[string]*contain.ResumeResult, error) {
	if cfg.budget < 0 {
		cfg.budget = 0
	}
	startedAt := cfg.now()
	deadline := startedAt.Add(cfg.budget)

	results := make(map[string]*contain.ResumeResult, len(ids))
	var fatalErrs []error

	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			fatalErrs = append(fatalErrs, fmt.Errorf("database %s: %w", id, err))
			break
		}
		allowRetry := len(fatalErrs) == 0
		res, err, budgetExhausted := resumeDatabaseWithRetry(ctx, id, resumeFn, cfg, startedAt, deadline, allowRetry)
		if err != nil {
			fatalErrs = append(fatalErrs, fmt.Errorf("database %s: %w", id, err))
			if budgetExhausted || ctx.Err() != nil {
				break
			}
			continue
		}
		results[id] = res
	}

	return results, errors.Join(fatalErrs...)
}

func resumeDatabaseWithRetry(
	ctx context.Context,
	id string,
	resumeFn dbResumeFunc,
	cfg startupResumeConfig,
	startedAt, deadline time.Time,
	allowRetry bool,
) (*contain.ResumeResult, error, bool) {
	backoff := cfg.initialBackoff
	for attempt := 1; ; attempt++ {
		res, err := resumeFn(ctx, id)
		if err == nil {
			return res, nil, false
		}
		if ctx.Err() != nil || !allowRetry || !isTransientImpersonationError(err) {
			return nil, err, false
		}

		now := cfg.now()
		remaining := deadline.Sub(now)
		if remaining <= 0 {
			return nil, fmt.Errorf("startup retry budget (%s) exhausted after %d attempt(s): %w", cfg.budget, attempt, err), true
		}

		frac := cfg.jitterFraction()
		if frac < 0 {
			frac = 0
		} else if frac > 1 {
			frac = 1
		}
		delay := backoff + time.Duration(float64(backoff)*startupResumeJitterRatio*frac)
		if delay > remaining {
			delay = remaining
		}

		// Log only the classified error category and timing, never raw error bodies or credentials.
		cfg.logf(
			"coordinator: startup resume db=%s transient IAM impersonation 403 (%s) (attempt=%d elapsed=%s retry_in=%s)",
			id,
			impersonatePermission,
			attempt,
			now.Sub(startedAt).Round(time.Millisecond),
			delay.Round(time.Millisecond),
		)

		if sleepErr := cfg.sleep(ctx, delay); sleepErr != nil {
			return nil, sleepErr, false
		}

		nextBackoff := backoff * 2
		if nextBackoff <= 0 || nextBackoff > cfg.maxBackoff {
			nextBackoff = cfg.maxBackoff
		}
		backoff = nextBackoff
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type impersonateErrorEnvelope struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
		Details []struct {
			Type     string         `json:"@type"`
			Reason   string         `json:"reason"`
			Domain   string         `json:"domain"`
			Metadata map[string]any `json:"metadata"`
		} `json:"details"`
	} `json:"error"`
}

// isTransientImpersonationError reports whether err is solely the gRPC-wrapped
// IAM impersonation 403 observed during newly-created binding propagation
// (iam.serviceAccounts.getAccessToken / IAM_PERMISSION_DENIED).
// google.golang.org/api/impersonate returns a plain error string on HTTP 403,
// which gRPC wraps as codes.Unauthenticated ("transport: per-RPC creds failed
// due to error: ..."). Generic Spanner denials, unrelated auth errors,
// disabled API/account/org-policy/VPC-SC denials, and mixed joined errors
// return false.
func isTransientImpersonationError(err error) bool {
	if err == nil {
		return false
	}
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		subs := joined.Unwrap()
		if len(subs) == 0 {
			return false
		}
		for _, sub := range subs {
			if !isTransientImpersonationError(sub) {
				return false
			}
		}
		return true
	}

	// Extract the underlying GRPCStatus directly rather than via status.FromError,
	// because status.FromError replaces Message with the outer err.Error() when
	// wrapped with fmt.Errorf("%w", ...), which escapes spanner.Error.Desc via %q.
	var gs interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &gs) || gs == nil {
		return false
	}
	st := gs.GRPCStatus()
	if st == nil || st.Code() != codes.Unauthenticated {
		return false
	}
	desc := st.Message()
	before, body, ok := strings.Cut(desc, impersonate403Marker)
	if !ok || !strings.Contains(before, "per-RPC creds failed") {
		return false
	}

	lowerDesc := strings.ToLower(desc)
	for _, tok := range nonRetryableImpersonationTokens {
		if strings.Contains(lowerDesc, tok) {
			return false
		}
	}

	var env impersonateErrorEnvelope
	if err := json.NewDecoder(strings.NewReader(strings.TrimSpace(body))).Decode(&env); err != nil {
		return false
	}
	if env.Error.Code != http.StatusForbidden || env.Error.Status != "PERMISSION_DENIED" {
		return false
	}
	if !strings.Contains(env.Error.Message, impersonatePermission) {
		return false
	}

	matchedErrorInfo := false
	for _, d := range env.Error.Details {
		if d.Type != impersonateErrorInfoType {
			continue
		}
		if d.Reason != impersonateErrorReason || d.Domain != impersonateErrorDomain {
			return false
		}
		if rawPerm, hasPerm := d.Metadata["permission"]; hasPerm {
			perm, ok := rawPerm.(string)
			if !ok || perm != impersonatePermission {
				return false
			}
		}
		matchedErrorInfo = true
	}
	return matchedErrorInfo
}
