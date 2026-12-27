// Command guard evaluates enabled SQL invariant rules in retcon.GuardRules,
// posts triggers to the Retcon coordinator, and delivers alerts to configured
// Slack, PagerDuty, or generic webhook channels (M7.4).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/guard"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "guard: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	defaultCoordURL := strings.TrimSpace(os.Getenv("RETCON_COORDINATOR_URL"))
	defaultDBID := strings.TrimSpace(os.Getenv("RETCON_DATABASE_ID"))
	defaultCoordAuth := envOrDefault("RETCON_COORDINATOR_AUTH", "auto")
	defaultAudience := strings.TrimSpace(os.Getenv("RETCON_COORDINATOR_AUDIENCE"))
	defaultPoll := durationEnvOrDefault("RETCON_GUARD_POLL_INTERVAL", 15*time.Second)

	once := flag.Bool("once", false, "evaluate due rules once and exit (for Cloud Run Job schedules)")
	pollInterval := flag.Duration("poll-interval", defaultPoll, "interval between rule evaluation passes when -once is false")
	coordinatorURL := flag.String("coordinator-url", defaultCoordURL, "Retcon coordinator base URL (env RETCON_COORDINATOR_URL)")
	databaseID := flag.String("database-id", defaultDBID, "optional registry database ID to route triggers to /v1/db/<id>/triggers (env RETCON_DATABASE_ID)")
	coordinatorAuth := flag.String("coordinator-auth", defaultCoordAuth, "coordinator auth mode: auto, oidc, or none (env RETCON_COORDINATOR_AUTH)")
	coordinatorAudience := flag.String("coordinator-audience", defaultAudience, "OIDC ID token audience override (defaults to coordinator URL origin)")
	flag.Parse()

	dbPath, err := spannerDatabasePathFromEnv()
	if err != nil {
		return err
	}

	coordURL, err := parseCoordinatorURL(*coordinatorURL)
	if err != nil {
		return err
	}

	tokens, authLabel, err := buildTokenProvider(coordURL, *coordinatorAuth, *coordinatorAudience)
	if err != nil {
		return err
	}

	coordClient, err := guard.NewCoordinatorClient(coordURL.String(), *databaseID, tokens, nil)
	if err != nil {
		return err
	}

	notifier, err := guard.NewNotifierFromEnv(os.Getenv)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	spClient, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("open spanner client: %w", err)
	}
	defer spClient.Close()

	ruleStore, err := guard.NewSpannerRuleStore(spClient)
	if err != nil {
		return err
	}

	logger := log.New(os.Stderr, "guard: ", log.LstdFlags|log.LUTC)
	eval, err := guard.NewEvaluator(ruleStore, coordClient, guard.EvaluatorConfig{
		Notifier: notifier,
		Logger:   logger,
	})
	if err != nil {
		return err
	}

	logger.Printf("starting guard evaluator (endpoint=%s, auth=%s, once=%v)", coordClient.EndpointURL(), authLabel, *once)

	if *once {
		summary, err := eval.RunOnce(ctx)
		if summary != nil {
			logger.Printf("run complete (checked=%d evaluated=%d skipped=%d fired=%d deduped=%d alerts=%d errors=%d)",
				summary.RulesChecked, summary.RulesEvaluated, summary.RulesSkippedNotDue,
				summary.TriggersFired, summary.TriggersDeduplicated, summary.AlertsSent, len(summary.Errors))
		}
		return err
	}

	err = eval.RunLoop(ctx, *pollInterval)
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Printf("shutdown complete")
	return nil
}

func parseCoordinatorURL(raw string) (*url.URL, error) {
	raw = strings.TrimRight(strings.TrimSpace(raw), "/")
	if raw == "" {
		return nil, errors.New("RETCON_COORDINATOR_URL (or -coordinator-url) is required")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid coordinator URL %q: must be an http or https URL with a host", raw)
	}
	return u, nil
}

func buildTokenProvider(coordURL *url.URL, mode, audience string) (guard.TokenProvider, string, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		mode = "auto"
	}
	useOIDC := false
	switch mode {
	case "auto":
		useOIDC = coordURL.Scheme == "https" ||
			strings.TrimSpace(os.Getenv("CLOUD_RUN_JOB")) != "" ||
			strings.TrimSpace(os.Getenv("K_SERVICE")) != ""
	case "oidc":
		useOIDC = true
	case "none":
		useOIDC = false
	default:
		return nil, "", fmt.Errorf("invalid coordinator auth mode %q (expected auto, oidc, or none)", mode)
	}

	if !useOIDC {
		return nil, "none", nil
	}

	aud := strings.TrimSpace(audience)
	if aud == "" {
		aud = coordURL.Scheme + "://" + coordURL.Host
	}
	tp, err := guard.NewOIDCTokenProvider(aud)
	if err != nil {
		return nil, "", err
	}
	return tp, "oidc", nil
}

func spannerDatabasePathFromEnv() (string, error) {
	project := strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance := strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	database := strings.TrimSpace(os.Getenv("RETCON_DATABASE"))
	var missing []string
	if project == "" {
		missing = append(missing, "RETCON_SPANNER_PROJECT")
	}
	if instance == "" {
		missing = append(missing, "RETCON_SPANNER_INSTANCE")
	}
	if database == "" {
		missing = append(missing, "RETCON_DATABASE")
	}
	if len(missing) > 0 {
		return "", fmt.Errorf("missing required env var(s): %s", strings.Join(missing, ", "))
	}
	return fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, database), nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func durationEnvOrDefault(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
