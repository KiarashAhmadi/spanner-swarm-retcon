// Command dispatcher runs the Retcon escrow dispatcher service that holds
// external side effects and gates dispatch on clean lineage (M3.4, I9, D10).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/escrow"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "dispatcher: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	defaultSink := envOrDefault("RETCON_DISPATCHER_SINK", "log")
	defaultSinkURL := strings.TrimSpace(os.Getenv("RETCON_DISPATCHER_SINK_URL"))
	defaultReceive := envOrDefault("RETCON_DISPATCHER_RECEIVE_DURATION", escrow.DefaultReceiveDuration)
	defaultStuck := durationEnvOrDefault("RETCON_DISPATCHER_STUCK_THRESHOLD", escrow.DefaultStuckThreshold)
	defaultSweep := durationEnvOrDefault("RETCON_DISPATCHER_SWEEP_INTERVAL", escrow.DefaultSweepInterval)

	sinkMode := flag.String("sink", defaultSink, "external sink mode: log or http")
	sinkURL := flag.String("sink-url", defaultSinkURL, "target URL when -sink=http")
	receiveDur := flag.String("receive-duration", defaultReceive, "RECEIVE_retcon_ActionQueue max_duration (e.g. 20m)")
	stuckThreshold := flag.Duration("stuck-threshold", defaultStuck, "age after which SENDING actions are re-dispatched")
	sweepInterval := flag.Duration("sweep-interval", defaultSweep, "interval between stuck SENDING sweeps")
	flag.Parse()

	dbPath, err := spannerDatabasePathFromEnv()
	if err != nil {
		return err
	}

	sink, err := buildSink(*sinkMode, *sinkURL)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("open spanner client: %w", err)
	}
	defer client.Close()

	st, err := escrow.NewSpannerStore(client)
	if err != nil {
		return err
	}

	logger := log.New(os.Stderr, "dispatcher: ", log.LstdFlags|log.LUTC)
	disp, err := escrow.NewDispatcher(st, sink, escrow.Config{
		ReceiveDuration: *receiveDur,
		StuckThreshold:  *stuckThreshold,
		SweepInterval:   *sweepInterval,
		Logger:          logger,
	})
	if err != nil {
		return err
	}

	logger.Printf("starting escrow dispatcher (sink=%s, stuck_threshold=%s, sweep_interval=%s)", *sinkMode, *stuckThreshold, *sweepInterval)
	err = disp.Run(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Printf("shutdown complete")
	return nil
}

func buildSink(mode, url string) (escrow.Sink, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "log":
		return escrow.NewLogSink(os.Stdout), nil
	case "http":
		return escrow.NewHTTPSink(strings.TrimSpace(url), nil)
	default:
		return nil, fmt.Errorf("unsupported sink %q (expected log or http)", mode)
	}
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
