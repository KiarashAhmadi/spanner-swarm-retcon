// Command detector runs the Retcon Change Stream drift detector and optional
// BigQuery long-term audit archiver (M4.1–M4.2).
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

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/drift"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "detector: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	defaultDataset := strings.TrimSpace(os.Getenv("RETCON_BIGQUERY_DATASET"))
	defaultRegion := strings.TrimSpace(os.Getenv("RETCON_REGION"))

	streamName := flag.String("stream", drift.DefaultStreamName, "Spanner change stream name")
	heartbeatMs := flag.Int64("heartbeat-ms", drift.DefaultHeartbeatMillis, "change stream heartbeat interval in milliseconds")
	archiveDataset := flag.String("archive-dataset", defaultDataset, "optional BigQuery dataset ID for audit archiving")
	archiveLocation := flag.String("archive-location", defaultRegion, "BigQuery dataset location used when creating dataset")
	ensureSchema := flag.Bool("ensure-archive-schema", true, "ensure BigQuery change_records table and recovery_events view exist on startup")
	startTSRaw := flag.String("start-ts", "", "optional RFC3339 start timestamp when initializing root partition (defaults to Spanner CURRENT_TIMESTAMP)")
	flag.Parse()

	project, instance, database, err := spannerConfigFromEnv()
	if err != nil {
		return err
	}
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, database)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("open spanner client: %w", err)
	}
	defer client.Close()

	catalog, err := store.LoadCatalog(ctx, client)
	if err != nil {
		return fmt.Errorf("load business catalog: %w", err)
	}
	businessPKs := drift.BusinessPKsFromCatalog(catalog)

	startTs, err := resolveStartTimestamp(ctx, client, *startTSRaw)
	if err != nil {
		return err
	}

	logger := log.New(os.Stderr, "detector: ", log.LstdFlags|log.LUTC)

	var archiver drift.Archiver = drift.NoopArchiver{}
	if ds := strings.TrimSpace(*archiveDataset); ds != "" {
		bqClient, err := bigquery.NewClient(ctx, project)
		if err != nil {
			return fmt.Errorf("open bigquery client: %w", err)
		}
		defer bqClient.Close()

		bqArchiver, err := drift.NewBigQueryArchiver(bqClient, ds)
		if err != nil {
			return err
		}
		if *ensureSchema {
			if err := bqArchiver.EnsureSchema(ctx, strings.TrimSpace(*archiveLocation)); err != nil {
				return fmt.Errorf("ensure bigquery archive schema: %w", err)
			}
		}
		archiver = bqArchiver
		logger.Printf("BigQuery archiving enabled (dataset=%s)", ds)
	}

	st, err := drift.NewSpannerStore(client)
	if err != nil {
		return err
	}

	det, err := drift.NewDetector(st, st, st, archiver, businessPKs, drift.DetectorConfig{
		StreamName:      *streamName,
		StartTimestamp:  startTs,
		HeartbeatMillis: *heartbeatMs,
		Logger:          logger,
		CatalogProvider: drift.NewSpannerCatalogProvider(client),
	})
	if err != nil {
		return err
	}

	logger.Printf("starting drift detector (stream=%s, business_tables=%d, start_ts=%s)",
		*streamName, len(businessPKs), startTs.Format(time.RFC3339Nano))

	err = det.Run(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Printf("shutdown complete")
	return nil
}

func resolveStartTimestamp(ctx context.Context, client *spanner.Client, raw string) (time.Time, error) {
	if s := strings.TrimSpace(raw); s != "" {
		ts, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return time.Time{}, fmt.Errorf("parse -start-ts %q: %w", s, err)
		}
		return ts.UTC(), nil
	}
	row, err := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT CURRENT_TIMESTAMP()"}).Next()
	if err != nil {
		return time.Time{}, fmt.Errorf("read Spanner CURRENT_TIMESTAMP: %w", err)
	}
	var now time.Time
	if err := row.Columns(&now); err != nil {
		return time.Time{}, fmt.Errorf("scan Spanner CURRENT_TIMESTAMP: %w", err)
	}
	return now.UTC(), nil
}

func spannerConfigFromEnv() (project, instance, database string, err error) {
	project = strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT"))
	instance = strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE"))
	database = strings.TrimSpace(os.Getenv("RETCON_DATABASE"))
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
		return "", "", "", fmt.Errorf("missing required env var(s): %s", strings.Join(missing, ", "))
	}
	return project, instance, database, nil
}
