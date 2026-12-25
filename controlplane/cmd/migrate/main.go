// Command migrate creates or drops a Cloud Spanner database with Retcon DDL migrations.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: migrate <create|drop> [--project=...] [--instance=...] [--database=...] [--dir=...]")
	}
	subcmd := args[0]

	fs := flag.NewFlagSet("migrate "+subcmd, flag.ContinueOnError)
	project := fs.String("project", os.Getenv("RETCON_SPANNER_PROJECT"), "GCP project ID (env RETCON_SPANNER_PROJECT)")
	instance := fs.String("instance", os.Getenv("RETCON_SPANNER_INSTANCE"), "Spanner instance ID (env RETCON_SPANNER_INSTANCE)")
	dbID := fs.String("database", os.Getenv("RETCON_DATABASE"), "Spanner database ID (env RETCON_DATABASE)")
	dir := fs.String("dir", "", "Path to migrations directory (defaults to schema/migrations)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	if *project == "" {
		return fmt.Errorf("RETCON_SPANNER_PROJECT (or --project) is required")
	}
	if *instance == "" {
		return fmt.Errorf("RETCON_SPANNER_INSTANCE (or --instance) is required")
	}
	if *dbID == "" {
		return fmt.Errorf("RETCON_DATABASE (or --database) is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	switch subcmd {
	case "create":
		if err := migrate.CreateDatabase(ctx, *project, *instance, *dbID, *dir); err != nil {
			return err
		}
		fmt.Printf("created database projects/%s/instances/%s/databases/%s\n", *project, *instance, *dbID)
		return nil
	case "drop":
		if err := migrate.DropDatabase(ctx, *project, *instance, *dbID); err != nil {
			return err
		}
		fmt.Printf("dropped database projects/%s/instances/%s/databases/%s\n", *project, *instance, *dbID)
		return nil
	default:
		return fmt.Errorf("unknown subcommand %q (expected create or drop)", subcmd)
	}
}
