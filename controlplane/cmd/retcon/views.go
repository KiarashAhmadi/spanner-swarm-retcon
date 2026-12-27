package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
)

func init() {
	registerSubcommand("views", "Plan (default --dry-run) or --apply <Table>_Clean views hiding quarantined rows.", runViews)
}

type viewsConfig struct {
	project   string
	instance  string
	database  string
	apply     bool
	dryRun    bool
	viewsOpts attach.ViewsOptions
}

func parseViewsArgs(args []string, getenv func(string) string) (*viewsConfig, error) {
	fs := flag.NewFlagSet("retcon views", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	project := fs.String("project", strings.TrimSpace(getenv("RETCON_SPANNER_PROJECT")), "GCP project ID")
	instanceID := fs.String("instance", strings.TrimSpace(getenv("RETCON_SPANNER_INSTANCE")), "Spanner instance ID")
	databaseID := fs.String("database", strings.TrimSpace(getenv("RETCON_DATABASE")), "Spanner database ID")
	var tablesFlag csvSliceFlag
	fs.Var(&tablesFlag, "tables", "comma-separated (or repeatable) canonical customer table names")
	allTracked := fs.Bool("all-tracked", false, "generate clean views for all Retcon-tracked tables")
	dryRunFlag := fs.Bool("dry-run", true, "print planned view SQL without modifying the database")
	applyFlag := fs.Bool("apply", false, "apply planned CREATE OR REPLACE VIEW statements")

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional argument(s): %s", strings.Join(fs.Args(), " "))
	}

	var explicitDry, explicitApply bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "dry-run":
			explicitDry = true
		case "apply":
			explicitApply = true
		}
	})

	cfg := &viewsConfig{
		project:  strings.TrimSpace(*project),
		instance: strings.TrimSpace(*instanceID),
		database: strings.TrimSpace(*databaseID),
	}

	var missing []string
	if cfg.project == "" {
		missing = append(missing, "RETCON_SPANNER_PROJECT/--project")
	}
	if cfg.instance == "" {
		missing = append(missing, "RETCON_SPANNER_INSTANCE/--instance")
	}
	if cfg.database == "" {
		missing = append(missing, "RETCON_DATABASE/--database")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("missing required option(s): %s", strings.Join(missing, ", "))
	}

	if explicitDry && *dryRunFlag && explicitApply && *applyFlag {
		return nil, errors.New("--dry-run and --apply are mutually exclusive")
	}
	if *applyFlag {
		cfg.apply = true
		cfg.dryRun = false
	} else {
		cfg.apply = false
		cfg.dryRun = true
	}

	if *allTracked && len(tablesFlag) > 0 {
		return nil, errors.New("--tables and --all-tracked are mutually exclusive")
	}
	if !*allTracked && len(tablesFlag) == 0 {
		return nil, errors.New("views requires --tables or --all-tracked")
	}
	cfg.viewsOpts = attach.ViewsOptions{
		Tables:     tablesFlag,
		AllTracked: *allTracked,
	}
	return cfg, nil
}

func runViews(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	cfg, err := parseViewsArgs(args, getenv)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n\n%s", err, usageText())
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", cfg.project, cfg.instance, cfg.database)
	client, err := spanner.NewClient(ctx, dbName)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: open spanner client: %v\n", err)
		return 1
	}
	defer client.Close()

	tables, err := attach.LoadViewTables(ctx, client)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}

	plan, err := attach.BuildCleanViewsPlan(tables, cfg.viewsOpts)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}

	if cfg.dryRun {
		fmt.Fprint(stdout, attach.FormatViewsPlan(plan))
		return 0
	}
	if plan.IsNoop() {
		fmt.Fprintln(stdout, "No changes required.")
		return 0
	}
	if err := attach.ApplyCleanViews(ctx, cfg.project, cfg.instance, cfg.database, plan); err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Applied %d clean view(s) to %s: %s\n",
		len(plan.Views), cfg.database, strings.Join(plan.Views, ", "))
	return 0
}
