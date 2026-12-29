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
	registerSubcommand("retire-actions", "Inspect (default --dry-run) or --apply removal of legacy external-action objects.", runRetireActions)
}

type retireActionsConfig struct {
	project  string
	instance string
	database string
	ackFile  string
	apply    bool
	dryRun   bool
}

func parseRetireActionsArgs(args []string, getenv func(string) string) (*retireActionsConfig, error) {
	fs := flag.NewFlagSet("retcon retire-actions", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	project := fs.String("project", strings.TrimSpace(getenv("RETCON_SPANNER_PROJECT")), "GCP project ID")
	instanceID := fs.String("instance", strings.TrimSpace(getenv("RETCON_SPANNER_INSTANCE")), "Spanner instance ID")
	databaseID := fs.String("database", strings.TrimSpace(getenv("RETCON_DATABASE")), "Spanner database ID")
	dryRunFlag := fs.Bool("dry-run", true, "print stop/go check report and planned DDL without modifying the database")
	applyFlag := fs.Bool("apply", false, "re-check blockers and drop all legacy external-action objects")
	ackFile := fs.String("ack-file", "", "optional JSON file acknowledging the exact set of blocking legacy action IDs")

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

	cfg := &retireActionsConfig{
		project:  strings.TrimSpace(*project),
		instance: strings.TrimSpace(*instanceID),
		database: strings.TrimSpace(*databaseID),
		ackFile:  strings.TrimSpace(*ackFile),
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
	return cfg, nil
}

func runRetireActions(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	cfg, err := parseRetireActionsArgs(args, getenv)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n\n%s", err, usageText())
		return 2
	}

	var ack *attach.RetireActionsAck
	if cfg.ackFile != "" {
		ack, err = attach.LoadRetireActionsAck(cfg.ackFile)
		if err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	if cfg.apply {
		plan, err := attach.ApplyRetireActions(ctx, cfg.project, cfg.instance, cfg.database, ack)
		if plan != nil {
			fmt.Fprint(stdout, attach.FormatRetireActionsPlan(plan))
		}
		if err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
		if plan.IsNoop() {
			return 0
		}
		fmt.Fprintf(stdout, "Retired legacy external-action objects in %s (%d DDL statement(s)).\n", cfg.database, len(plan.DDL))
		return 0
	}

	report, err := attach.Inspect(ctx, cfg.project, cfg.instance, cfg.database)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}

	var state *attach.RetireActionsState
	if report.Retcon.HasLegacyActionObjects() {
		dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", cfg.project, cfg.instance, cfg.database)
		client, err := spanner.NewClient(ctx, dbName)
		if err != nil {
			fmt.Fprintf(stderr, "retcon: open spanner client: %v\n", err)
			return 1
		}
		state, err = attach.InspectRetireActionsState(ctx, client, report)
		client.Close()
		if err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
	}

	plan, err := attach.BuildRetireActionsPlan(report, state, ack, cfg.database)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}
	fmt.Fprint(stdout, attach.FormatRetireActionsPlan(plan))
	if plan.Blocked {
		return 1
	}
	return 0
}
