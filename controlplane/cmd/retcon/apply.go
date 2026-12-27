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
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
)

func init() {
	registerSubcommand("apply", "Plan (default --dry-run) or --apply declarative retcon.yaml configuration.", runApply)
}

type applyArgs struct {
	file       string
	databaseID string
	dryRun     bool
	apply      bool
	prune      bool
}

func parseApplyArgs(args []string) (*applyArgs, error) {
	fs := flag.NewFlagSet("retcon apply", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		fileFlag      string
		databaseID    string
		dryRunFlag    bool
		applyFlag     bool
		pruneFlag     bool
		explicitDry   bool
		explicitApply bool
	)

	fs.StringVar(&fileFlag, "f", "", "path to retcon.yaml manifest")
	fs.StringVar(&fileFlag, "file", "", "path to retcon.yaml manifest")
	fs.StringVar(&databaseID, "database", "", "optional database id from retcon.yaml to target")
	fs.BoolVar(&dryRunFlag, "dry-run", true, "print planned DDL and metadata diff without modifying Spanner")
	fs.BoolVar(&applyFlag, "apply", false, "apply planned DDL and metadata changes")
	fs.BoolVar(&pruneFlag, "prune", false, "remove metadata rows absent from retcon.yaml")

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional argument(s): %s", strings.Join(fs.Args(), " "))
	}

	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "dry-run":
			explicitDry = true
		case "apply":
			explicitApply = true
		}
	})

	fileFlag = strings.TrimSpace(fileFlag)
	if fileFlag == "" {
		return nil, errors.New("apply requires -f <retcon.yaml>")
	}
	if explicitDry && dryRunFlag && explicitApply && applyFlag {
		return nil, errors.New("--dry-run and --apply are mutually exclusive")
	}

	out := &applyArgs{
		file:       fileFlag,
		databaseID: strings.TrimSpace(databaseID),
		prune:      pruneFlag,
	}
	if applyFlag {
		out.apply = true
		out.dryRun = false
	} else {
		out.apply = false
		out.dryRun = true
	}
	return out, nil
}

func runApply(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	parsed, err := parseApplyArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "retcon apply: %v\n", err)
		return 2
	}

	cfg, err := config.LoadFile(parsed.file, getenv)
	if err != nil {
		fmt.Fprintf(stderr, "retcon apply: %v\n", err)
		return 1
	}

	var targets []*config.DatabaseConfig
	if parsed.databaseID != "" {
		db, ok := cfg.DatabaseByID(parsed.databaseID)
		if !ok {
			fmt.Fprintf(stderr, "retcon apply: database id %q not found in %s\n", parsed.databaseID, parsed.file)
			return 2
		}
		targets = []*config.DatabaseConfig{db}
	} else {
		targets = make([]*config.DatabaseConfig, len(cfg.Databases))
		for i := range cfg.Databases {
			targets[i] = &cfg.Databases[i]
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	for i, db := range targets {
		if i > 0 {
			fmt.Fprintln(stdout)
		}
		report, err := attach.InspectWithStream(ctx, db.Project, db.Instance, db.Database, db.Stream)
		if err != nil {
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
			return 1
		}

		dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", db.Project, db.Instance, db.Database)
		client, err := spanner.NewClient(ctx, dbPath)
		if err != nil {
			fmt.Fprintf(stderr, "retcon apply (%s): open spanner client: %v\n", db.ID, err)
			return 1
		}
		snap, readErr := config.ReadDatabaseState(ctx, client, report)
		if readErr != nil {
			client.Close()
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, readErr)
			return 1
		}

		plan, err := config.BuildApplyPlan(report, snap, db, parsed.prune)
		if err != nil {
			client.Close()
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
			return 1
		}

		if len(plan.Metadata.NewlyCompensatedActionTypes) > 0 {
			counts, err := config.CountCompensableActions(ctx, client, plan.Metadata.NewlyCompensatedActionTypes)
			if err != nil {
				client.Close()
				fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
				return 1
			}
			plan.CompensableActions = counts
		}
		client.Close()

		if parsed.dryRun {
			fmt.Fprint(stdout, config.FormatApplyPlan(plan))
			continue
		}

		if plan.IsNoop() {
			fmt.Fprintf(stdout, "Database %s: no changes required.\n", db.ID)
			continue
		}

		// Print compensable-action notices before applying (plan M7.3).
		if notices := config.FormatCompensableNotices(plan.CompensableActions); notices != "" {
			fmt.Fprint(stdout, notices)
		}

		if err := config.ApplyDatabasePlan(ctx, plan); err != nil {
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
			return 1
		}

		fmt.Fprintf(stdout, "Applied %s (%d DDL statement(s), %d metadata change(s)).\n",
			db.ID, len(plan.DDL), len(plan.Metadata.Changes))
	}

	return 0
}
