package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
)

func init() {
	registerSubcommand("upgrade", "Plan (default --dry-run) or --apply additive Retcon core schema upgrades.", runUpgrade)
}

type upgradeConfig struct {
	project  string
	instance string
	database string
	apply    bool
	dryRun   bool
}

func parseUpgradeArgs(args []string, getenv func(string) string) (*upgradeConfig, error) {
	fs := flag.NewFlagSet("retcon upgrade", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	project := fs.String("project", strings.TrimSpace(getenv("RETCON_SPANNER_PROJECT")), "GCP project ID")
	instanceID := fs.String("instance", strings.TrimSpace(getenv("RETCON_SPANNER_INSTANCE")), "Spanner instance ID")
	databaseID := fs.String("database", strings.TrimSpace(getenv("RETCON_DATABASE")), "Spanner database ID")
	dryRunFlag := fs.Bool("dry-run", true, "print planned SQL without modifying the database")
	applyFlag := fs.Bool("apply", false, "apply planned additive DDL statements")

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

	cfg := &upgradeConfig{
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
	return cfg, nil
}

func runUpgrade(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	cfg, err := parseUpgradeArgs(args, getenv)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n\n%s", err, usageText())
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	report, err := attach.Inspect(ctx, cfg.project, cfg.instance, cfg.database)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}

	plan, err := attach.BuildUpgradePlan(report, attach.UpgradeOptions{DatabaseID: cfg.database})
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}

	if cfg.dryRun {
		fmt.Fprint(stdout, attach.FormatUpgradePlan(plan))
		return 0
	}
	if plan.IsNoop() {
		fmt.Fprintln(stdout, "No changes required.")
		return 0
	}
	if err := attach.ApplyUpgrade(ctx, cfg.project, cfg.instance, cfg.database, plan); err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Upgraded Retcon core schema in %s (%d DDL statement(s)).\n", cfg.database, len(plan.DDL))
	return 0
}
