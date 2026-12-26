// Command retcon inspects, attaches Retcon to, and detaches Retcon from existing
// Cloud Spanner databases (M6.4).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	usageText = `usage: retcon <inspect|attach|detach> [flags]

Commands:
  inspect  Inspect a Spanner database (edition, dialect, retention, tables, Retcon status).
  attach   Plan (default --dry-run) or --apply Retcon attachment to selected tables.
  detach   Plan (default --dry-run) or --apply Retcon detachment (--tables or --all).

Environment defaults:
  RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, RETCON_DATABASE
`
	commandTimeout = 15 * time.Minute
)

type cliConfig struct {
	subcmd     string
	project    string
	instance   string
	database   string
	streamName string
	jsonOutput bool
	apply      bool
	dryRun     bool
	attachOpts attach.AttachOptions
	detachOpts attach.DetachOptions
}

type csvSliceFlag []string

func (c *csvSliceFlag) String() string {
	return strings.Join(*c, ",")
}

func (c *csvSliceFlag) Set(val string) error {
	for _, part := range strings.Split(val, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			*c = append(*c, p)
		}
	}
	return nil
}

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

func parseArgs(args []string, getenv func(string) string) (*cliConfig, error) {
	if len(args) == 0 {
		return nil, errors.New("missing subcommand (expected inspect, attach, or detach)")
	}
	subcmd := args[0]
	if subcmd != "inspect" && subcmd != "attach" && subcmd != "detach" {
		return nil, fmt.Errorf("unknown subcommand %q (expected inspect, attach, or detach)", subcmd)
	}

	fs := flag.NewFlagSet("retcon "+subcmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	project := fs.String("project", strings.TrimSpace(getenv("RETCON_SPANNER_PROJECT")), "GCP project ID")
	instanceID := fs.String("instance", strings.TrimSpace(getenv("RETCON_SPANNER_INSTANCE")), "Spanner instance ID")
	databaseID := fs.String("database", strings.TrimSpace(getenv("RETCON_DATABASE")), "Spanner database ID")
	streamName := fs.String("stream", store.DefaultChangeStream, "Spanner change stream name")

	var (
		jsonOut       *bool
		tablesFlag    csvSliceFlag
		allTables     *bool
		mode          *string
		hiddenCols    *string
		retention     *string
		detachAll     *bool
		dropColumns   *bool
		force         *bool
		dryRunFlag    *bool
		applyFlag     *bool
		explicitDry   bool
		explicitApply bool
	)

	switch subcmd {
	case "inspect":
		jsonOut = fs.Bool("json", false, "output inspection report as JSON")
	case "attach":
		fs.Var(&tablesFlag, "tables", "comma-separated (or repeatable) canonical customer table names to attach")
		allTables = fs.Bool("all-tables", false, "attach all customer base tables")
		mode = fs.String("mode", "inline", "tracking mode: inline or sidecar")
		hiddenCols = fs.String("hidden-columns", "auto", "mark added tracking columns HIDDEN: auto, true, or false")
		retention = fs.String("retention", attach.DefaultAttachRetention, "minimum version_retention_period (e.g. 7d)")
		dryRunFlag = fs.Bool("dry-run", true, "print planned SQL without modifying the database")
		applyFlag = fs.Bool("apply", false, "apply planned DDL and metadata changes")
	case "detach":
		fs.Var(&tablesFlag, "tables", "comma-separated (or repeatable) canonical customer table names to detach")
		detachAll = fs.Bool("all", false, "remove all Retcon objects from the database")
		dropColumns = fs.Bool("drop-columns", false, "also drop RetconStepId and RetconCommitTs columns")
		force = fs.Bool("force", false, "allow full detach even if Retcon queues are non-empty")
		dryRunFlag = fs.Bool("dry-run", true, "print planned SQL without modifying the database")
		applyFlag = fs.Bool("apply", false, "apply planned DDL and metadata changes")
	}

	if err := fs.Parse(args[1:]); err != nil {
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

	cfg := &cliConfig{
		subcmd:     subcmd,
		project:    strings.TrimSpace(*project),
		instance:   strings.TrimSpace(*instanceID),
		database:   strings.TrimSpace(*databaseID),
		streamName: strings.TrimSpace(*streamName),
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

	if subcmd == "inspect" {
		cfg.jsonOutput = *jsonOut
		return cfg, nil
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

	switch subcmd {
	case "attach":
		if *allTables && len(tablesFlag) > 0 {
			return nil, errors.New("--tables and --all-tables are mutually exclusive")
		}
		if !*allTables && len(tablesFlag) == 0 {
			return nil, errors.New("attach requires --tables or --all-tables")
		}
		cfg.attachOpts = attach.AttachOptions{
			DatabaseID:    cfg.database,
			Tables:        tablesFlag,
			AllTables:     *allTables,
			Mode:          *mode,
			HiddenColumns: *hiddenCols,
			Retention:     *retention,
			StreamName:    cfg.streamName,
		}
	case "detach":
		if *detachAll && len(tablesFlag) > 0 {
			return nil, errors.New("--tables and --all are mutually exclusive")
		}
		if !*detachAll && len(tablesFlag) == 0 {
			return nil, errors.New("detach requires --tables or --all")
		}
		cfg.detachOpts = attach.DetachOptions{
			Tables:      tablesFlag,
			All:         *detachAll,
			DropColumns: *dropColumns,
			Force:       *force,
			StreamName:  cfg.streamName,
		}
	}

	return cfg, nil
}

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	cfg, err := parseArgs(args, getenv)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n\n%s", err, usageText)
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	report, err := attach.InspectWithStream(ctx, cfg.project, cfg.instance, cfg.database, cfg.streamName)
	if err != nil {
		fmt.Fprintf(stderr, "retcon: %v\n", err)
		return 1
	}

	switch cfg.subcmd {
	case "inspect":
		if cfg.jsonOutput {
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(report); err != nil {
				fmt.Fprintf(stderr, "retcon: encode json: %v\n", err)
				return 1
			}
			return 0
		}
		fmt.Fprint(stdout, attach.FormatInspectReport(report))
		return 0

	case "attach":
		plan, err := attach.BuildAttachPlan(report, cfg.attachOpts)
		if err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
		if cfg.dryRun {
			fmt.Fprint(stdout, attach.FormatAttachPlan(plan))
			return 0
		}
		if plan.IsNoop() {
			fmt.Fprintln(stdout, "No changes required.")
			return 0
		}
		if err := attach.ApplyAttach(ctx, cfg.project, cfg.instance, cfg.database, plan); err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Attached Retcon to %s (%d DDL statement(s), %d tracked-table upsert(s)).\n",
			cfg.database, len(plan.DDL), len(plan.Upserts))
		return 0

	case "detach":
		var counts attach.QueueCounts
		if cfg.detachOpts.All && !cfg.detachOpts.Force && len(report.Retcon.ExistingQueues) > 0 {
			dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", cfg.project, cfg.instance, cfg.database)
			client, err := spanner.NewClient(ctx, dbName)
			if err != nil {
				fmt.Fprintf(stderr, "retcon: open spanner client: %v\n", err)
				return 1
			}
			counts, err = attach.CountQueueMessages(ctx, client, report)
			client.Close()
			if err != nil {
				fmt.Fprintf(stderr, "retcon: %v\n", err)
				return 1
			}
		}
		plan, err := attach.BuildDetachPlan(report, cfg.detachOpts, counts)
		if err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
		if cfg.dryRun {
			fmt.Fprint(stdout, attach.FormatDetachPlan(plan))
			return 0
		}
		if plan.IsNoop() {
			fmt.Fprintln(stdout, "No changes required.")
			return 0
		}
		if err := attach.ApplyDetach(ctx, cfg.project, cfg.instance, cfg.database, plan); err != nil {
			fmt.Fprintf(stderr, "retcon: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Detached Retcon from %s (%d DDL statement(s), %d tracked-table delete(s)).\n",
			cfg.database, len(plan.DDL), len(plan.DeleteTrackedTables))
		return 0
	}
	return 1
}
