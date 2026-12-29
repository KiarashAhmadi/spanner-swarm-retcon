// Command retcon manages Cloud Spanner Retcon onboarding, schema upgrades,
// views, and declarative configuration.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
)

const commandTimeout = 15 * time.Minute

type subcommandFunc func(args []string, getenv func(string) string, stdout, stderr io.Writer) int

type subcommandEntry struct {
	name    string
	summary string
	run     subcommandFunc
}

var subcommandRegistry = map[string]subcommandEntry{}

// registerSubcommand adds a CLI subcommand to the dispatch table. Subcommand
// files (upgrade.go, views.go, apply.go, registry.go) call this from init().
func registerSubcommand(name, summary string, fn subcommandFunc) {
	subcommandRegistry[name] = subcommandEntry{
		name:    name,
		summary: summary,
		run:     fn,
	}
}

func init() {
	registerSubcommand("inspect", "Inspect a Spanner database (edition, dialect, retention, tables, Retcon status).", runInspect)
	registerSubcommand("attach", "Plan (default --dry-run) or --apply Retcon attachment to selected tables.", runAttach)
	registerSubcommand("detach", "Plan (default --dry-run) or --apply Retcon detachment (--tables or --all).", runDetach)
}

func registeredSubcommandNames() []string {
	names := make([]string, 0, len(subcommandRegistry))
	for k := range subcommandRegistry {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

func usageText() string {
	names := registeredSubcommandNames()
	var b strings.Builder
	fmt.Fprintf(&b, "usage: retcon <%s> [flags]\n\nCommands:\n", strings.Join(names, "|"))
	for _, name := range names {
		entry := subcommandRegistry[name]
		fmt.Fprintf(&b, "  %-10s %s\n", entry.name, entry.summary)
	}
	b.WriteString("\nEnvironment defaults:\n  RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, RETCON_DATABASE\n")
	return b.String()
}

type cliConfig struct {
	subcmd     string
	project    string
	instance   string
	database   string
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

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintf(stderr, "retcon: missing subcommand\n\n%s", usageText())
		return 2
	}
	subcmd := args[0]
	if subcmd == "-h" || subcmd == "--help" || subcmd == "help" {
		fmt.Fprint(stdout, usageText())
		return 0
	}
	entry, ok := subcommandRegistry[subcmd]
	if !ok {
		fmt.Fprintf(stderr, "retcon: unknown subcommand %q\n\n%s", subcmd, usageText())
		return 2
	}
	return entry.run(args[1:], getenv, stdout, stderr)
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

	for _, a := range args[1:] {
		if a == "--" {
			break
		}
		if a == "-stream" || a == "--stream" || strings.HasPrefix(a, "-stream=") || strings.HasPrefix(a, "--stream=") {
			return nil, errors.New(`--stream is no longer supported; the drift detector and Change Stream requirement were removed in M12 (D36); remove --stream — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`)
		}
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
		subcmd:   subcmd,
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
		}
	}

	return cfg, nil
}

func runInspect(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	return runCoreSubcommand("inspect", args, getenv, stdout, stderr)
}

func runAttach(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	return runCoreSubcommand("attach", args, getenv, stdout, stderr)
}

func runDetach(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	return runCoreSubcommand("detach", args, getenv, stdout, stderr)
}

func runCoreSubcommand(subcmd string, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fullArgs := append([]string{subcmd}, args...)
	cfg, err := parseArgs(fullArgs, getenv)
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
