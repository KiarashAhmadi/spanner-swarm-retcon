package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/attach"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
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
	jsonOutput bool
}

type applyJSONOutput struct {
	Mode                string                `json:"mode"`
	Changed             bool                  `json:"changed"`
	Applied             bool                  `json:"applied"`
	MCPCatalogChanged   bool                  `json:"mcp_catalog_changed"`
	MCPCatalogDigest    string                `json:"mcp_catalog_digest"`
	DDLCount            int                   `json:"ddl_count"`
	MetadataChangeCount int                   `json:"metadata_change_count"`
	Databases           []applyDatabaseResult `json:"databases"`
}

type applyDatabaseResult struct {
	ID                  string   `json:"id"`
	Database            string   `json:"database"`
	Changed             bool     `json:"changed"`
	Applied             bool     `json:"applied"`
	MCPCatalogChanged   bool     `json:"mcp_catalog_changed"`
	MCPCatalogDigest    string   `json:"mcp_catalog_digest"`
	DDLCount            int      `json:"ddl_count"`
	MetadataChangeCount int      `json:"metadata_change_count"`
	Warnings            []string `json:"warnings"`
}

type applyOps struct {
	inspect   func(ctx context.Context, project, instance, database string) (*attach.InspectReport, error)
	readState func(ctx context.Context, db *config.DatabaseConfig, report *attach.InspectReport) (*config.DatabaseSnapshot, error)
	buildPlan func(report *attach.InspectReport, snap *config.DatabaseSnapshot, db *config.DatabaseConfig, prune bool) (*config.ApplyPlan, error)
	applyPlan func(ctx context.Context, plan *config.ApplyPlan) error
}

func defaultApplyOps() applyOps {
	return applyOps{
		inspect: attach.Inspect,
		readState: func(ctx context.Context, db *config.DatabaseConfig, report *attach.InspectReport) (*config.DatabaseSnapshot, error) {
			dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", db.Project, db.Instance, db.Database)
			client, err := spanner.NewClient(ctx, dbPath)
			if err != nil {
				return nil, fmt.Errorf("open spanner client: %w", err)
			}
			defer client.Close()
			return config.ReadDatabaseState(ctx, client, report)
		},
		buildPlan: config.BuildApplyPlan,
		applyPlan: config.ApplyDatabasePlan,
	}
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
		jsonFlag      bool
		explicitDry   bool
		explicitApply bool
	)

	fs.StringVar(&fileFlag, "f", "", "path to retcon.yaml manifest")
	fs.StringVar(&fileFlag, "file", "", "path to retcon.yaml manifest")
	fs.StringVar(&databaseID, "database", "", "optional database id from retcon.yaml to target")
	fs.BoolVar(&dryRunFlag, "dry-run", true, "print planned DDL and metadata diff without modifying Spanner")
	fs.BoolVar(&applyFlag, "apply", false, "apply planned DDL and metadata changes")
	fs.BoolVar(&pruneFlag, "prune", false, "remove metadata rows absent from retcon.yaml")
	fs.BoolVar(&jsonFlag, "json", false, "output structured JSON change summary on stdout")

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
		jsonOutput: jsonFlag,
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
	return runApplyWithOps(args, getenv, stdout, stderr, defaultApplyOps())
}

func runApplyWithOps(args []string, getenv func(string) string, stdout, stderr io.Writer, ops applyOps) int {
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

	var summary applyJSONOutput
	if parsed.jsonOutput {
		if parsed.dryRun {
			summary.Mode = "dry-run"
		} else {
			summary.Mode = "apply"
		}
		summary.Databases = make([]applyDatabaseResult, 0, len(targets))
	}

	for i, db := range targets {
		if i > 0 && !parsed.jsonOutput {
			fmt.Fprintln(stdout)
		}
		report, err := ops.inspect(ctx, db.Project, db.Instance, db.Database)
		if err != nil {
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
			return 1
		}

		snap, readErr := ops.readState(ctx, db, report)
		if readErr != nil {
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, readErr)
			return 1
		}

		plan, err := ops.buildPlan(report, snap, db, parsed.prune)
		if err != nil {
			fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
			return 1
		}

		changed := !plan.IsNoop()
		applied := false
		if parsed.dryRun {
			if !parsed.jsonOutput {
				fmt.Fprint(stdout, config.FormatApplyPlan(plan))
			}
		} else if !changed {
			if !parsed.jsonOutput {
				fmt.Fprintf(stdout, "Database %s: no changes required.\n", db.ID)
			}
		} else {
			if err := ops.applyPlan(ctx, plan); err != nil {
				fmt.Fprintf(stderr, "retcon apply (%s): %v\n", db.ID, err)
				return 1
			}
			applied = true
			if !parsed.jsonOutput {
				fmt.Fprintf(stdout, "Applied %s (%d DDL statement(s), %d metadata change(s)).\n",
					db.ID, len(plan.DDL), len(plan.Metadata.Changes))
			}
		}

		if parsed.jsonOutput {
			digest, err := computeMCPCatalogDigest(report, snap, plan)
			if err != nil {
				fmt.Fprintf(stderr, "retcon apply (%s): compute mcp catalog digest: %v\n", db.ID, err)
				return 1
			}
			metaCount := 0
			if plan.Metadata != nil {
				metaCount = len(plan.Metadata.Changes)
			}
			warnings := []string{}
			if len(plan.Warnings) > 0 {
				warnings = append(warnings, plan.Warnings...)
			}
			catChanged := mcpCatalogChanged(plan)
			dbRes := applyDatabaseResult{
				ID:                  db.ID,
				Database:            db.Database,
				Changed:             changed,
				Applied:             applied,
				MCPCatalogChanged:   catChanged,
				MCPCatalogDigest:    digest,
				DDLCount:            len(plan.DDL),
				MetadataChangeCount: metaCount,
				Warnings:            warnings,
			}
			summary.Databases = append(summary.Databases, dbRes)
			summary.Changed = summary.Changed || changed
			summary.Applied = summary.Applied || applied
			summary.MCPCatalogChanged = summary.MCPCatalogChanged || catChanged
			summary.DDLCount += len(plan.DDL)
			summary.MetadataChangeCount += metaCount
		}
	}

	if parsed.jsonOutput {
		summary.MCPCatalogDigest = combineMCPCatalogDigests(summary.Databases)
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(summary); err != nil {
			fmt.Fprintf(stderr, "retcon apply: encode json: %v\n", err)
			return 1
		}
	}

	return 0
}

// mcpCatalogChanged reports whether plan modifies DDL or any metadata table
// loaded by retcon-mcp at startup (TrackedTables, TablePolicies, NamedQueries).
// GuardRules-only edits are excluded because retcon-mcp does not read them.
func mcpCatalogChanged(plan *config.ApplyPlan) bool {
	if plan == nil {
		return false
	}
	if len(plan.DDL) > 0 {
		return true
	}
	m := plan.Metadata
	if m == nil {
		return false
	}
	return len(m.TrackedUpserts) > 0 ||
		len(m.TrackedDeletes) > 0 ||
		len(m.PolicyUpserts) > 0 ||
		len(m.PolicyDeletes) > 0 ||
		len(m.QueryInserts) > 0 ||
		len(m.QueryUpdates) > 0 ||
		len(m.QueryDeletes) > 0
}

// computeMCPCatalogDigest hashes the canonical post-plan MCP-visible catalog
// state (tracked tables, non-tracking column names, primary keys, table
// policies with sorted delta columns, and named queries; excluding guard rules)
// and returns the first 16 lowercase hex characters of SHA-256.
// Note: DatabaseSnapshot.TableColumns tracks column names only (not column
// types or nullability), so an out-of-band type-only ALTER COLUMN does not
// alter this digest.
func computeMCPCatalogDigest(report *attach.InspectReport, snap *config.DatabaseSnapshot, plan *config.ApplyPlan) (string, error) {
	tracked := make(map[string]string)
	policies := make(map[string]config.TablePolicyRow)
	queries := make(map[string]config.NamedQueryRow)

	if snap != nil && snap.Metadata != nil {
		for k, v := range snap.Metadata.TrackedTables {
			tracked[k] = v.TrackingMode
		}
		for k, v := range snap.Metadata.TablePolicies {
			policies[k] = v
		}
		for k, v := range snap.Metadata.NamedQueries {
			queries[k] = v
		}
	}

	if plan != nil && plan.Metadata != nil {
		m := plan.Metadata
		for _, k := range m.TrackedDeletes {
			delete(tracked, k)
		}
		for _, u := range m.TrackedUpserts {
			tracked[u.TableName] = u.TrackingMode
		}
		for _, k := range m.PolicyDeletes {
			delete(policies, k)
		}
		for _, u := range m.PolicyUpserts {
			policies[u.TableName] = u
		}
		for _, k := range m.QueryDeletes {
			delete(queries, k)
		}
		for _, ins := range m.QueryInserts {
			queries[ins.QueryName] = ins
		}
		for _, upd := range m.QueryUpdates {
			queries[upd.QueryName] = upd
		}
	}

	type digestPK struct {
		Name        string `json:"name"`
		SpannerType string `json:"spanner_type"`
		BaseType    string `json:"base_type"`
		Supported   bool   `json:"supported"`
	}
	type digestTable struct {
		TableName    string     `json:"table_name"`
		TrackingMode string     `json:"tracking_mode"`
		Columns      []string   `json:"columns"`
		PrimaryKeys  []digestPK `json:"primary_keys"`
	}
	type digestPolicy struct {
		TableName      string   `json:"table_name"`
		Policy         string   `json:"policy"`
		DeltaColumns   []string `json:"delta_columns"`
		ReversalConfig string   `json:"reversal_config"`
	}
	type digestQuery struct {
		QueryName   string `json:"query_name"`
		Description string `json:"description"`
		Statement   string `json:"statement"`
		ParamsJSON  string `json:"params_json"`
		SourcesJSON string `json:"sources_json"`
		MaxRows     int64  `json:"max_rows"`
		Enabled     bool   `json:"enabled"`
	}
	type digestPayload struct {
		Version  string         `json:"version"`
		Tables   []digestTable  `json:"tables"`
		Policies []digestPolicy `json:"policies"`
		Queries  []digestQuery  `json:"queries"`
	}

	tableNames := make([]string, 0, len(tracked))
	for k := range tracked {
		tableNames = append(tableNames, k)
	}
	sort.Strings(tableNames)

	tables := make([]digestTable, 0, len(tableNames))
	for _, name := range tableNames {
		cols := []string{}
		if snap != nil {
			for _, c := range snap.TableColumns[name] {
				if c == store.ColRetconStepID || c == store.ColRetconCommitTs {
					continue
				}
				cols = append(cols, c)
			}
		}
		pks := []digestPK{}
		if report != nil {
			if tr, ok := report.TableByName(name); ok {
				for _, pk := range tr.PrimaryKeys {
					pks = append(pks, digestPK{
						Name:        pk.Name,
						SpannerType: pk.SpannerType,
						BaseType:    pk.BaseType,
						Supported:   pk.Supported,
					})
				}
			}
		}
		tables = append(tables, digestTable{
			TableName:    name,
			TrackingMode: tracked[name],
			Columns:      cols,
			PrimaryKeys:  pks,
		})
	}

	policyNames := make([]string, 0, len(policies))
	for k := range policies {
		policyNames = append(policyNames, k)
	}
	sort.Strings(policyNames)

	policyList := make([]digestPolicy, 0, len(policyNames))
	for _, name := range policyNames {
		p := policies[name]
		deltas := []string{}
		if len(p.DeltaColumns) > 0 {
			deltas = append(deltas, p.DeltaColumns...)
			sort.Strings(deltas)
		}
		policyList = append(policyList, digestPolicy{
			TableName:      name,
			Policy:         p.Policy,
			DeltaColumns:   deltas,
			ReversalConfig: strings.TrimSpace(p.ReversalConfig),
		})
	}

	queryNames := make([]string, 0, len(queries))
	for k := range queries {
		queryNames = append(queryNames, k)
	}
	sort.Strings(queryNames)

	queryList := make([]digestQuery, 0, len(queryNames))
	for _, name := range queryNames {
		q := queries[name]
		params := strings.TrimSpace(q.ParamsJSON)
		if params == "" {
			params = "[]"
		}
		sources := strings.TrimSpace(q.SourcesJSON)
		if sources == "" {
			sources = "[]"
		}
		queryList = append(queryList, digestQuery{
			QueryName:   name,
			Description: q.Description,
			Statement:   q.Statement,
			ParamsJSON:  params,
			SourcesJSON: sources,
			MaxRows:     q.MaxRows,
			Enabled:     q.Enabled,
		})
	}

	raw, err := json.Marshal(digestPayload{
		Version:  "v1",
		Tables:   tables,
		Policies: policyList,
		Queries:  queryList,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8]), nil
}

func combineMCPCatalogDigests(dbs []applyDatabaseResult) string {
	if len(dbs) == 1 {
		return dbs[0].MCPCatalogDigest
	}
	ordered := make([]applyDatabaseResult, len(dbs))
	copy(ordered, dbs)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	var b strings.Builder
	b.WriteString("v1\n")
	for _, db := range ordered {
		b.WriteString(db.ID)
		b.WriteByte('=')
		b.WriteString(db.MCPCatalogDigest)
		b.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:8])
}
