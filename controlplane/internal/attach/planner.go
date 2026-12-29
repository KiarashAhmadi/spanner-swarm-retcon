package attach

import (
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	// DefaultAttachRetention is the default version_retention_period requested by attach.
	DefaultAttachRetention = "7d"

	// MaxChangeStreamRetention is Cloud Spanner's maximum retention_period for change streams.
	MaxChangeStreamRetention = 7 * 24 * time.Hour
)

var (
	coreRecoveryTables = []string{
		store.TableIncidents,
		store.TableQuarantinedRows,
		store.TableReviewItems,
	}

	interleavedCoreTables = map[string]bool{
		store.TableRowWrites:  true,
		store.TableStepScopes: true,
	}

	durationRe = regexp.MustCompile(`^([0-9]+)([mhd])$`)

	reAlterDB      = regexp.MustCompile(`(?is)^ALTER\s+DATABASE\b`)
	reCreateSchema = regexp.MustCompile(`(?is)^CREATE\s+SCHEMA\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_]*)`)
	reCreateTable  = regexp.MustCompile(`(?is)^CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)`)
	reCreateIndex  = regexp.MustCompile(`(?is)^CREATE\s+(?:UNIQUE\s+)?(?:NULL_FILTERED\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)`)
	reCreateQueue  = regexp.MustCompile(`(?is)^CREATE\s+QUEUE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)`)
	reCreateGraph  = regexp.MustCompile(`(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?PROPERTY\s+GRAPH\s+([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)`)
	reCreateStream = regexp.MustCompile(`(?is)^CREATE\s+CHANGE\s+STREAM\s+([A-Za-z_][A-Za-z0-9_]*)`)
)

// AttachOptions configures BuildAttachPlan.
type AttachOptions struct {
	DatabaseID    string
	Tables        []string
	AllTables     bool
	Mode          string // "inline" | "sidecar" (default "inline")
	HiddenColumns string // "auto" | "true" | "false" (default "auto" -> HIDDEN)
	Retention     string // default "7d"
	StreamName    string // default "RetconChanges"
}

// TrackedTableUpsert describes one row to upsert into retcon.TrackedTables.
type TrackedTableUpsert struct {
	TableName    string `json:"table_name"`
	TrackingMode string `json:"tracking_mode"` // INLINE | SIDECAR
}

// AttachPlan is the deterministic, idempotent plan returned by BuildAttachPlan.
type AttachPlan struct {
	DDL        []string             `json:"ddl"`
	DDLBatches [][]string           `json:"ddl_batches,omitempty"`
	Upserts    []TrackedTableUpsert `json:"upserts"`
	Warnings   []string             `json:"warnings,omitempty"`
}

// IsNoop reports whether applying plan requires zero DDL and zero metadata upserts.
func (p *AttachPlan) IsNoop() bool {
	return p == nil || (len(p.DDL) == 0 && len(p.Upserts) == 0)
}

// DetachOptions configures BuildDetachPlan.
type DetachOptions struct {
	Tables      []string
	All         bool
	DropColumns bool
	Force       bool
	StreamName  string // default "RetconChanges"
}

// QueueCounts holds current row counts in Retcon's Spanner handoff queue.
type QueueCounts struct {
	HandoffQueue int64 `json:"handoff_queue"`
}

// DetachPlan is the deterministic plan returned by BuildDetachPlan.
type DetachPlan struct {
	DDL                 []string   `json:"ddl"`
	DDLBatches          [][]string `json:"ddl_batches,omitempty"`
	DeleteTrackedTables []string   `json:"delete_tracked_tables"`
	Warnings            []string   `json:"warnings,omitempty"`
	Full                bool       `json:"full"`
}

// IsNoop reports whether applying plan requires zero DDL and zero metadata deletes.
func (p *DetachPlan) IsNoop() bool {
	return p == nil || (len(p.DDL) == 0 && len(p.DeleteTrackedTables) == 0)
}

// UpgradeOptions configures BuildUpgradePlan.
type UpgradeOptions struct {
	DatabaseID string
}

// UpgradePlan is the deterministic, additive-only DDL plan returned by BuildUpgradePlan.
type UpgradePlan struct {
	DDL        []string   `json:"ddl"`
	DDLBatches [][]string `json:"ddl_batches,omitempty"`
	Warnings   []string   `json:"warnings,omitempty"`
}

// IsNoop reports whether applying plan requires zero DDL statements.
func (p *UpgradePlan) IsNoop() bool {
	return p == nil || len(p.DDL) == 0
}

// ParseRetentionDuration parses a Spanner retention duration string using
// minutes (m), hours (h), or days (d), such as "60m", "1h", "24h", or "7d".
func ParseRetentionDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	m := durationRe.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("invalid retention duration %q (expected positive integer with m, h, or d suffix)", raw)
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid retention duration %q: must be positive", raw)
	}
	switch m[2] {
	case "m":
		return time.Duration(n) * time.Minute, nil
	case "h":
		return time.Duration(n) * time.Hour, nil
	case "d":
		return time.Duration(n) * 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("invalid retention duration unit %q", m[2])
	}
}

// BuildAttachPlan computes the minimal, idempotent DDL and retcon.TrackedTables
// upserts required to attach Retcon to the inspected database.
func BuildAttachPlan(report *InspectReport, opts AttachOptions) (*AttachPlan, error) {
	if report == nil {
		return nil, fmt.Errorf("attach: inspect report is required")
	}
	if report.Retcon.HasLegacyActionObjects() {
		return nil, LegacyActionObjectsError(report.Retcon.LegacyActionObjects)
	}
	if strings.EqualFold(report.Dialect, DialectPostgreSQL) {
		return nil, fmt.Errorf("attach: PostgreSQL-dialect Spanner database %q is not supported", report.Database)
	}

	dbID := strings.TrimSpace(opts.DatabaseID)
	if dbID == "" {
		dbID = report.Database
	}
	if dbID == "" {
		return nil, fmt.Errorf("attach: database ID is required")
	}

	modeLower := strings.ToLower(strings.TrimSpace(opts.Mode))
	if modeLower == "" {
		modeLower = "inline"
	}
	var modeUpper string
	switch modeLower {
	case "inline":
		modeUpper = store.TrackingModeInline
	case "sidecar":
		modeUpper = store.TrackingModeSidecar
	default:
		return nil, fmt.Errorf("attach: invalid mode %q (expected inline or sidecar)", opts.Mode)
	}

	hiddenOpt := strings.ToLower(strings.TrimSpace(opts.HiddenColumns))
	if hiddenOpt == "" {
		hiddenOpt = "auto"
	}
	var useHidden bool
	switch hiddenOpt {
	case "auto", "true":
		useHidden = true
	case "false":
		useHidden = false
	default:
		return nil, fmt.Errorf("attach: invalid hidden-columns %q (expected auto, true, or false)", opts.HiddenColumns)
	}

	retentionStr := strings.TrimSpace(opts.Retention)
	if retentionStr == "" {
		retentionStr = DefaultAttachRetention
	}
	reqRetention, err := ParseRetentionDuration(retentionStr)
	if err != nil {
		return nil, fmt.Errorf("attach: %w", err)
	}

	streamName := strings.TrimSpace(opts.StreamName)
	if streamName == "" {
		if report.Retcon.StreamName != "" {
			streamName = report.Retcon.StreamName
		} else {
			streamName = store.DefaultChangeStream
		}
	}
	if !store.IsValidTableName(streamName) || strings.Contains(streamName, ".") {
		return nil, fmt.Errorf("attach: invalid change stream name %q (must be a top-level identifier)", streamName)
	}

	if opts.AllTables && len(opts.Tables) > 0 {
		return nil, fmt.Errorf("attach: --tables and --all-tables are mutually exclusive")
	}
	if !opts.AllTables && len(opts.Tables) == 0 {
		return nil, fmt.Errorf("attach: specify at least one table (--tables) or --all-tables")
	}

	plan := &AttachPlan{
		DDL:      []string{},
		Upserts:  []TrackedTableUpsert{},
		Warnings: append([]string(nil), report.Warnings...),
	}

	// Resolve and validate target tables.
	var targets []TableReport
	if opts.AllTables {
		if len(report.Tables) == 0 {
			return nil, fmt.Errorf("attach: no customer base tables found in database %q", dbID)
		}
		targets = append(targets, report.Tables...)
	} else {
		seen := make(map[string]bool, len(opts.Tables))
		for _, raw := range opts.Tables {
			name := strings.TrimSpace(raw)
			if name == "" {
				continue
			}
			if seen[name] {
				continue
			}
			seen[name] = true
			if !store.IsValidTableName(name) {
				return nil, fmt.Errorf("attach: invalid table name %q", name)
			}
			if store.IsRetconTable(name) {
				return nil, fmt.Errorf("attach: cannot attach internal table %q", name)
			}
			tr, ok := report.TableByName(name)
			if !ok {
				return nil, fmt.Errorf("attach: table %q not found as a customer BASE TABLE", name)
			}
			targets = append(targets, tr)
		}
		if len(targets) == 0 {
			return nil, fmt.Errorf("attach: specify at least one table (--tables) or --all-tables")
		}
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Name < targets[j].Name })

	for _, tr := range targets {
		if len(tr.PrimaryKeys) == 0 {
			return nil, fmt.Errorf("attach: table %q has no primary key", tr.Name)
		}
		if len(tr.UnsupportedPKs) > 0 {
			names := make([]string, len(tr.UnsupportedPKs))
			for i, pk := range tr.UnsupportedPKs {
				names[i] = fmt.Sprintf("%s (%s)", pk.Name, pk.SpannerType)
			}
			return nil, fmt.Errorf("attach: table %q has unsupported primary-key column type(s): %s", tr.Name, strings.Join(names, ", "))
		}
		for _, pk := range tr.PrimaryKeys {
			if !store.IsSupportedPKType(pk.BaseType) {
				return nil, fmt.Errorf("attach: table %q primary-key column %s has unsupported type %q", tr.Name, pk.Name, pk.SpannerType)
			}
		}
	}

	// 1. Version retention upgrade (never downgrade).
	curRetStr := strings.TrimSpace(report.VersionRetention)
	if curRetStr == "" {
		curRetStr = DefaultVersionRetention
	}
	curRetention, err := ParseRetentionDuration(curRetStr)
	if err != nil {
		// Unparseable existing retention: warn and emit requested upgrade conservatively.
		plan.Warnings = append(plan.Warnings, fmt.Sprintf("could not parse existing version_retention_period %q; emitting requested %s", curRetStr, retentionStr))
		plan.DDL = append(plan.DDL, fmt.Sprintf("ALTER DATABASE `%s` SET OPTIONS (version_retention_period = '%s')", dbID, retentionStr))
	} else if curRetention < reqRetention {
		plan.DDL = append(plan.DDL, fmt.Sprintf("ALTER DATABASE `%s` SET OPTIONS (version_retention_period = '%s')", dbID, retentionStr))
	}

	// 2. Missing core schema, tables, indexes, queues, and property graph from embedded DDL.
	existingTables := toStringSet(report.Retcon.ExistingTables)
	existingIndexes := toStringSet(report.Retcon.ExistingIndexes)
	existingQueues := toStringSet(report.Retcon.ExistingQueues)

	for _, stmt := range migrate.EmbeddedCoreStatements(dbID) {
		kind, name := classifyCoreStatement(stmt)
		switch kind {
		case "ALTER_DATABASE", "CHANGE_STREAM":
			continue
		case "SCHEMA":
			if report.Retcon.SchemaExists {
				continue
			}
		case "TABLE":
			if existingTables[name] {
				if cols, ok := report.Retcon.ExistingColumns[name]; ok {
					addStmts, err := planMissingCoreColumns(name, stmt, cols, nil, false)
					if err != nil {
						return nil, fmt.Errorf("attach: %w", err)
					}
					plan.DDL = append(plan.DDL, addStmts...)
				}
				continue
			}
		case "INDEX":
			if existingIndexes[name] {
				continue
			}
		case "QUEUE":
			if existingQueues[name] {
				continue
			}
		case "PROPERTY_GRAPH":
			if report.Retcon.GraphExists {
				continue
			}
		}
		plan.DDL = append(plan.DDL, stmt)
	}

	// 3. Per-table tracking columns (inline) and retcon.TrackedTables upserts.
	hiddenClause := ""
	if useHidden {
		hiddenClause = " HIDDEN"
	}
	targetSet := make(map[string]bool, len(targets))
	for _, tr := range targets {
		targetSet[tr.Name] = true
		quoted, err := store.QuoteTableName(tr.Name)
		if err != nil {
			return nil, fmt.Errorf("attach: %w", err)
		}
		switch modeUpper {
		case store.TrackingModeInline:
			if !tr.HasStepIDCol {
				plan.DDL = append(plan.DDL, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s STRING(36)%s", quoted, store.ColRetconStepID, hiddenClause))
			}
			if !tr.HasCommitTsCol {
				plan.DDL = append(plan.DDL, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s TIMESTAMP%s OPTIONS (allow_commit_timestamp = true)", quoted, store.ColRetconCommitTs, hiddenClause))
			}
		case store.TrackingModeSidecar:
			if tr.HasStepIDCol {
				plan.Warnings = append(plan.Warnings, fmt.Sprintf("table %q already has column %s; attaching in SIDECAR mode leaves existing columns untouched", tr.Name, store.ColRetconStepID))
			}
		}
		if !tr.InTrackedTables || tr.TrackingMode != modeUpper {
			plan.Upserts = append(plan.Upserts, TrackedTableUpsert{
				TableName:    tr.Name,
				TrackingMode: modeUpper,
			})
		}
	}

	// 4. Change stream watch set: (existing tracked ∪ newly attached) ∪ core recovery tables.
	watchSet := make(map[string]bool)
	for _, ct := range coreRecoveryTables {
		watchSet[ct] = true
	}
	for _, tr := range report.Tables {
		if tr.TrackingMode != TrackingModeNone && tr.TrackingMode != "" {
			watchSet[tr.Name] = true
		}
	}
	for name := range targetSet {
		watchSet[name] = true
	}
	wantWatched := sortedStringKeys(watchSet)

	streamRetention := retentionStr
	if reqRetention > MaxChangeStreamRetention {
		streamRetention = "7d"
	}

	curWatched := slices.Clone(report.Retcon.WatchedTables)
	sort.Strings(curWatched)

	if !report.Retcon.StreamExists {
		plan.DDL = append(plan.DDL, fmt.Sprintf(
			"CREATE CHANGE STREAM %s FOR %s OPTIONS (retention_period = '%s', value_capture_type = 'NEW_ROW_AND_OLD_VALUES')",
			streamName, strings.Join(wantWatched, ", "), streamRetention,
		))
	} else if !slices.Equal(curWatched, wantWatched) {
		plan.DDL = append(plan.DDL, fmt.Sprintf(
			"ALTER CHANGE STREAM %s SET FOR %s",
			streamName, strings.Join(wantWatched, ", "),
		))
	}

	if len(plan.DDL) > 0 {
		plan.DDLBatches = [][]string{slices.Clone(plan.DDL)}
	}
	return plan, nil
}

// BuildDetachPlan computes the DDL and retcon.TrackedTables deletions needed to
// detach specific tables (--tables) or uninstall Retcon completely (--all).
func BuildDetachPlan(report *InspectReport, opts DetachOptions, queueCounts QueueCounts) (*DetachPlan, error) {
	if report == nil {
		return nil, fmt.Errorf("detach: inspect report is required")
	}
	if report.Retcon.HasLegacyActionObjects() {
		return nil, LegacyActionObjectsError(report.Retcon.LegacyActionObjects)
	}
	if opts.All && len(opts.Tables) > 0 {
		return nil, fmt.Errorf("detach: --all and --tables are mutually exclusive")
	}
	if !opts.All && len(opts.Tables) == 0 {
		return nil, fmt.Errorf("detach: specify --tables or --all")
	}

	streamName := strings.TrimSpace(opts.StreamName)
	if streamName == "" {
		if report.Retcon.StreamName != "" {
			streamName = report.Retcon.StreamName
		} else {
			streamName = store.DefaultChangeStream
		}
	}
	if !store.IsValidTableName(streamName) || strings.Contains(streamName, ".") {
		return nil, fmt.Errorf("detach: invalid change stream name %q", streamName)
	}

	plan := &DetachPlan{
		DDL:                 []string{},
		DeleteTrackedTables: []string{},
		Full:                opts.All,
	}

	addBatch := func(stmts []string) {
		if len(stmts) == 0 {
			return
		}
		plan.DDLBatches = append(plan.DDLBatches, stmts)
		plan.DDL = append(plan.DDL, stmts...)
	}

	if opts.All {
		if !opts.Force && queueCounts.HandoffQueue > 0 {
			return nil, fmt.Errorf(
				"detach: refusing full detach with pending queue messages (%s=%d); drain queues or pass --force",
				store.QueueHandoff, queueCounts.HandoffQueue,
			)
		}

		// Batch 1: change stream, property graph, queues.
		var batch1 []string
		if report.Retcon.StreamExists {
			batch1 = append(batch1, fmt.Sprintf("DROP CHANGE STREAM %s", streamName))
		}
		if report.Retcon.GraphExists {
			batch1 = append(batch1, fmt.Sprintf("DROP PROPERTY GRAPH %s", store.GraphRetcon))
		}
		existingQueues := slices.Clone(report.Retcon.ExistingQueues)
		sort.Strings(existingQueues)
		for _, q := range existingQueues {
			batch1 = append(batch1, fmt.Sprintf("DROP QUEUE %s", q))
		}
		addBatch(batch1)

		// Batch 2: secondary indexes, interleaved child tables, then remaining retcon.* tables.
		var batch2 []string
		existingIndexes := slices.Clone(report.Retcon.ExistingIndexes)
		sort.Strings(existingIndexes)
		for _, idx := range existingIndexes {
			batch2 = append(batch2, fmt.Sprintf("DROP INDEX %s", idx))
		}
		existingTables := slices.Clone(report.Retcon.ExistingTables)
		sort.Strings(existingTables)
		var childTables, rootTables []string
		for _, tbl := range existingTables {
			if interleavedCoreTables[tbl] {
				childTables = append(childTables, tbl)
			} else {
				rootTables = append(rootTables, tbl)
			}
		}
		for _, tbl := range childTables {
			batch2 = append(batch2, fmt.Sprintf("DROP TABLE %s", tbl))
		}
		for _, tbl := range rootTables {
			batch2 = append(batch2, fmt.Sprintf("DROP TABLE %s", tbl))
		}
		addBatch(batch2)

		// Batch 3: schema (separate batch so Spanner sees all contained tables dropped).
		if report.Retcon.SchemaExists {
			addBatch([]string{fmt.Sprintf("DROP SCHEMA %s", store.SchemaRetcon)})
		}

		// Batch 4 (optional): drop inline tracking columns from previously tracked inline tables.
		if opts.DropColumns {
			var dropCols []string
			for _, tr := range report.Tables {
				if tr.TrackingMode != store.TrackingModeInline {
					continue
				}
				stmts, err := dropTrackingColumnStatements(tr)
				if err != nil {
					return nil, fmt.Errorf("detach: %w", err)
				}
				dropCols = append(dropCols, stmts...)
			}
			addBatch(dropCols)
		}

		return plan, nil
	}

	// Per-table detach.
	detachSet := make(map[string]bool, len(opts.Tables))
	var targets []TableReport
	for _, raw := range opts.Tables {
		name := strings.TrimSpace(raw)
		if name == "" || detachSet[name] {
			continue
		}
		if !store.IsValidTableName(name) {
			return nil, fmt.Errorf("detach: invalid table name %q", name)
		}
		if store.IsRetconTable(name) {
			return nil, fmt.Errorf("detach: cannot detach internal table %q", name)
		}
		tr, ok := report.TableByName(name)
		if !ok {
			return nil, fmt.Errorf("detach: table %q not found", name)
		}
		detachSet[name] = true
		targets = append(targets, tr)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("detach: specify at least one table (--tables) or --all")
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Name < targets[j].Name })

	// Batch 1: update change stream watch set to remove detached tables.
	if report.Retcon.StreamExists {
		watchSet := make(map[string]bool)
		for _, ct := range coreRecoveryTables {
			watchSet[ct] = true
		}
		for _, tr := range report.Tables {
			if tr.TrackingMode != TrackingModeNone && tr.TrackingMode != "" && !detachSet[tr.Name] {
				watchSet[tr.Name] = true
			}
		}
		wantWatched := sortedStringKeys(watchSet)
		curWatched := slices.Clone(report.Retcon.WatchedTables)
		sort.Strings(curWatched)
		if !slices.Equal(curWatched, wantWatched) {
			addBatch([]string{fmt.Sprintf("ALTER CHANGE STREAM %s SET FOR %s", streamName, strings.Join(wantWatched, ", "))})
		}
	}

	for _, tr := range targets {
		if tr.InTrackedTables {
			plan.DeleteTrackedTables = append(plan.DeleteTrackedTables, tr.Name)
		}
	}

	// Batch 2 (optional): drop tracking columns AFTER change stream update.
	if opts.DropColumns {
		var dropCols []string
		for _, tr := range targets {
			stmts, err := dropTrackingColumnStatements(tr)
			if err != nil {
				return nil, fmt.Errorf("detach: %w", err)
			}
			dropCols = append(dropCols, stmts...)
		}
		addBatch(dropCols)
	}

	return plan, nil
}

// BuildUpgradePlan diffs the embedded declarative Retcon core schema against
// report and emits additive-only DDL: CREATE TABLE, CREATE INDEX, and
// ALTER TABLE ... ADD COLUMN of nullable columns. Any other required schema
// difference is refused with a descriptive error (D20).
func BuildUpgradePlan(report *InspectReport, opts UpgradeOptions) (*UpgradePlan, error) {
	if report == nil {
		return nil, fmt.Errorf("upgrade: inspect report is required")
	}
	if strings.EqualFold(report.Dialect, DialectPostgreSQL) {
		return nil, fmt.Errorf("upgrade: PostgreSQL-dialect Spanner database %q is not supported", report.Database)
	}
	dbID := strings.TrimSpace(opts.DatabaseID)
	if dbID == "" {
		dbID = report.Database
	}
	if dbID == "" {
		return nil, fmt.Errorf("upgrade: database ID is required")
	}
	return buildUpgradePlanFromStatements(report, migrate.EmbeddedCoreStatements(dbID))
}

func buildUpgradePlanFromStatements(report *InspectReport, stmts []string) (*UpgradePlan, error) {
	if !report.Retcon.SchemaExists {
		return nil, fmt.Errorf("upgrade: schema %q does not exist (upgrade only emits CREATE TABLE, CREATE INDEX, and nullable ADD COLUMN; run retcon attach first)", store.SchemaRetcon)
	}

	existingTables := toStringSet(report.Retcon.ExistingTables)
	existingIndexes := toStringSet(report.Retcon.ExistingIndexes)
	existingQueues := toStringSet(report.Retcon.ExistingQueues)

	plan := &UpgradePlan{
		DDL:      []string{},
		Warnings: append([]string(nil), report.Warnings...),
	}
	if report.Retcon.HasLegacyActionObjects() {
		plan.Warnings = append(plan.Warnings, legacyActionUpgradeWarning)
	}

	for _, stmt := range stmts {
		kind, name := classifyCoreStatement(stmt)
		switch kind {
		case "ALTER_DATABASE", "CHANGE_STREAM", "SCHEMA":
			continue
		case "QUEUE":
			if !existingQueues[name] {
				return nil, fmt.Errorf("upgrade: missing queue %s cannot be expressed (upgrade only allows CREATE TABLE, CREATE INDEX, and nullable ADD COLUMN)", name)
			}
		case "PROPERTY_GRAPH":
			if !report.Retcon.GraphExists {
				return nil, fmt.Errorf("upgrade: missing property graph %s cannot be expressed (upgrade only allows CREATE TABLE, CREATE INDEX, and nullable ADD COLUMN)", name)
			}
		case "INDEX":
			if !existingIndexes[name] {
				plan.DDL = append(plan.DDL, stmt)
			}
		case "TABLE":
			if !existingTables[name] {
				plan.DDL = append(plan.DDL, stmt)
				continue
			}
			existingCols, ok := report.Retcon.ExistingColumns[name]
			if !ok {
				return nil, fmt.Errorf("upgrade: missing inspected column metadata for existing table %s", name)
			}
			var existingDefs map[string]CoreColumnInfo
			if report.Retcon.ExistingColumnDefs != nil {
				existingDefs = report.Retcon.ExistingColumnDefs[name]
			}
			addStmts, err := planMissingCoreColumns(name, stmt, existingCols, existingDefs, true)
			if err != nil {
				return nil, fmt.Errorf("upgrade: %w", err)
			}
			plan.DDL = append(plan.DDL, addStmts...)
		default:
			return nil, fmt.Errorf("upgrade: unsupported statement in target schema cannot be expressed: %s", summarizeStmt(stmt))
		}
	}

	if len(plan.DDL) > 0 {
		plan.DDLBatches = [][]string{slices.Clone(plan.DDL)}
	}
	return plan, nil
}

type parsedColumnDef struct {
	Name        string
	SpannerType string
	NotNull     bool
	RawDef      string
}

func planMissingCoreColumns(tableName, createTableStmt string, existingCols []string, existingDefs map[string]CoreColumnInfo, strict bool) ([]string, error) {
	wantCols, err := parseCreateTableColumns(createTableStmt)
	if err != nil {
		return nil, fmt.Errorf("parse columns of %s: %w", tableName, err)
	}

	existingSet := make(map[string]bool, len(existingCols))
	for _, c := range existingCols {
		existingSet[strings.ToLower(c)] = true
	}

	wantByLower := make(map[string]parsedColumnDef, len(wantCols))
	for _, wc := range wantCols {
		wantByLower[strings.ToLower(wc.Name)] = wc
	}

	if strict {
		// Detect columns present in DB but absent from target schema (DROP COLUMN not allowed).
		for _, ec := range existingCols {
			if _, ok := wantByLower[strings.ToLower(ec)]; !ok {
				return nil, fmt.Errorf("table %s has column %s not present in target schema (DROP COLUMN is not allowed)", tableName, ec)
			}
		}
		// Detect type or nullability drift on existing columns (ALTER COLUMN not allowed).
		if len(existingDefs) > 0 {
			for _, wc := range wantCols {
				ed, ok := existingDefs[wc.Name]
				if !ok {
					for k, v := range existingDefs {
						if strings.EqualFold(k, wc.Name) {
							ed = v
							ok = true
							break
						}
					}
				}
				if !ok {
					continue
				}
				wantNullable := !wc.NotNull
				if normalizeColumnType(ed.SpannerType) != normalizeColumnType(wc.SpannerType) || ed.Nullable != wantNullable {
					return nil, fmt.Errorf(
						"column %s.%s differs from target schema (existing: %s nullable=%t, target: %s nullable=%t; ALTER COLUMN is not allowed)",
						tableName, wc.Name, ed.SpannerType, ed.Nullable, wc.SpannerType, wantNullable,
					)
				}
			}
		}
	}

	var stmts []string
	for _, wc := range wantCols {
		if existingSet[strings.ToLower(wc.Name)] {
			continue
		}
		if wc.NotNull {
			return nil, fmt.Errorf("cannot add NOT NULL column %s.%s (only nullable ADD COLUMN is allowed)", tableName, wc.Name)
		}
		stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s", tableName, wc.RawDef))
	}
	return stmts, nil
}

// parseCreateTableColumns extracts top-level column definitions from a Spanner
// CREATE TABLE statement (ignoring CONSTRAINT/CHECK/FOREIGN/PRIMARY clauses).
func parseCreateTableColumns(stmt string) ([]parsedColumnDef, error) {
	openIdx := strings.IndexByte(stmt, '(')
	if openIdx == -1 {
		return nil, fmt.Errorf("missing opening '(' in CREATE TABLE statement")
	}
	closeIdx := findMatchingParen(stmt, openIdx)
	if closeIdx == -1 {
		return nil, fmt.Errorf("unmatched '(' in CREATE TABLE statement")
	}
	body := stmt[openIdx+1 : closeIdx]
	items := splitTopLevelCSV(body)

	var cols []parsedColumnDef
	for _, rawItem := range items {
		norm := collapseWhitespace(rawItem)
		if norm == "" {
			continue
		}
		firstTok := firstSQLToken(norm)
		switch strings.ToUpper(strings.Trim(firstTok, "`")) {
		case "CONSTRAINT", "CHECK", "FOREIGN", "PRIMARY", "SYNONYM":
			continue
		}
		col, err := parseColumnDefinition(norm)
		if err != nil {
			return nil, err
		}
		cols = append(cols, col)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("no columns parsed from CREATE TABLE statement")
	}
	return cols, nil
}

func parseColumnDefinition(raw string) (parsedColumnDef, error) {
	tokens := tokenizeTopLevel(raw)
	if len(tokens) < 2 {
		return parsedColumnDef{}, fmt.Errorf("invalid column definition %q", raw)
	}
	name := strings.Trim(tokens[0], "`")

	// Collect type tokens until a column attribute keyword.
	var typeParts []string
	i := 1
	for i < len(tokens) {
		up := strings.ToUpper(tokens[i])
		if up == "NOT" || up == "NULL" || up == "HIDDEN" || up == "DEFAULT" || up == "AS" || up == "OPTIONS" || up == "PRIMARY" {
			break
		}
		typeParts = append(typeParts, tokens[i])
		i++
	}
	if len(typeParts) == 0 {
		return parsedColumnDef{}, fmt.Errorf("missing type in column definition %q", raw)
	}

	notNull := false
	for j := i; j < len(tokens)-1; j++ {
		if strings.EqualFold(tokens[j], "NOT") && strings.EqualFold(tokens[j+1], "NULL") {
			notNull = true
			break
		}
	}

	return parsedColumnDef{
		Name:        name,
		SpannerType: strings.Join(typeParts, ""),
		NotNull:     notNull,
		RawDef:      raw,
	}, nil
}

func findMatchingParen(s string, openIdx int) int {
	depth := 0
	inSingle, inDouble, inBacktick := false, false, false
	for i := openIdx; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
			continue
		}
		if inDouble {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inBacktick {
			if ch == '`' {
				inBacktick = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '`':
			inBacktick = true
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func splitTopLevelCSV(s string) []string {
	var parts []string
	parenDepth, angleDepth := 0, 0
	inSingle, inDouble, inBacktick := false, false, false
	start := 0
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
			continue
		}
		if inDouble {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inBacktick {
			if ch == '`' {
				inBacktick = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '`':
			inBacktick = true
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		case '<':
			angleDepth++
		case '>':
			if angleDepth > 0 {
				angleDepth--
			}
		case ',':
			if parenDepth == 0 && angleDepth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func tokenizeTopLevel(s string) []string {
	var tokens []string
	var cur strings.Builder
	parenDepth, angleDepth := 0, 0
	inSingle, inDouble, inBacktick := false, false, false
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			cur.WriteByte(ch)
			if ch == '\\' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				continue
			}
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					cur.WriteByte(s[i])
				} else {
					inSingle = false
				}
			}
			continue
		}
		if inDouble {
			cur.WriteByte(ch)
			if ch == '\\' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inBacktick {
			cur.WriteByte(ch)
			if ch == '`' {
				inBacktick = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
			cur.WriteByte(ch)
		case '"':
			inDouble = true
			cur.WriteByte(ch)
		case '`':
			inBacktick = true
			cur.WriteByte(ch)
		case '(':
			parenDepth++
			cur.WriteByte(ch)
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
			cur.WriteByte(ch)
		case '<':
			angleDepth++
			cur.WriteByte(ch)
		case '>':
			if angleDepth > 0 {
				angleDepth--
			}
			cur.WriteByte(ch)
		case ' ', '\t', '\n', '\r':
			if parenDepth == 0 && angleDepth == 0 {
				flush()
			} else {
				cur.WriteByte(' ')
			}
		default:
			cur.WriteByte(ch)
		}
	}
	flush()
	return tokens
}

func firstSQLToken(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r' || s[i] == '(' {
			return s[:i]
		}
	}
	return s
}

func collapseWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func normalizeColumnType(t string) string {
	return strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(t), " ", ""))
}

func summarizeStmt(stmt string) string {
	s := collapseWhitespace(stmt)
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}

func dropTrackingColumnStatements(tr TableReport) ([]string, error) {
	if !tr.HasStepIDCol && !tr.HasCommitTsCol {
		return nil, nil
	}
	quoted, err := store.QuoteTableName(tr.Name)
	if err != nil {
		return nil, err
	}
	var stmts []string
	if tr.HasStepIDCol {
		stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", quoted, store.ColRetconStepID))
	}
	if tr.HasCommitTsCol {
		stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", quoted, store.ColRetconCommitTs))
	}
	return stmts, nil
}

func classifyCoreStatement(stmt string) (kind, name string) {
	s := strings.TrimSpace(stmt)
	if reAlterDB.MatchString(s) {
		return "ALTER_DATABASE", ""
	}
	if m := reCreateSchema.FindStringSubmatch(s); m != nil {
		return "SCHEMA", m[1]
	}
	if m := reCreateTable.FindStringSubmatch(s); m != nil {
		return "TABLE", m[1]
	}
	if m := reCreateIndex.FindStringSubmatch(s); m != nil {
		return "INDEX", m[1]
	}
	if m := reCreateQueue.FindStringSubmatch(s); m != nil {
		return "QUEUE", m[1]
	}
	if m := reCreateGraph.FindStringSubmatch(s); m != nil {
		return "PROPERTY_GRAPH", m[1]
	}
	if m := reCreateStream.FindStringSubmatch(s); m != nil {
		return "CHANGE_STREAM", m[1]
	}
	return "OTHER", ""
}

func toStringSet(items []string) map[string]bool {
	set := make(map[string]bool, len(items))
	for _, s := range items {
		set[s] = true
	}
	return set
}

func sortedStringKeys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
