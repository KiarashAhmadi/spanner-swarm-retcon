package attach

import (
	"fmt"
	"strings"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// FormatInspectReport renders an InspectReport as a concise human-readable summary.
func FormatInspectReport(report *InspectReport) string {
	if report == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Database:  projects/%s/instances/%s/databases/%s\n", report.Project, report.Instance, report.Database)
	fmt.Fprintf(&b, "Edition:   %s (queues=%t, graph=%t)\n", report.Edition, report.QueuesSupported, report.GraphSupported)
	fmt.Fprintf(&b, "Dialect:   %s\n", report.Dialect)
	fmt.Fprintf(&b, "Retention: %s\n", report.VersionRetention)

	b.WriteString("\nRetcon status:\n")
	fmt.Fprintf(&b, "  schema=%t tables=%d indexes=%d queues=%d graph=%t\n",
		report.Retcon.SchemaExists,
		len(report.Retcon.ExistingTables),
		len(report.Retcon.ExistingIndexes),
		len(report.Retcon.ExistingQueues),
		report.Retcon.GraphExists,
	)
	if len(report.Retcon.LegacyDriftTables) > 0 {
		fmt.Fprintf(&b, "  Legacy drift tables: %s\n", strings.Join(report.Retcon.LegacyDriftTables, ", "))
	}
	if len(report.Retcon.BlockingChangeStreams) > 0 {
		b.WriteString("  Change streams watching retcon.* (block detach --all):\n")
		for _, cs := range report.Retcon.BlockingChangeStreams {
			fmt.Fprintf(&b, "    - %s: %s\n", cs.StreamName, strings.Join(cs.Tables, ", "))
		}
	}
	if len(report.Retcon.TrackingColumnChangeStreams) > 0 {
		b.WriteString("  Change streams tracking Retcon columns (block detach --drop-columns):\n")
		for _, dep := range report.Retcon.TrackingColumnChangeStreams {
			fmt.Fprintf(&b, "    - %s: %s.%s\n", dep.StreamName, dep.Table, dep.Column)
		}
	}
	if len(report.Retcon.IsolatedSameNameTables) > 0 {
		fmt.Fprintf(&b, "  isolated same-name default-schema tables: %s\n", strings.Join(report.Retcon.IsolatedSameNameTables, ", "))
	}
	if len(report.Retcon.LegacyCollisions) > 0 {
		fmt.Fprintf(&b, "  legacy collisions: %s\n", strings.Join(report.Retcon.LegacyCollisions, ", "))
	}

	if report.Retcon.HasLegacyActionObjects() {
		leg := report.Retcon.LegacyActionObjects
		b.WriteString("\nLegacy action objects:\n")
		if len(leg.Tables) > 0 {
			fmt.Fprintf(&b, "  tables: %s\n", strings.Join(leg.Tables, ", "))
		}
		if len(leg.Indexes) > 0 {
			fmt.Fprintf(&b, "  indexes: %s\n", strings.Join(leg.Indexes, ", "))
		}
		if len(leg.Queues) > 0 {
			fmt.Fprintf(&b, "  queues: %s\n", strings.Join(leg.Queues, ", "))
		}
		if leg.GraphHasAction {
			fmt.Fprintf(&b, "  property graph: %s (Action/QueuedAction)\n", store.GraphRetcon)
		}
		if len(leg.ChangeStreams) > 0 {
			fmt.Fprintf(&b, "  change streams watching %s: %s\n", legacyTableActions, strings.Join(leg.ChangeStreams, ", "))
		}
		b.WriteString("  action: run 'retcon retire-actions' to inspect and drop them\n")
	}

	fmt.Fprintf(&b, "\nCustomer tables (%d):\n", len(report.Tables))
	for _, t := range report.Tables {
		pks := make([]string, len(t.PrimaryKeys))
		for i, pk := range t.PrimaryKeys {
			tag := ""
			if !pk.Supported {
				tag = "!"
			}
			pks[i] = fmt.Sprintf("%s:%s%s", pk.Name, pk.BaseType, tag)
		}
		meta := []string{fmt.Sprintf("mode=%s", t.TrackingMode)}
		if t.HasStepIDCol || t.HasCommitTsCol {
			if t.ColumnsHidden {
				meta = append(meta, "hidden")
			} else {
				meta = append(meta, "visible")
			}
		}
		if t.ParentTable != "" {
			meta = append(meta, fmt.Sprintf("interleaved_in=%s", t.ParentTable))
		}
		if len(t.ForeignKeys) > 0 {
			meta = append(meta, fmt.Sprintf("fks=%d", len(t.ForeignKeys)))
		}
		fmt.Fprintf(&b, "  - %s PK(%s) [%s]\n", t.Name, strings.Join(pks, ", "), strings.Join(meta, ", "))
	}

	if len(report.Warnings) > 0 {
		b.WriteString("\nWarnings:\n")
		for _, w := range report.Warnings {
			fmt.Fprintf(&b, "  - %s\n", w)
		}
	}
	return b.String()
}

// FormatPlanSQL renders DDL statements as semicolon-terminated SQL with optional
// warning comments.
func FormatPlanSQL(stmts []string, warnings []string) string {
	var b strings.Builder
	for _, w := range warnings {
		fmt.Fprintf(&b, "-- WARNING: %s\n", w)
	}
	if len(warnings) > 0 && len(stmts) > 0 {
		b.WriteByte('\n')
	}
	if len(stmts) == 0 {
		b.WriteString("-- No DDL changes required.\n")
		return b.String()
	}
	for i, s := range stmts {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(strings.TrimSpace(s))
		b.WriteString(";\n")
	}
	return b.String()
}

// FormatAttachPlan renders an AttachPlan (SQL plus TrackedTables upsert comments).
func FormatAttachPlan(plan *AttachPlan) string {
	if plan == nil {
		return "-- No changes required.\n"
	}
	var b strings.Builder
	b.WriteString(FormatPlanSQL(plan.DDL, plan.Warnings))
	if len(plan.Upserts) > 0 {
		b.WriteByte('\n')
		for _, u := range plan.Upserts {
			fmt.Fprintf(&b, "-- UPSERT retcon.TrackedTables: %s (%s)\n", u.TableName, u.TrackingMode)
		}
	}
	return b.String()
}

// FormatDetachPlan renders a DetachPlan (SQL plus TrackedTables delete comments).
func FormatDetachPlan(plan *DetachPlan) string {
	if plan == nil {
		return "-- No changes required.\n"
	}
	var b strings.Builder
	b.WriteString(FormatPlanSQL(plan.DDL, plan.Warnings))
	if len(plan.DeleteTrackedTables) > 0 {
		b.WriteByte('\n')
		for _, name := range plan.DeleteTrackedTables {
			fmt.Fprintf(&b, "-- DELETE retcon.TrackedTables: %s\n", name)
		}
	}
	return b.String()
}

// FormatUpgradePlan renders an UpgradePlan as semicolon-terminated SQL.
func FormatUpgradePlan(plan *UpgradePlan) string {
	if plan == nil {
		return "-- No DDL changes required.\n"
	}
	return FormatPlanSQL(plan.DDL, plan.Warnings)
}
