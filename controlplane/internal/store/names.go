package store

import (
	"fmt"
	"regexp"
	"strings"
)

// Retcon named-schema namespace, tracking modes, core object names, and
// top-level Spanner fallback names (docs/contracts.md, docs/spanner-notes.md).
const (
	// SchemaRetcon is the Cloud Spanner named schema owning Retcon control-plane tables,
	// indexes, and property graph.
	SchemaRetcon = "retcon"

	// retcon.TrackedTables.TrackingMode values.
	TrackingModeInline  = "INLINE"
	TrackingModeSidecar = "SIDECAR"

	// Core Retcon control-plane tables.
	TableAgentSteps       = "retcon.AgentSteps"
	TableRowWrites        = "retcon.RowWrites"
	TableStepInputs       = "retcon.StepInputs"
	TableStepScopes       = "retcon.StepScopes"
	TableHandoffs         = "retcon.Handoffs"
	TableEscrowPolicies   = "retcon.EscrowPolicies"
	TableActions          = "retcon.Actions"
	TableIncidents        = "retcon.Incidents"
	TableQuarantinedRows  = "retcon.QuarantinedRows"
	TableReviewItems      = "retcon.ReviewItems"
	TableDriftEvents      = "retcon.DriftEvents"
	TableStreamPartitions = "retcon.StreamPartitions"
	TableTrackedTables    = "retcon.TrackedTables"
	TableRowHeads         = "retcon.RowHeads"
	TableTablePolicies    = "retcon.TablePolicies"
	TableDriftRules       = "retcon.DriftRules"
	TableAlerts           = "retcon.Alerts"
	TableGuardRules       = "retcon.GuardRules"
	TableGuardTriggers    = "retcon.GuardTriggers"
	TablePendingTurns     = "retcon.PendingTurns"
	TableNamedQueries     = "retcon.NamedQueries"

	// Core Retcon secondary indexes.
	IndexAgentStepsByConversation  = "retcon.AgentStepsByConversation"
	IndexAgentStepsByIncident      = "retcon.AgentStepsByIncident"
	IndexRowWritesByRow            = "retcon.RowWritesByRow"
	IndexStepInputsByRow           = "retcon.StepInputsByRow"
	IndexStepInputsByStep          = "retcon.StepInputsByStep"
	IndexHandoffsByStep            = "retcon.HandoffsByStep"
	IndexHandoffsByConsumer        = "retcon.HandoffsByConsumer"
	IndexHandoffsByReplayOf        = "retcon.HandoffsByReplayOf"
	IndexActionsByStep             = "retcon.ActionsByStep"
	IndexActionsByStatus           = "retcon.ActionsByStatus"
	IndexIncidentsByStep           = "retcon.IncidentsByStep"
	IndexQuarantinedRowsByIncident = "retcon.QuarantinedRowsByIncident"

	// Core Retcon property graph.
	GraphRetcon = "retcon.RetconGraph"

	// Spanner queues (top-level non-interleaved fallback; Spanner rejects queues in named schemas).
	QueueHandoff = "retcon_HandoffQueue"
	QueueAction  = "retcon_ActionQueue"

	// Default Spanner change stream (top-level fallback; Spanner rejects change streams in named schemas).
	DefaultChangeStream = "RetconChanges"
)

var validSQLIdentRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// CanonicalTableName formats a Spanner table's canonical Retcon name:
// "name" for the default schema (schema == "") and "schema.name" otherwise.
func CanonicalTableName(schema, name string) string {
	if schema == "" {
		return name
	}
	return schema + "." + name
}

// SplitTableName validates and splits a canonical table name ("table" or
// "schema.table") into its schema (empty for the default schema) and raw table name.
func SplitTableName(canonical string) (schema, name string, err error) {
	parts := strings.Split(canonical, ".")
	switch len(parts) {
	case 1:
		if !validSQLIdentRe.MatchString(parts[0]) {
			return "", "", fmt.Errorf("invalid table name %q", canonical)
		}
		return "", parts[0], nil
	case 2:
		if !validSQLIdentRe.MatchString(parts[0]) || !validSQLIdentRe.MatchString(parts[1]) {
			return "", "", fmt.Errorf("invalid table name %q", canonical)
		}
		return parts[0], parts[1], nil
	default:
		return "", "", fmt.Errorf("invalid table name %q", canonical)
	}
}

// IsValidTableName reports whether canonical is a valid canonical Spanner table
// name ("table" or "schema.table") with safe GoogleSQL identifier segments.
func IsValidTableName(canonical string) bool {
	_, _, err := SplitTableName(canonical)
	return err == nil
}

// QuoteIdent validates a single unquoted GoogleSQL identifier (such as a column
// name) and returns it wrapped in backticks.
func QuoteIdent(name string) (string, error) {
	if !validSQLIdentRe.MatchString(name) {
		return "", fmt.Errorf("invalid SQL identifier %q", name)
	}
	return "`" + name + "`", nil
}

// QuoteTableName validates a canonical table name and backtick-quotes each
// dot-separated segment individually (e.g. `Entities` or `app`.`Assets`).
func QuoteTableName(canonical string) (string, error) {
	schema, name, err := SplitTableName(canonical)
	if err != nil {
		return "", err
	}
	if schema == "" {
		return "`" + name + "`", nil
	}
	return "`" + schema + "`.`" + name + "`", nil
}

// IsRetconTable reports whether canonical refers to a table inside the retcon schema.
func IsRetconTable(canonical string) bool {
	return strings.HasPrefix(canonical, SchemaRetcon+".")
}
