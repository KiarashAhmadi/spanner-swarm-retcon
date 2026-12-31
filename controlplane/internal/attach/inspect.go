// Package attach implements database inspection and idempotent attach/detach
// planning and execution for installing Retcon onto existing Cloud Spanner databases.
package attach

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instance "cloud.google.com/go/spanner/admin/instance/apiv1"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

const (
	// TrackingModeNone indicates a customer table is not currently tracked by Retcon.
	TrackingModeNone = "NONE"

	// DefaultVersionRetention is Cloud Spanner's default version_retention_period when unset.
	DefaultVersionRetention = "1h"

	// DialectGoogleSQL and DialectPostgreSQL describe the Spanner database dialect.
	DialectGoogleSQL  = "GOOGLE_STANDARD_SQL"
	DialectPostgreSQL = "POSTGRESQL"

	// Edition constants returned by InspectReport.Edition.
	EditionStandard       = "STANDARD"
	EditionEnterprise     = "ENTERPRISE"
	EditionEnterprisePlus = "ENTERPRISE_PLUS"
	EditionUnknown        = "UNKNOWN"
)

// PKColumnInfo describes one primary-key column in an InspectReport.
type PKColumnInfo struct {
	Name        string `json:"name"`
	SpannerType string `json:"spanner_type"`
	BaseType    string `json:"base_type"`
	Supported   bool   `json:"supported"`
}

// TableReport summarizes one customer BASE TABLE discovered by Inspect.
type TableReport struct {
	Name            string             `json:"name"`
	Schema          string             `json:"schema"`
	RawName         string             `json:"raw_name"`
	PrimaryKeys     []PKColumnInfo     `json:"primary_keys"`
	UnsupportedPKs  []PKColumnInfo     `json:"unsupported_pks,omitempty"`
	ParentTable     string             `json:"parent_table,omitempty"`
	OnDeleteAction  string             `json:"on_delete_action,omitempty"`
	ForeignKeys     []store.ForeignKey `json:"foreign_keys,omitempty"`
	TrackingMode    string             `json:"tracking_mode"` // NONE | INLINE | SIDECAR
	InTrackedTables bool               `json:"in_tracked_tables"`
	HasStepIDCol    bool               `json:"has_step_id_col"`
	HasCommitTsCol  bool               `json:"has_commit_ts_col"`
	ColumnsHidden   bool               `json:"columns_hidden"`
}

// ChangeStreamDependency describes a Cloud Spanner change stream explicitly
// watching one or more retcon.* tables (which blocks retcon detach --all).
type ChangeStreamDependency struct {
	StreamName string   `json:"stream_name"`
	Tables     []string `json:"tables"`
}

// TrackingColumnStreamDependency describes a Cloud Spanner change stream
// explicitly tracking a Retcon tracking column on a customer table (which
// blocks retcon detach --drop-columns for that column).
type TrackingColumnStreamDependency struct {
	Table      string `json:"table"`
	Column     string `json:"column"`
	StreamName string `json:"stream_name"`
}

// RetconStatus summarizes the current state of Retcon objects in a database.
type RetconStatus struct {
	SchemaExists                bool                             `json:"schema_exists"`
	ExistingTables              []string                         `json:"existing_tables"`
	ExistingIndexes             []string                         `json:"existing_indexes"`
	ExistingQueues              []string                         `json:"existing_queues"`
	GraphExists                 bool                             `json:"graph_exists"`
	BlockingChangeStreams       []ChangeStreamDependency         `json:"blocking_change_streams,omitempty"`
	TrackingColumnChangeStreams []TrackingColumnStreamDependency `json:"tracking_column_change_streams,omitempty"`
}

// InspectReport captures everything needed to inspect a target Spanner database
// and plan an idempotent attach or detach offline.
type InspectReport struct {
	Project          string        `json:"project"`
	Instance         string        `json:"instance"`
	Database         string        `json:"database"`
	Edition          string        `json:"edition"`
	QueuesSupported  bool          `json:"queues_supported"`
	GraphSupported   bool          `json:"graph_supported"`
	Dialect          string        `json:"dialect"`
	VersionRetention string        `json:"version_retention"`
	Schemas          []string      `json:"schemas"`
	Tables           []TableReport `json:"tables"`
	Retcon           RetconStatus  `json:"retcon"`
	Warnings         []string      `json:"warnings,omitempty"`
}

// TableByName returns the TableReport with canonical name, if present.
func (r *InspectReport) TableByName(name string) (TableReport, bool) {
	if r == nil {
		return TableReport{}, false
	}
	for _, t := range r.Tables {
		if t.Name == name {
			return t, true
		}
	}
	return TableReport{}, false
}

// Inspect inspects an existing Cloud Spanner database without modifying it.
func Inspect(ctx context.Context, project, instanceID, databaseID string) (*InspectReport, error) {
	if project == "" || instanceID == "" || databaseID == "" {
		return nil, fmt.Errorf("inspect: project, instance, and database are all required")
	}

	report := &InspectReport{
		Project:          project,
		Instance:         instanceID,
		Database:         databaseID,
		Edition:          EditionUnknown,
		VersionRetention: DefaultVersionRetention,
		Schemas:          []string{},
		Tables:           []TableReport{},
		Retcon: RetconStatus{
			ExistingTables:  []string{},
			ExistingIndexes: []string{},
			ExistingQueues:  []string{},
		},
	}

	// 1. Check instance edition via Instance Admin API (non-fatal on PermissionDenied).
	instAdmin, err := instance.NewInstanceAdminClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("inspect: create instance admin client: %w", err)
	}
	instName := fmt.Sprintf("projects/%s/instances/%s", project, instanceID)
	inst, err := instAdmin.GetInstance(ctx, &instancepb.GetInstanceRequest{Name: instName})
	_ = instAdmin.Close()
	if err != nil {
		if status.Code(err) == codes.PermissionDenied {
			report.Edition = EditionUnknown
			report.Warnings = append(report.Warnings, fmt.Sprintf("instance admin GetInstance permission denied; cannot verify edition (%v)", err))
		} else {
			return nil, fmt.Errorf("inspect: get instance %s: %w", instName, err)
		}
	} else {
		switch inst.GetEdition() {
		case instancepb.Instance_STANDARD:
			report.Edition = EditionStandard
		case instancepb.Instance_ENTERPRISE:
			report.Edition = EditionEnterprise
			report.QueuesSupported = true
			report.GraphSupported = true
		case instancepb.Instance_ENTERPRISE_PLUS:
			report.Edition = EditionEnterprisePlus
			report.QueuesSupported = true
			report.GraphSupported = true
		default:
			report.Edition = inst.GetEdition().String()
			if report.Edition == "" || report.Edition == "EDITION_UNSPECIFIED" {
				report.Edition = EditionUnknown
			}
		}
		if report.Edition == EditionStandard {
			report.Warnings = append(report.Warnings, "Spanner STANDARD edition does not support Queues or Property Graphs; ENTERPRISE or ENTERPRISE_PLUS is required")
		}
	}

	// 2. Check database dialect via Database Admin API.
	dbAdmin, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("inspect: create database admin client: %w", err)
	}
	dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instanceID, databaseID)
	dbMeta, err := dbAdmin.GetDatabase(ctx, &databasepb.GetDatabaseRequest{Name: dbName})
	_ = dbAdmin.Close()
	if err != nil {
		return nil, fmt.Errorf("inspect: get database %s: %w", dbName, err)
	}
	switch dbMeta.GetDatabaseDialect() {
	case databasepb.DatabaseDialect_POSTGRESQL:
		report.Dialect = DialectPostgreSQL
		report.Warnings = append(report.Warnings, "PostgreSQL-dialect Spanner databases are not supported")
		return report, nil
	case databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED:
		report.Dialect = DialectGoogleSQL
	default:
		report.Dialect = dbMeta.GetDatabaseDialect().String()
	}

	// 3. Query INFORMATION_SCHEMA in a single strong ReadOnlyTransaction.
	client, err := spanner.NewClient(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("inspect: open spanner client: %w", err)
	}
	defer client.Close()

	ro := client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	if err := inspectDatabaseOptions(ctx, ro, report); err != nil {
		return nil, err
	}
	if err := inspectSchemata(ctx, ro, report); err != nil {
		return nil, err
	}
	if err := inspectTablesAndColumns(ctx, ro, report); err != nil {
		return nil, err
	}
	if err := inspectForeignKeys(ctx, ro, report); err != nil {
		return nil, err
	}
	if err := inspectRetconIndexes(ctx, ro, report); err != nil {
		return nil, err
	}
	if err := inspectPropertyGraphs(ctx, ro, report); err != nil {
		return nil, err
	}
	if err := inspectChangeStreams(ctx, ro, report); err != nil {
		return nil, err
	}

	return report, nil
}

func inspectDatabaseOptions(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT OPTION_VALUE
		      FROM INFORMATION_SCHEMA.DATABASE_OPTIONS
		      WHERE OPTION_NAME = 'version_retention_period'`,
	})
	defer iter.Stop()
	row, err := iter.Next()
	if err == iterator.Done {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect database options: %w", err)
	}
	var val spanner.NullString
	if err := row.Columns(&val); err != nil {
		return fmt.Errorf("scan version_retention_period: %w", err)
	}
	if val.Valid {
		cleaned := strings.Trim(strings.TrimSpace(val.StringVal), "'\"")
		if cleaned != "" {
			report.VersionRetention = cleaned
		}
	}
	return nil
}

func inspectSchemata(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME`,
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return nil
		}
		if err != nil {
			return fmt.Errorf("inspect schemata: %w", err)
		}
		var name string
		if err := row.Columns(&name); err != nil {
			return fmt.Errorf("scan schema name: %w", err)
		}
		if name == "INFORMATION_SCHEMA" || name == "SPANNER_SYS" {
			continue
		}
		if name == store.SchemaRetcon {
			report.Retcon.SchemaExists = true
		}
		report.Schemas = append(report.Schemas, name)
	}
}

func inspectTablesAndColumns(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	tblIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, PARENT_TABLE_NAME, ON_DELETE_ACTION
		      FROM INFORMATION_SCHEMA.TABLES
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS')
		      ORDER BY TABLE_SCHEMA, TABLE_NAME`,
	})
	defer tblIter.Stop()

	customerTables := make(map[string]*TableReport)
	var customerOrder []string
	hasTrackedTablesTable := false

	for {
		row, err := tblIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("inspect tables: %w", err)
		}
		var schema, name, tableType string
		var parentRaw, onDelete spanner.NullString
		if err := row.Columns(&schema, &name, &tableType, &parentRaw, &onDelete); err != nil {
			return fmt.Errorf("scan table: %w", err)
		}
		canonical := store.CanonicalTableName(schema, name)

		if tableType == "QUEUE" {
			if canonical == store.QueueHandoff {
				report.Retcon.ExistingQueues = append(report.Retcon.ExistingQueues, canonical)
			}
			continue
		}
		if tableType != "BASE TABLE" {
			continue
		}

		if schema == store.SchemaRetcon {
			report.Retcon.ExistingTables = append(report.Retcon.ExistingTables, canonical)
			if canonical == store.TableTrackedTables {
				hasTrackedTablesTable = true
			}
			continue
		}

		tr := &TableReport{
			Name:         canonical,
			Schema:       schema,
			RawName:      name,
			PrimaryKeys:  []PKColumnInfo{},
			TrackingMode: TrackingModeNone,
		}
		if parentRaw.Valid && parentRaw.StringVal != "" {
			tr.ParentTable = store.CanonicalTableName(schema, parentRaw.StringVal)
			if onDelete.Valid {
				tr.OnDeleteAction = onDelete.StringVal
			}
		}
		customerTables[canonical] = tr
		customerOrder = append(customerOrder, canonical)
	}

	sort.Strings(report.Retcon.ExistingTables)
	sort.Strings(report.Retcon.ExistingQueues)

	// Read retcon.TrackedTables only if it exists.
	trackedMode := make(map[string]string)
	if hasTrackedTablesTable {
		tIter := ro.Query(ctx, spanner.Statement{
			SQL: `SELECT TableName, TrackingMode FROM ` + store.TableTrackedTables,
		})
		defer tIter.Stop()
		for {
			row, err := tIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return fmt.Errorf("inspect %s: %w", store.TableTrackedTables, err)
			}
			var tblName, mode string
			if err := row.Columns(&tblName, &mode); err != nil {
				return fmt.Errorf("scan %s: %w", store.TableTrackedTables, err)
			}
			trackedMode[tblName] = mode
		}
	}

	// Read columns (including IS_HIDDEN BOOL and IS_GENERATED).
	colTypeByTable := make(map[string]map[string]string)
	stepHidden := make(map[string]bool)
	commitHidden := make(map[string]bool)

	colIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, SPANNER_TYPE, IS_GENERATED, IS_HIDDEN
		      FROM INFORMATION_SCHEMA.COLUMNS
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		      ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
	})
	defer colIter.Stop()
	for {
		row, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("inspect columns: %w", err)
		}
		var schema, tblName, colName, spannerType, isGenerated string
		var isHidden spanner.NullBool
		if err := row.Columns(&schema, &tblName, &colName, &spannerType, &isGenerated, &isHidden); err != nil {
			return fmt.Errorf("scan column: %w", err)
		}
		canonical := store.CanonicalTableName(schema, tblName)
		tr, ok := customerTables[canonical]
		if !ok {
			continue
		}
		if colTypeByTable[canonical] == nil {
			colTypeByTable[canonical] = make(map[string]string)
		}
		colTypeByTable[canonical][colName] = spannerType
		if isGenerated == "NEVER" {
			switch colName {
			case store.ColRetconStepID:
				tr.HasStepIDCol = true
				stepHidden[canonical] = isHidden.Valid && isHidden.Bool
			case store.ColRetconCommitTs:
				tr.HasCommitTsCol = true
				commitHidden[canonical] = isHidden.Valid && isHidden.Bool
			}
		}
	}

	// Read primary-key columns in ordinal order.
	pkIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION
		      FROM INFORMATION_SCHEMA.INDEX_COLUMNS
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		        AND INDEX_TYPE = 'PRIMARY_KEY'
		        AND ORDINAL_POSITION IS NOT NULL
		      ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
	})
	defer pkIter.Stop()
	for {
		row, err := pkIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("inspect primary keys: %w", err)
		}
		var schema, tblName, colName string
		var ordinal int64
		if err := row.Columns(&schema, &tblName, &colName, &ordinal); err != nil {
			return fmt.Errorf("scan primary key: %w", err)
		}
		canonical := store.CanonicalTableName(schema, tblName)
		tr, ok := customerTables[canonical]
		if !ok {
			continue
		}
		st := colTypeByTable[canonical][colName]
		bt := normalizeSpannerBaseType(st)
		supported := store.IsSupportedPKType(bt)
		info := PKColumnInfo{
			Name:        colName,
			SpannerType: st,
			BaseType:    bt,
			Supported:   supported,
		}
		tr.PrimaryKeys = append(tr.PrimaryKeys, info)
		if !supported {
			tr.UnsupportedPKs = append(tr.UnsupportedPKs, info)
		}
	}

	sort.Strings(customerOrder)
	for _, canonical := range customerOrder {
		tr := customerTables[canonical]
		if mode, ok := trackedMode[canonical]; ok {
			tr.TrackingMode = mode
			tr.InTrackedTables = true
		} else if tr.HasStepIDCol {
			tr.TrackingMode = store.TrackingModeInline
		}
		if tr.HasStepIDCol && tr.HasCommitTsCol {
			tr.ColumnsHidden = stepHidden[canonical] && commitHidden[canonical]
		} else if tr.HasStepIDCol {
			tr.ColumnsHidden = stepHidden[canonical]
		} else if tr.HasCommitTsCol {
			tr.ColumnsHidden = commitHidden[canonical]
		}
		report.Tables = append(report.Tables, *tr)
	}
	return nil
}

func inspectForeignKeys(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	if len(report.Tables) == 0 {
		return nil
	}
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT
		        rc.CONSTRAINT_SCHEMA, rc.CONSTRAINT_NAME, rc.DELETE_RULE,
		        kcu.TABLE_SCHEMA AS child_schema, kcu.TABLE_NAME AS child_table,
		        kcu.COLUMN_NAME AS child_column, kcu.ORDINAL_POSITION,
		        pkcu.TABLE_SCHEMA AS parent_schema, pkcu.TABLE_NAME AS parent_table,
		        pkcu.COLUMN_NAME AS parent_column
		      FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
		      JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
		        ON rc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
		       AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
		      JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE pkcu
		        ON rc.UNIQUE_CONSTRAINT_SCHEMA = pkcu.CONSTRAINT_SCHEMA
		       AND rc.UNIQUE_CONSTRAINT_NAME = pkcu.CONSTRAINT_NAME
		       AND kcu.POSITION_IN_UNIQUE_CONSTRAINT = pkcu.ORDINAL_POSITION
		      WHERE kcu.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		        AND pkcu.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		      ORDER BY rc.CONSTRAINT_SCHEMA, rc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`,
	})
	defer iter.Stop()

	type fkKey struct{ schema, name string }
	type fkAccum struct {
		name, rule, child, parent string
		childCols, parentCols     []string
	}
	byKey := make(map[fkKey]*fkAccum)
	var order []fkKey

	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("inspect foreign keys: %w", err)
		}
		var (
			cSchema, cName         string
			deleteRule             spanner.NullString
			childSchema, childTbl  string
			childCol               string
			ordinal                int64
			parentSchema, parenTbl string
			parentCol              string
		)
		if err := row.Columns(
			&cSchema, &cName, &deleteRule,
			&childSchema, &childTbl, &childCol, &ordinal,
			&parentSchema, &parenTbl, &parentCol,
		); err != nil {
			return fmt.Errorf("scan foreign key: %w", err)
		}
		k := fkKey{schema: cSchema, name: cName}
		acc, ok := byKey[k]
		if !ok {
			rule := "NO ACTION"
			if deleteRule.Valid && deleteRule.StringVal != "" {
				rule = deleteRule.StringVal
			}
			acc = &fkAccum{
				name:   cName,
				rule:   rule,
				child:  store.CanonicalTableName(childSchema, childTbl),
				parent: store.CanonicalTableName(parentSchema, parenTbl),
			}
			byKey[k] = acc
			order = append(order, k)
		}
		acc.childCols = append(acc.childCols, childCol)
		acc.parentCols = append(acc.parentCols, parentCol)
	}

	idxByName := make(map[string]int, len(report.Tables))
	for i, t := range report.Tables {
		idxByName[t.Name] = i
	}
	for _, k := range order {
		acc := byKey[k]
		if idx, ok := idxByName[acc.child]; ok {
			report.Tables[idx].ForeignKeys = append(report.Tables[idx].ForeignKeys, store.ForeignKey{
				ConstraintName:    acc.name,
				Columns:           acc.childCols,
				ReferencedTable:   acc.parent,
				ReferencedColumns: acc.parentCols,
				DeleteRule:        acc.rule,
			})
		}
	}
	return nil
}

func inspectRetconIndexes(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	if !report.Retcon.SchemaExists {
		return nil
	}
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, INDEX_NAME
		      FROM INFORMATION_SCHEMA.INDEXES
		      WHERE TABLE_SCHEMA = 'retcon'
		        AND INDEX_TYPE != 'PRIMARY_KEY'
		      ORDER BY INDEX_NAME`,
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			sort.Strings(report.Retcon.ExistingIndexes)
			return nil
		}
		if err != nil {
			return fmt.Errorf("inspect retcon indexes: %w", err)
		}
		var schema, idxName string
		if err := row.Columns(&schema, &idxName); err != nil {
			return fmt.Errorf("scan retcon index: %w", err)
		}
		canonical := store.CanonicalTableName(schema, idxName)
		report.Retcon.ExistingIndexes = append(report.Retcon.ExistingIndexes, canonical)
	}
}

func inspectPropertyGraphs(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	iter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT PROPERTY_GRAPH_SCHEMA, PROPERTY_GRAPH_NAME
		      FROM INFORMATION_SCHEMA.PROPERTY_GRAPHS
		      WHERE PROPERTY_GRAPH_SCHEMA = 'retcon'`,
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return nil
		}
		if err != nil {
			return fmt.Errorf("inspect property graphs: %w", err)
		}
		var schema, name string
		if err := row.Columns(&schema, &name); err != nil {
			return fmt.Errorf("scan property graph: %w", err)
		}
		if store.CanonicalTableName(schema, name) == store.GraphRetcon {
			report.Retcon.GraphExists = true
		}
	}
}

func inspectChangeStreams(ctx context.Context, ro *spanner.ReadOnlyTransaction, report *InspectReport) error {
	// Discover ALL change streams explicitly watching any retcon.* table regardless of stream name.
	// Note: FOR ALL streams do not appear in CHANGE_STREAM_TABLES and do not block DROP TABLE.
	retconIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT CHANGE_STREAM_NAME, TABLE_SCHEMA, TABLE_NAME
		      FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES
		      WHERE TABLE_SCHEMA = 'retcon'
		      ORDER BY CHANGE_STREAM_NAME, TABLE_NAME`,
	})
	byStream := make(map[string]map[string]bool)
	for {
		row, err := retconIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			retconIter.Stop()
			return fmt.Errorf("inspect change stream tables: %w", err)
		}
		var streamName, schema, tableName string
		if cErr := row.Columns(&streamName, &schema, &tableName); cErr != nil {
			retconIter.Stop()
			return fmt.Errorf("scan change stream table: %w", cErr)
		}
		canonical := store.CanonicalTableName(schema, tableName)
		if byStream[streamName] == nil {
			byStream[streamName] = make(map[string]bool)
		}
		byStream[streamName][canonical] = true
	}
	retconIter.Stop()

	if len(byStream) > 0 {
		streamNames := make([]string, 0, len(byStream))
		for s := range byStream {
			streamNames = append(streamNames, s)
		}
		sort.Strings(streamNames)
		for _, s := range streamNames {
			tables := make([]string, 0, len(byStream[s]))
			for tbl := range byStream[s] {
				tables = append(tables, tbl)
			}
			sort.Strings(tables)
			report.Retcon.BlockingChangeStreams = append(report.Retcon.BlockingChangeStreams, ChangeStreamDependency{
				StreamName: s,
				Tables:     tables,
			})
		}
	}

	// Discover change streams explicitly tracking Retcon tracking columns on customer tables.
	// Whole-table FOR <Table> streams do not appear here and do not block DROP COLUMN.
	colIter := ro.Query(ctx, spanner.Statement{
		SQL: `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, CHANGE_STREAM_NAME
		      FROM INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS
		      WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')
		        AND COLUMN_NAME IN ('RetconStepId', 'RetconCommitTs')
		      ORDER BY TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, CHANGE_STREAM_NAME`,
	})
	defer colIter.Stop()
	seenColDep := make(map[TrackingColumnStreamDependency]bool)
	for {
		row, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("inspect change stream columns: %w", err)
		}
		var schema, tableName, colName, streamName string
		if cErr := row.Columns(&schema, &tableName, &colName, &streamName); cErr != nil {
			return fmt.Errorf("scan change stream column: %w", cErr)
		}
		dep := TrackingColumnStreamDependency{
			Table:      store.CanonicalTableName(schema, tableName),
			Column:     colName,
			StreamName: streamName,
		}
		if !seenColDep[dep] {
			seenColDep[dep] = true
			report.Retcon.TrackingColumnChangeStreams = append(report.Retcon.TrackingColumnChangeStreams, dep)
		}
	}
	sort.Slice(report.Retcon.TrackingColumnChangeStreams, func(i, j int) bool {
		a, b := report.Retcon.TrackingColumnChangeStreams[i], report.Retcon.TrackingColumnChangeStreams[j]
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		if a.Column != b.Column {
			return a.Column < b.Column
		}
		return a.StreamName < b.StreamName
	})
	return nil
}

func normalizeSpannerBaseType(spannerType string) string {
	t := strings.TrimSpace(strings.ToUpper(spannerType))
	if idx := strings.IndexAny(t, "(< "); idx != -1 {
		t = t[:idx]
	}
	return t
}
