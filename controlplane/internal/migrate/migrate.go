// Package migrate loads Retcon Spanner DDL migrations and creates/drops databases.
package migrate

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
)

// CoreSchemaSQL is the embedded copy of schema/migrations/0001_retcon_core.sql
// so standalone binaries (such as cmd/retcon inside containers) do not depend
// on the repository filesystem at runtime.
//
//go:embed core_schema.sql
var CoreSchemaSQL string

// EmbeddedCoreStatements returns the ordered DDL statements from CoreSchemaSQL
// with ${DATABASE} replaced by databaseID.
func EmbeddedCoreStatements(databaseID string) []string {
	return SplitStatements(CoreSchemaSQL, databaseID)
}

// DefaultMigrationsDir returns the repository's schema/migrations directory.
func DefaultMigrationsDir() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("migrate: unable to determine caller path")
	}
	dir := filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", "schema", "migrations"))
	info, err := os.Stat(dir)
	if err != nil {
		return "", fmt.Errorf("migrate: default migrations dir %s: %w", dir, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("migrate: %s is not a directory", dir)
	}
	return dir, nil
}

// SplitStatements strips -- line comments (outside quoted literals), splits on
// top-level semicolons, substitutes ${DATABASE} with databaseID, and drops
// empty statements.
func SplitStatements(sqlText, databaseID string) []string {
	var stmts []string
	var cur strings.Builder

	inSingle := false
	inDouble := false
	inBacktick := false
	inLineComment := false

	n := len(sqlText)
	for i := 0; i < n; i++ {
		ch := sqlText[i]

		if inLineComment {
			if ch == '\n' {
				inLineComment = false
				cur.WriteByte('\n')
			}
			continue
		}

		if inSingle {
			cur.WriteByte(ch)
			if ch == '\\' && i+1 < n {
				i++
				cur.WriteByte(sqlText[i])
				continue
			}
			if ch == '\'' {
				if i+1 < n && sqlText[i+1] == '\'' {
					i++
					cur.WriteByte(sqlText[i])
				} else {
					inSingle = false
				}
			}
			continue
		}

		if inDouble {
			cur.WriteByte(ch)
			if ch == '\\' && i+1 < n {
				i++
				cur.WriteByte(sqlText[i])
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

		// Outside any quote or comment.
		if ch == '-' && i+1 < n && sqlText[i+1] == '-' {
			inLineComment = true
			i++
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
		case ';':
			stmt := strings.TrimSpace(cur.String())
			if stmt != "" {
				stmt = strings.ReplaceAll(stmt, "${DATABASE}", databaseID)
				stmts = append(stmts, stmt)
			}
			cur.Reset()
		default:
			cur.WriteByte(ch)
		}
	}

	if tail := strings.TrimSpace(cur.String()); tail != "" {
		tail = strings.ReplaceAll(tail, "${DATABASE}", databaseID)
		stmts = append(stmts, tail)
	}
	return stmts
}

// LoadMigrations reads all *.sql files in dir in lexical order and returns the
// ordered DDL statements with ${DATABASE} replaced by databaseID.
func LoadMigrations(dir, databaseID string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read migrations dir %s: %w", dir, err)
	}

	var files []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("no .sql migration files found in %s", dir)
	}

	var all []string
	for _, name := range files {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", path, err)
		}
		all = append(all, SplitStatements(string(data), databaseID)...)
	}
	return all, nil
}

// LoadDDLPaths reads DDL statements from each path in order, substituting
// ${DATABASE} with databaseID. Each path may be either a single file or a
// directory (loaded via LoadMigrations in lexical *.sql order).
func LoadDDLPaths(paths []string, databaseID string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	var all []string
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			return nil, fmt.Errorf("stat ddl path %s: %w", p, err)
		}
		if info.IsDir() {
			stmts, err := LoadMigrations(p, databaseID)
			if err != nil {
				return nil, err
			}
			all = append(all, stmts...)
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("read ddl file %s: %w", p, err)
		}
		all = append(all, SplitStatements(string(data), databaseID)...)
	}
	return all, nil
}

// CreateDatabase creates a Cloud Spanner database and applies all DDL migrations
// from migrationsDir (or DefaultMigrationsDir if empty) in a single operation.
func CreateDatabase(ctx context.Context, project, instance, databaseID, migrationsDir string) error {
	return CreateDatabaseWithExtraDDL(ctx, project, instance, databaseID, migrationsDir, nil)
}

// CreateDatabaseWithExtraDDL creates a Cloud Spanner database and applies all DDL
// migrations from migrationsDir (or DefaultMigrationsDir if empty) followed by any
// extraPaths (files or directories, in order) in a single CreateDatabase operation.
func CreateDatabaseWithExtraDDL(ctx context.Context, project, instance, databaseID, migrationsDir string, extraPaths []string) error {
	if project == "" || instance == "" || databaseID == "" {
		return fmt.Errorf("create database: project, instance, and databaseID are all required")
	}
	if len(databaseID) < 2 || len(databaseID) > 30 {
		return fmt.Errorf("create database: database ID %q must be 2 to 30 characters", databaseID)
	}
	if migrationsDir == "" {
		var err error
		migrationsDir, err = DefaultMigrationsDir()
		if err != nil {
			return err
		}
	}

	stmts, err := LoadMigrations(migrationsDir, databaseID)
	if err != nil {
		return err
	}
	if len(extraPaths) > 0 {
		extra, err := LoadDDLPaths(extraPaths, databaseID)
		if err != nil {
			return err
		}
		stmts = append(stmts, extra...)
	}

	return CreateDatabaseRaw(ctx, project, instance, databaseID, stmts)
}

// CreateDatabaseRaw creates a Cloud Spanner database and applies the given DDL
// statements in a single CreateDatabase operation.
func CreateDatabaseRaw(ctx context.Context, project, instance, databaseID string, stmts []string) error {
	if project == "" || instance == "" || databaseID == "" {
		return fmt.Errorf("create database: project, instance, and databaseID are all required")
	}
	if len(databaseID) < 2 || len(databaseID) > 30 {
		return fmt.Errorf("create database: database ID %q must be 2 to 30 characters", databaseID)
	}

	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("create database admin client: %w", err)
	}
	defer adminClient.Close()

	parent := fmt.Sprintf("projects/%s/instances/%s", project, instance)
	op, err := adminClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          parent,
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", databaseID),
		ExtraStatements: stmts,
	})
	if err != nil {
		return fmt.Errorf("start CreateDatabase %s/%s: %w", parent, databaseID, err)
	}
	if _, err := op.Wait(ctx); err != nil {
		return fmt.Errorf("wait CreateDatabase %s/%s: %w", parent, databaseID, err)
	}
	return nil
}

// UpdateDatabaseDDL applies DDL statements to an existing Cloud Spanner database
// in a single UpdateDatabaseDdl operation and waits for completion.
func UpdateDatabaseDDL(ctx context.Context, project, instance, databaseID string, stmts []string) error {
	if project == "" || instance == "" || databaseID == "" {
		return fmt.Errorf("update database ddl: project, instance, and databaseID are all required")
	}
	if len(stmts) == 0 {
		return nil
	}

	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("create database admin client: %w", err)
	}
	defer adminClient.Close()

	dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, databaseID)
	op, err := adminClient.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database:   dbName,
		Statements: stmts,
	})
	if err != nil {
		return fmt.Errorf("start UpdateDatabaseDdl %s: %w", dbName, err)
	}
	if err := op.Wait(ctx); err != nil {
		return fmt.Errorf("wait UpdateDatabaseDdl %s: %w", dbName, err)
	}
	return nil
}

// DropDatabase deletes a Cloud Spanner database.
func DropDatabase(ctx context.Context, project, instance, databaseID string) error {
	if project == "" || instance == "" || databaseID == "" {
		return fmt.Errorf("drop database: project, instance, and databaseID are all required")
	}

	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("create database admin client: %w", err)
	}
	defer adminClient.Close()

	dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, databaseID)
	if err := adminClient.DropDatabase(ctx, &databasepb.DropDatabaseRequest{
		Database: dbName,
	}); err != nil {
		return fmt.Errorf("drop database %s: %w", dbName, err)
	}
	return nil
}
