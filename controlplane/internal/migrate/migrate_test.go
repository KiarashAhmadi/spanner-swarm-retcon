package migrate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSplitStatements(t *testing.T) {
	input := `
-- leading comment with ; semicolon inside
ALTER DATABASE ` + "`${DATABASE}`" + ` SET OPTIONS (version_retention_period = '7d'); -- inline comment

CREATE TABLE Foo (
  Id STRING(36) NOT NULL, -- column comment; ignored
  Note STRING(MAX) DEFAULT ('a;b -- not a comment')
) PRIMARY KEY (Id);
-- trailing comment only
`
	stmts := SplitStatements(input, "rt_test_db")
	if len(stmts) != 2 {
		t.Fatalf("got %d statements, want 2: %#v", len(stmts), stmts)
	}
	if !strings.Contains(stmts[0], "`rt_test_db`") {
		t.Fatalf("expected ${DATABASE} substitution in %q", stmts[0])
	}
	if strings.Contains(stmts[0], "${DATABASE}") {
		t.Fatalf("unsubstituted placeholder left in %q", stmts[0])
	}
	if !strings.Contains(stmts[1], `'a;b -- not a comment'`) {
		t.Fatalf("string literal corrupted in %q", stmts[1])
	}
}

func TestLoadDefaultMigrations(t *testing.T) {
	dir, err := DefaultMigrationsDir()
	if err != nil {
		t.Fatalf("DefaultMigrationsDir: %v", err)
	}
	stmts, err := LoadMigrations(dir, "rt_sample")
	if err != nil {
		t.Fatalf("LoadMigrations: %v", err)
	}
	if len(stmts) < 20 {
		t.Fatalf("expected >= 20 DDL statements in core schema migrations, got %d", len(stmts))
	}

	var (
		hasAlter         bool
		hasSchema        bool
		hasRetconGraph   bool
		hasTracked       bool
		hasRowHeads      bool
		hasTablePolicies bool
		hasDriftRules    bool
		hasAlerts        bool
		hasGuardRules    bool
		hasGuardTriggers bool
		hasPendingTurns  bool
		hasNamedQueries  bool
		hasChangeStream  bool
		hasHandoffQueue  bool
	)
	for _, s := range stmts {
		if strings.Contains(s, "${DATABASE}") {
			t.Fatalf("statement still contains ${DATABASE}: %q", s)
		}
		for _, retired := range []string{"retcon_ActionQueue", "retcon.Actions", "retcon.EscrowPolicies"} {
			if strings.Contains(s, retired) {
				t.Fatalf("core schema/migrations must not reference retired %s: %q", retired, s)
			}
		}
		if strings.Contains(s, "CREATE TABLE ") && !strings.Contains(s, "CREATE TABLE retcon.") {
			t.Fatalf("core schema/migrations must not create tables outside retcon schema: %q", s)
		}
		if strings.Contains(s, "CREATE PROPERTY GRAPH ") && !strings.Contains(s, "CREATE PROPERTY GRAPH retcon.RetconGraph") {
			t.Fatalf("core schema/migrations must not create extra property graphs: %q", s)
		}
		switch {
		case strings.Contains(s, "ALTER DATABASE `rt_sample`"):
			hasAlter = true
		case strings.Contains(s, "CREATE SCHEMA") && strings.Contains(s, "retcon"):
			hasSchema = true
		case strings.Contains(s, "CREATE PROPERTY GRAPH retcon.RetconGraph"):
			hasRetconGraph = true
		case strings.Contains(s, "CREATE TABLE retcon.TrackedTables"):
			hasTracked = true
		case strings.Contains(s, "CREATE TABLE retcon.RowHeads"):
			hasRowHeads = true
		case strings.Contains(s, "CREATE TABLE retcon.TablePolicies"):
			hasTablePolicies = true
		case strings.Contains(s, "CREATE TABLE retcon.DriftRules"):
			hasDriftRules = true
		case strings.Contains(s, "CREATE TABLE retcon.Alerts"):
			hasAlerts = true
		case strings.Contains(s, "CREATE TABLE retcon.GuardRules"):
			hasGuardRules = true
		case strings.Contains(s, "CREATE TABLE retcon.GuardTriggers"):
			hasGuardTriggers = true
		case strings.Contains(s, "CREATE TABLE retcon.PendingTurns"):
			hasPendingTurns = true
		case strings.Contains(s, "CREATE TABLE retcon.NamedQueries"):
			hasNamedQueries = true
		case strings.Contains(s, "CREATE CHANGE STREAM RetconChanges"):
			if strings.Contains(s, "PendingTurns") {
				t.Fatalf("RetconChanges must not watch retcon.PendingTurns: %q", s)
			}
			if strings.Contains(s, "NamedQueries") {
				t.Fatalf("RetconChanges must not watch retcon.NamedQueries: %q", s)
			}
			hasChangeStream = true
		case strings.Contains(s, "CREATE QUEUE retcon_HandoffQueue"):
			hasHandoffQueue = true
		}
	}

	if !hasAlter || !hasSchema || !hasRetconGraph || !hasTracked || !hasRowHeads ||
		!hasTablePolicies || !hasDriftRules || !hasAlerts || !hasGuardRules || !hasGuardTriggers ||
		!hasPendingTurns || !hasNamedQueries || !hasChangeStream || !hasHandoffQueue {
		t.Fatalf("missing expected core DDL objects: alter=%v schema=%v retconGraph=%v tracked=%v rowHeads=%v policies=%v driftRules=%v alerts=%v guardRules=%v guardTriggers=%v pendingTurns=%v namedQueries=%v changeStream=%v handoffQ=%v",
			hasAlter, hasSchema, hasRetconGraph, hasTracked, hasRowHeads,
			hasTablePolicies, hasDriftRules, hasAlerts, hasGuardRules, hasGuardTriggers,
			hasPendingTurns, hasNamedQueries, hasChangeStream, hasHandoffQueue)
	}
}

func TestLoadDDLPaths(t *testing.T) {
	tmp := t.TempDir()
	singleFile := filepath.Join(tmp, "extra.sql")
	if err := os.WriteFile(singleFile, []byte("ALTER DATABASE `${DATABASE}` SET OPTIONS (version_retention_period = '7d');\nCREATE TABLE One (Id STRING(36)) PRIMARY KEY (Id);\n"), 0o600); err != nil {
		t.Fatalf("write singleFile: %v", err)
	}

	subDir := filepath.Join(tmp, "dir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatalf("mkdir subDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "02_second.sql"), []byte("CREATE TABLE Three (Id STRING(36)) PRIMARY KEY (Id);"), 0o600); err != nil {
		t.Fatalf("write 02_second.sql: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "01_first.sql"), []byte("CREATE TABLE Two (Id STRING(36)) PRIMARY KEY (Id);"), 0o600); err != nil {
		t.Fatalf("write 01_first.sql: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "README.txt"), []byte("ignored"), 0o600); err != nil {
		t.Fatalf("write README.txt: %v", err)
	}

	stmts, err := LoadDDLPaths([]string{singleFile, subDir}, "rt_extra")
	if err != nil {
		t.Fatalf("LoadDDLPaths: %v", err)
	}
	if len(stmts) != 4 {
		t.Fatalf("got %d statements, want 4: %#v", len(stmts), stmts)
	}
	if !strings.Contains(stmts[0], "`rt_extra`") {
		t.Fatalf("expected ${DATABASE} substitution in %q", stmts[0])
	}
	if !strings.Contains(stmts[1], "TABLE One") || !strings.Contains(stmts[2], "TABLE Two") || !strings.Contains(stmts[3], "TABLE Three") {
		t.Fatalf("unexpected statement order: %#v", stmts)
	}

	empty, err := LoadDDLPaths(nil, "rt_extra")
	if err != nil || len(empty) != 0 {
		t.Fatalf("LoadDDLPaths(nil) = (%v, %v), want empty, nil", empty, err)
	}

	if _, err := LoadDDLPaths([]string{filepath.Join(tmp, "missing.sql")}, "rt_extra"); err == nil {
		t.Fatal("expected error for missing path")
	}
}

func TestEmbeddedCoreSchemaMatchesMigration(t *testing.T) {
	dir, err := DefaultMigrationsDir()
	if err != nil {
		t.Fatalf("DefaultMigrationsDir: %v", err)
	}
	diskBytes, err := os.ReadFile(filepath.Join(dir, "0001_retcon_core.sql"))
	if err != nil {
		t.Fatalf("read 0001_retcon_core.sql: %v", err)
	}
	if CoreSchemaSQL != string(diskBytes) {
		t.Fatal("migrate.CoreSchemaSQL diverged from schema/migrations/0001_retcon_core.sql; run `cp schema/migrations/0001_retcon_core.sql controlplane/internal/migrate/core_schema.sql`")
	}

	embeddedStmts := EmbeddedCoreStatements("rt_embed")
	diskStmts, err := LoadMigrations(dir, "rt_embed")
	if err != nil {
		t.Fatalf("LoadMigrations: %v", err)
	}
	if len(embeddedStmts) != len(diskStmts) {
		t.Fatalf("EmbeddedCoreStatements len = %d, want %d", len(embeddedStmts), len(diskStmts))
	}
	for i := range diskStmts {
		if embeddedStmts[i] != diskStmts[i] {
			t.Fatalf("statement %d mismatch:\ngot:  %q\nwant: %q", i, embeddedStmts[i], diskStmts[i])
		}
	}
}
