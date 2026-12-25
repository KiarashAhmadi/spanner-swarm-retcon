package migrate

import (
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
		t.Fatalf("expected >= 20 DDL statements across core + support swarm migrations, got %d", len(stmts))
	}

	var hasAlter, hasRetconGraph, hasSupportGraph, hasChangeStream, hasHandoffQueue, hasActionQueue bool
	for _, s := range stmts {
		if strings.Contains(s, "${DATABASE}") {
			t.Fatalf("statement still contains ${DATABASE}: %q", s)
		}
		switch {
		case strings.Contains(s, "ALTER DATABASE `rt_sample`"):
			hasAlter = true
		case strings.Contains(s, "CREATE PROPERTY GRAPH RetconGraph"):
			hasRetconGraph = true
		case strings.Contains(s, "CREATE PROPERTY GRAPH SupportGraph"):
			hasSupportGraph = true
		case strings.Contains(s, "CREATE CHANGE STREAM RetconChanges"):
			hasChangeStream = true
		case strings.Contains(s, "CREATE QUEUE HandoffQueue"):
			hasHandoffQueue = true
		case strings.Contains(s, "CREATE QUEUE ActionQueue"):
			hasActionQueue = true
		}
	}

	if !hasAlter || !hasRetconGraph || !hasSupportGraph || !hasChangeStream || !hasHandoffQueue || !hasActionQueue {
		t.Fatalf("missing expected DDL objects: alter=%v retconGraph=%v supportGraph=%v changeStream=%v handoffQ=%v actionQ=%v",
			hasAlter, hasRetconGraph, hasSupportGraph, hasChangeStream, hasHandoffQueue, hasActionQueue)
	}
}
