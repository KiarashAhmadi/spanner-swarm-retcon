package testdb

import (
	"strings"
	"testing"
)

func TestLoadConfigMissingEnv(t *testing.T) {
	t.Setenv("RETCON_SPANNER_PROJECT", "")
	t.Setenv("RETCON_SPANNER_INSTANCE", "")
	t.Setenv("RETCON_TEST_DATABASE", "")

	_, err := LoadConfig()
	if err == nil {
		t.Fatal("expected error when env vars are missing")
	}
	for _, key := range []string{"RETCON_SPANNER_PROJECT", "RETCON_SPANNER_INSTANCE", "RETCON_TEST_DATABASE"} {
		if !strings.Contains(err.Error(), key) {
			t.Fatalf("error %q should mention %s", err.Error(), key)
		}
	}
}

func TestLoadConfigAndDatabasePath(t *testing.T) {
	t.Setenv("RETCON_SPANNER_PROJECT", "proj-a")
	t.Setenv("RETCON_SPANNER_INSTANCE", "inst-b")
	t.Setenv("RETCON_TEST_DATABASE", "rt_db")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig unexpected error: %v", err)
	}
	got := DatabasePath(cfg)
	want := "projects/proj-a/instances/inst-b/databases/rt_db"
	if got != want {
		t.Fatalf("DatabasePath = %q, want %q", got, want)
	}
}
