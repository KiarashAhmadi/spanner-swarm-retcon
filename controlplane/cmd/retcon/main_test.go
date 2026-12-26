package main

import (
	"bytes"
	"reflect"
	"testing"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestParseArgsAndEnvDefaults(t *testing.T) {
	baseEnv := envMap(map[string]string{
		"RETCON_SPANNER_PROJECT":  "proj-env",
		"RETCON_SPANNER_INSTANCE": "inst-env",
		"RETCON_DATABASE":         "db-env",
	})

	// inspect with env defaults and --json.
	cfg, err := parseArgs([]string{"inspect", "--json"}, baseEnv)
	if err != nil {
		t.Fatalf("parseArgs inspect: %v", err)
	}
	if cfg.subcmd != "inspect" || cfg.project != "proj-env" || cfg.instance != "inst-env" || cfg.database != "db-env" || !cfg.jsonOutput {
		t.Fatalf("unexpected inspect cfg: %+v", cfg)
	}

	// attach defaults to dry-run and parses comma-separated + repeatable --tables.
	cfg, err = parseArgs([]string{"attach", "--database=db-flag", "--tables=A, ext.B", "--tables", "C", "--mode=sidecar"}, baseEnv)
	if err != nil {
		t.Fatalf("parseArgs attach: %v", err)
	}
	if cfg.database != "db-flag" || !cfg.dryRun || cfg.apply || cfg.attachOpts.Mode != "sidecar" {
		t.Fatalf("unexpected attach cfg: %+v", cfg)
	}
	if !reflect.DeepEqual(cfg.attachOpts.Tables, []string{"A", "ext.B", "C"}) {
		t.Fatalf("attach tables = %v, want [A ext.B C]", cfg.attachOpts.Tables)
	}

	// attach --apply clears default dry-run.
	cfg, err = parseArgs([]string{"attach", "--all-tables", "--apply"}, baseEnv)
	if err != nil {
		t.Fatalf("parseArgs attach --apply: %v", err)
	}
	if !cfg.apply || cfg.dryRun || !cfg.attachOpts.AllTables {
		t.Fatalf("unexpected attach --apply cfg: %+v", cfg)
	}

	// Explicit mutual exclusion of --dry-run and --apply.
	if _, err := parseArgs([]string{"attach", "--all-tables", "--dry-run=true", "--apply=true"}, baseEnv); err == nil {
		t.Fatal("expected error when both --dry-run=true and --apply=true are passed")
	}
	if _, err := parseArgs([]string{"detach", "--all", "--dry-run=true", "--apply=true"}, baseEnv); err == nil {
		t.Fatal("expected error for detach when both --dry-run=true and --apply=true are passed")
	}

	// detach --all --drop-columns --force.
	cfg, err = parseArgs([]string{"detach", "--all", "--drop-columns", "--force"}, baseEnv)
	if err != nil {
		t.Fatalf("parseArgs detach: %v", err)
	}
	if !cfg.detachOpts.All || !cfg.detachOpts.DropColumns || !cfg.detachOpts.Force || !cfg.dryRun || cfg.apply {
		t.Fatalf("unexpected detach cfg: %+v", cfg)
	}

	// Missing env vars and invalid subcommands return errors (and exit 2 from run).
	emptyEnv := envMap(nil)
	for _, args := range [][]string{
		nil,
		{"bogus"},
		{"inspect"},
		{"inspect", "--project=p", "--instance=i"},
		{"attach", "--unknown"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, emptyEnv, &stdout, &stderr); code != 2 {
			t.Errorf("run(%v) exit code = %d, want 2 (stderr=%q)", args, code, stderr.String())
		}
	}
}
