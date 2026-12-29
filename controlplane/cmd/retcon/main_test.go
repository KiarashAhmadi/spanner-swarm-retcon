package main

import (
	"bytes"
	"io"
	"reflect"
	"strings"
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

func TestUpgradeArgsAndSubcommandDispatch(t *testing.T) {
	baseEnv := envMap(map[string]string{
		"RETCON_SPANNER_PROJECT":  "proj-env",
		"RETCON_SPANNER_INSTANCE": "inst-env",
		"RETCON_DATABASE":         "db-env",
	})

	// Default dry-run.
	cfg, err := parseUpgradeArgs(nil, baseEnv)
	if err != nil {
		t.Fatalf("parseUpgradeArgs default: %v", err)
	}
	if !cfg.dryRun || cfg.apply || cfg.project != "proj-env" || cfg.instance != "inst-env" || cfg.database != "db-env" {
		t.Fatalf("unexpected default upgrade cfg: %+v", cfg)
	}

	// Explicit --apply clears dry-run.
	cfg, err = parseUpgradeArgs([]string{"--database=other-db", "--apply"}, baseEnv)
	if err != nil {
		t.Fatalf("parseUpgradeArgs --apply: %v", err)
	}
	if !cfg.apply || cfg.dryRun || cfg.database != "other-db" {
		t.Fatalf("unexpected --apply upgrade cfg: %+v", cfg)
	}

	// Mutual exclusion of --dry-run=true and --apply=true.
	if _, err := parseUpgradeArgs([]string{"--dry-run=true", "--apply=true"}, baseEnv); err == nil {
		t.Fatal("expected error when both --dry-run=true and --apply=true are passed")
	}

	// Missing env vars exits 2 via dispatch.
	var stdout, stderr bytes.Buffer
	if code := run([]string{"upgrade"}, envMap(nil), &stdout, &stderr); code != 2 {
		t.Fatalf("run(upgrade) without env = %d, want 2 (stderr=%q)", code, stderr.String())
	}

	// Help lists all registered subcommands including upgrade.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"--help"}, baseEnv, &stdout, &stderr); code != 0 {
		t.Fatalf("run(--help) = %d, want 0", code)
	}
	for _, cmd := range []string{"inspect", "attach", "detach", "upgrade", "retire-actions"} {
		if !strings.Contains(stdout.String(), cmd) {
			t.Errorf("help output missing subcommand %q:\n%s", cmd, stdout.String())
		}
	}

	// Dispatch table invokes custom registered subcommands cleanly.
	var gotArgs []string
	registerSubcommand("test-hook", "Temporary dispatch test hook.", func(args []string, getenv func(string) string, out, errW io.Writer) int {
		gotArgs = append([]string(nil), args...)
		_, _ = io.WriteString(out, "hook-ok")
		return 0
	})
	defer delete(subcommandRegistry, "test-hook")

	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"test-hook", "--flag=1"}, baseEnv, &stdout, &stderr); code != 0 {
		t.Fatalf("run(test-hook) = %d, want 0 (stderr=%q)", code, stderr.String())
	}
	if stdout.String() != "hook-ok" || !reflect.DeepEqual(gotArgs, []string{"--flag=1"}) {
		t.Fatalf("test-hook got out=%q args=%v", stdout.String(), gotArgs)
	}
}

func TestRetireActionsArgsAndDispatch(t *testing.T) {
	baseEnv := envMap(map[string]string{
		"RETCON_SPANNER_PROJECT":  "proj-env",
		"RETCON_SPANNER_INSTANCE": "inst-env",
		"RETCON_DATABASE":         "db-env",
	})

	// Default dry-run.
	cfg, err := parseRetireActionsArgs(nil, baseEnv)
	if err != nil {
		t.Fatalf("parseRetireActionsArgs default: %v", err)
	}
	if !cfg.dryRun || cfg.apply || cfg.ackFile != "" || cfg.project != "proj-env" || cfg.instance != "inst-env" || cfg.database != "db-env" {
		t.Fatalf("unexpected default retire-actions cfg: %+v", cfg)
	}

	// Explicit --apply and --ack-file.
	cfg, err = parseRetireActionsArgs([]string{"--database=other-db", "--apply", "--ack-file=/tmp/ack.json"}, baseEnv)
	if err != nil {
		t.Fatalf("parseRetireActionsArgs --apply: %v", err)
	}
	if !cfg.apply || cfg.dryRun || cfg.database != "other-db" || cfg.ackFile != "/tmp/ack.json" {
		t.Fatalf("unexpected --apply retire-actions cfg: %+v", cfg)
	}

	// Mutual exclusion of --dry-run=true and --apply=true.
	if _, err := parseRetireActionsArgs([]string{"--dry-run=true", "--apply=true"}, baseEnv); err == nil {
		t.Fatal("expected error when both --dry-run=true and --apply=true are passed")
	}

	// Unexpected positional arg rejected.
	if _, err := parseRetireActionsArgs([]string{"extra"}, baseEnv); err == nil {
		t.Fatal("expected error for unexpected positional argument")
	}

	// Missing env vars exits 2 via dispatch.
	var stdout, stderr bytes.Buffer
	if code := run([]string{"retire-actions"}, envMap(nil), &stdout, &stderr); code != 2 {
		t.Fatalf("run(retire-actions) without env = %d, want 2 (stderr=%q)", code, stderr.String())
	}

	// Unreadable --ack-file exits 1 before contacting Spanner.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"retire-actions", "--ack-file=/nonexistent/retcon-ack.json"}, baseEnv, &stdout, &stderr); code != 1 {
		t.Fatalf("run(retire-actions) bad ack-file = %d, want 1 (stderr=%q)", code, stderr.String())
	}
}

func TestParseArgs_RejectsObsoleteStreamFlag(t *testing.T) {
	baseEnv := envMap(map[string]string{
		"RETCON_SPANNER_PROJECT":  "proj-env",
		"RETCON_SPANNER_INSTANCE": "inst-env",
		"RETCON_DATABASE":         "db-env",
	})
	want := `--stream is no longer supported; the drift detector and Change Stream requirement were removed in M12 (D36); remove --stream — see infra/README.md, "Removing the drift detector (M12 cutover runbook)"`

	for _, args := range [][]string{
		{"inspect", "--stream=RetconChanges"},
		{"inspect", "-stream", "Foo"},
		{"attach", "--all-tables", "--stream=RetconChanges"},
		{"attach", "--all-tables", "-stream=Foo"},
		{"detach", "--all", "--stream", "RetconChanges"},
		{"detach", "--all", "-stream", "Foo"},
	} {
		_, err := parseArgs(args, baseEnv)
		if err == nil {
			t.Errorf("parseArgs(%v) succeeded, want error %q", args, want)
			continue
		}
		if err.Error() != want {
			t.Errorf("parseArgs(%v) err = %q, want %q", args, err.Error(), want)
		}
	}

	// Stopping at "--" prevents treating a positional argument after "--" as the removed flag.
	_, err := parseArgs([]string{"inspect", "--", "--stream=RetconChanges"}, baseEnv)
	if err == nil || strings.Contains(err.Error(), "M12 (D36)") {
		t.Fatalf("expected positional argument error after '--', got %v", err)
	}
}
