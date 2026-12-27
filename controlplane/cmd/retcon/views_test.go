package main

import (
	"slices"
	"strings"
	"testing"
)

func TestViewsSubcommandRegisteredAndParseArgs(t *testing.T) {
	if !slices.Contains(registeredSubcommandNames(), "views") {
		t.Fatalf("expected 'views' in registered subcommands, got %v", registeredSubcommandNames())
	}

	env := func(k string) string {
		switch k {
		case "RETCON_SPANNER_PROJECT":
			return "proj"
		case "RETCON_SPANNER_INSTANCE":
			return "inst"
		case "RETCON_DATABASE":
			return "db"
		default:
			return ""
		}
	}

	cfg, err := parseViewsArgs([]string{"--tables=Entities,app.Assets"}, env)
	if err != nil {
		t.Fatalf("parseViewsArgs default dry-run: %v", err)
	}
	if !cfg.dryRun || cfg.apply {
		t.Fatalf("expected default dry-run=true apply=false, got dryRun=%v apply=%v", cfg.dryRun, cfg.apply)
	}
	if len(cfg.viewsOpts.Tables) != 2 || cfg.viewsOpts.Tables[0] != "Entities" || cfg.viewsOpts.Tables[1] != "app.Assets" {
		t.Fatalf("unexpected tables: %+v", cfg.viewsOpts.Tables)
	}

	cfg, err = parseViewsArgs([]string{"--all-tracked", "--apply"}, env)
	if err != nil {
		t.Fatalf("parseViewsArgs --all-tracked --apply: %v", err)
	}
	if !cfg.apply || cfg.dryRun || !cfg.viewsOpts.AllTracked {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}

	for _, bad := range [][]string{
		{},
		{"--tables=Entities", "--all-tracked"},
		{"--tables=Entities", "--dry-run", "--apply"},
	} {
		if _, err := parseViewsArgs(bad, env); err == nil {
			t.Fatalf("expected error for args %v", bad)
		}
	}

	if !strings.Contains(usageText(), "views") {
		t.Fatalf("usageText missing views:\n%s", usageText())
	}
}
