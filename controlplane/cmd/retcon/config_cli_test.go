package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/config"
)

func TestParseApplyAndRegistryArgs(t *testing.T) {
	// apply defaults to --dry-run, supports -f and --file, --database, --prune.
	a, err := parseApplyArgs([]string{"-f", "retcon.yaml", "--database=banking-ledger", "--prune"})
	if err != nil {
		t.Fatalf("parseApplyArgs: %v", err)
	}
	if a.file != "retcon.yaml" || a.databaseID != "banking-ledger" || !a.dryRun || a.apply || !a.prune {
		t.Fatalf("unexpected applyArgs: %+v", a)
	}

	a, err = parseApplyArgs([]string{"--file", "retcon.yaml", "--apply"})
	if err != nil {
		t.Fatalf("parseApplyArgs --apply: %v", err)
	}
	if a.dryRun || !a.apply {
		t.Fatalf("expected apply=true dryRun=false, got %+v", a)
	}

	for _, bad := range [][]string{
		nil,
		{"--dry-run"},
		{"-f", "retcon.yaml", "--dry-run=true", "--apply=true"},
		{"-f", "retcon.yaml", "extra-pos"},
	} {
		if _, err := parseApplyArgs(bad); err == nil {
			t.Errorf("parseApplyArgs(%v) succeeded, want error", bad)
		}
	}

	// registry args.
	r, err := parseRegistryArgs([]string{"-f", "retcon.yaml"})
	if err != nil || r.file != "retcon.yaml" {
		t.Fatalf("parseRegistryArgs: r=%+v err=%v", r, err)
	}
	for _, bad := range [][]string{nil, {"--unknown"}, {"-f", "retcon.yaml", "extra"}} {
		if _, err := parseRegistryArgs(bad); err == nil {
			t.Errorf("parseRegistryArgs(%v) succeeded, want error", bad)
		}
	}
}

func TestRunRegistry_OutputsJSONAndHandlesErrors(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "retcon.yaml")
	content := `apiVersion: retcon.dev/v1
databases:
  - id: primary
    project: ${P}
    instance: ${I}
    database: db-one
    service_account: sa-one@example.iam.gserviceaccount.com
  - id: secondary
    project: ${P}
    instance: ${I}
    database: db-two
`
	if err := os.WriteFile(manifest, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	env := envMap(map[string]string{"P": "proj-x", "I": "inst-y"})
	var stdout, stderr bytes.Buffer
	code := run([]string{"registry", "-f", manifest}, env, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("retcon registry exit=%d stderr=%q", code, stderr.String())
	}

	var entries []config.RegistryEntry
	if err := json.Unmarshal(stdout.Bytes(), &entries); err != nil {
		t.Fatalf("json.Unmarshal stdout: %v (raw=%q)", err, stdout.String())
	}
	want := []config.RegistryEntry{
		{ID: "primary", Project: "proj-x", Instance: "inst-y", Database: "db-one", ServiceAccount: "sa-one@example.iam.gserviceaccount.com"},
		{ID: "secondary", Project: "proj-x", Instance: "inst-y", Database: "db-two"},
	}
	if !reflect.DeepEqual(entries, want) {
		t.Fatalf("registry = %+v, want %+v", entries, want)
	}

	// Unknown database id in apply returns exit 2 before touching Spanner.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"apply", "-f", manifest, "--database=nonexistent"}, env, &stdout, &stderr); code != 2 {
		t.Fatalf("retcon apply unknown db exit=%d, want 2 (stderr=%q)", code, stderr.String())
	}

	// Missing env var returns exit 1 with clear error.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"registry", "-f", manifest}, envMap(nil), &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "unresolved environment variable") {
		t.Fatalf("retcon registry missing env exit=%d stderr=%q", code, stderr.String())
	}
}
