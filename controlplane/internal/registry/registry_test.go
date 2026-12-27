package registry

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
	"golang.org/x/oauth2"
	"google.golang.org/api/option"
)

func TestLoadFromLookup_InlineJSON(t *testing.T) {
	raw := `[
		{"id":"alpha","project":"proj-a","instance":"inst-a","database":"db-a","service_account":"sa-a@proj-a.iam.gserviceaccount.com"},
		{"id":"beta","project":"proj-b","instance":"inst-b","database":"db-b"}
	]`
	env := map[string]string{
		EnvRegistry: raw,
	}
	entries, err := LoadFromLookup(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("LoadFromLookup inline JSON: %v", err)
	}
	want := []Entry{
		{
			ID:             "alpha",
			Project:        "proj-a",
			Instance:       "inst-a",
			Database:       "db-a",
			ServiceAccount: "sa-a@proj-a.iam.gserviceaccount.com",
		},
		{
			ID:       "beta",
			Project:  "proj-b",
			Instance: "inst-b",
			Database: "db-b",
		},
	}
	if !reflect.DeepEqual(entries, want) {
		t.Fatalf("entries = %+v, want %+v", entries, want)
	}
	if got := entries[0].DatabasePath(); got != "projects/proj-a/instances/inst-a/databases/db-a" {
		t.Fatalf("DatabasePath = %q", got)
	}
}

func TestLoadFromLookup_File(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "registry.json")
	content := `[{"id":"orders","project":"p1","instance":"i1","database":"orders-db"}]`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	env := map[string]string{
		EnvRegistryFile: path,
	}
	entries, err := LoadFromLookup(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("LoadFromLookup file: %v", err)
	}
	if len(entries) != 1 || entries[0].ID != "orders" || entries[0].Database != "orders-db" {
		t.Fatalf("unexpected entries: %+v", entries)
	}
}

func TestLoadFromLookup_SingleDBFallback(t *testing.T) {
	env := map[string]string{
		EnvSpannerProject:  "p1",
		EnvSpannerInstance: "i1",
		EnvDatabase:        "support-swarm",
	}
	entries, err := LoadFromLookup(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("LoadFromLookup fallback: %v", err)
	}
	want := []Entry{{
		ID:       "support-swarm",
		Project:  "p1",
		Instance: "i1",
		Database: "support-swarm",
	}}
	if !reflect.DeepEqual(entries, want) {
		t.Fatalf("entries = %+v, want %+v", entries, want)
	}
}

func TestLoadFromLookup_Errors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "both inline and file set",
			env: map[string]string{
				EnvRegistry:     `[{"id":"a","project":"p","instance":"i","database":"d"}]`,
				EnvRegistryFile: "/tmp/does-not-matter.json",
			},
			want: "both RETCON_REGISTRY and RETCON_REGISTRY_FILE",
		},
		{
			name: "missing fallback vars",
			env:  map[string]string{EnvSpannerProject: "p1"},
			want: "missing required env var(s): RETCON_SPANNER_INSTANCE, RETCON_DATABASE",
		},
		{
			name: "empty array",
			env:  map[string]string{EnvRegistry: `[]`},
			want: "at least one database entry",
		},
		{
			name: "duplicate ids",
			env: map[string]string{
				EnvRegistry: `[
					{"id":"dup","project":"p","instance":"i","database":"d1"},
					{"id":"dup","project":"p","instance":"i","database":"d2"}
				]`,
			},
			want: "duplicate database id",
		},
		{
			name: "invalid id with slash",
			env: map[string]string{
				EnvRegistry: `[{"id":"bad/id","project":"p","instance":"i","database":"d"}]`,
			},
			want: "invalid id",
		},
		{
			name: "missing database field",
			env: map[string]string{
				EnvRegistry: `[{"id":"a","project":"p","instance":"i"}]`,
			},
			want: "database is required",
		},
		{
			name: "invalid service account",
			env: map[string]string{
				EnvRegistry: `[{"id":"a","project":"p","instance":"i","database":"d","service_account":"not-an-email"}]`,
			},
			want: "invalid service_account",
		},
		{
			name: "trailing JSON garbage",
			env: map[string]string{
				EnvRegistry: `[{"id":"a","project":"p","instance":"i","database":"d"}] extra`,
			},
			want: "unexpected trailing data",
		},
		{
			name: "missing file",
			env: map[string]string{
				EnvRegistryFile: "/nonexistent/path/registry.json",
			},
			want: "read registry file",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadFromLookup(func(k string) string { return tc.env[k] })
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestOpen_PerDatabaseIsolationAndImpersonation(t *testing.T) {
	entries := []Entry{
		{
			ID:             "db-a",
			Project:        "proj-a",
			Instance:       "inst-a",
			Database:       "alpha",
			ServiceAccount: "retcon-a@proj-a.iam.gserviceaccount.com",
		},
		{
			ID:       "db-b",
			Project:  "proj-b",
			Instance: "inst-b",
			Database: "beta",
		},
	}

	var impersonated []string
	var impersonatedScopes [][]string
	var opened []string
	var optCounts []int

	reg, err := Open(
		context.Background(),
		entries,
		WithTokenSourceFactory(func(_ context.Context, targetPrincipal string, scopes []string) (oauth2.TokenSource, error) {
			impersonated = append(impersonated, targetPrincipal)
			impersonatedScopes = append(impersonatedScopes, append([]string(nil), scopes...))
			return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "fake-token"}), nil
		}),
		WithClientOpener(func(_ context.Context, entry Entry, opts ...option.ClientOption) (*spanner.Client, error) {
			opened = append(opened, entry.ID)
			optCounts = append(optCounts, len(opts))
			return nil, nil
		}),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reg.Close()

	if !reflect.DeepEqual(impersonated, []string{"retcon-a@proj-a.iam.gserviceaccount.com"}) {
		t.Fatalf("impersonated = %v, want only db-a SA", impersonated)
	}
	if len(impersonatedScopes) != 1 || !reflect.DeepEqual(impersonatedScopes[0], []string{spanner.Scope}) {
		t.Fatalf("impersonatedScopes = %v, want [[%s]]", impersonatedScopes, spanner.Scope)
	}
	if !reflect.DeepEqual(opened, []string{"db-a", "db-b"}) {
		t.Fatalf("opened = %v, want [db-a db-b]", opened)
	}
	// db-a receives the impersonated token source option; db-b receives 0 extra options.
	if !reflect.DeepEqual(optCounts, []int{1, 0}) {
		t.Fatalf("optCounts = %v, want [1 0]", optCounts)
	}

	if reg.DefaultID() != "db-a" {
		t.Fatalf("DefaultID = %q, want db-a", reg.DefaultID())
	}
	if def := reg.Default(); def == nil || def.Entry.ID != "db-a" {
		t.Fatalf("Default = %+v, want db-a", def)
	}
	if got, ok := reg.Get("db-b"); !ok || got.Entry.Database != "beta" {
		t.Fatalf("Get(db-b) = (%+v, %v)", got, ok)
	}
	if _, ok := reg.Get("missing"); ok {
		t.Fatal("Get(missing) returned ok=true, want false")
	}
	if len(reg.Databases()) != 2 || len(reg.Entries()) != 2 {
		t.Fatalf("expected 2 entries and 2 databases")
	}
}

func TestOpen_ErrorPropagates(t *testing.T) {
	entries := []Entry{
		{ID: "db-a", Project: "p", Instance: "i", Database: "a"},
		{ID: "db-b", Project: "p", Instance: "i", Database: "b", ServiceAccount: "sa@p.iam.gserviceaccount.com"},
	}

	boom := errors.New("impersonation denied")
	_, err := Open(
		context.Background(),
		entries,
		WithTokenSourceFactory(func(_ context.Context, _ string, _ []string) (oauth2.TokenSource, error) {
			return nil, boom
		}),
		WithClientOpener(func(_ context.Context, _ Entry, _ ...option.ClientOption) (*spanner.Client, error) {
			return nil, nil
		}),
	)
	if !errors.Is(err, boom) {
		t.Fatalf("Open error = %v, want wrapped %v", err, boom)
	}
}
