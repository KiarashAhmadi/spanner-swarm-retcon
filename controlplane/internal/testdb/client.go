// Package testdb provides Spanner client helpers, SDK-compatible test fixtures,
// and temporary-database lifecycle management for integration tests.
package testdb

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
)

// Config holds the Cloud Spanner connection settings for integration tests.
type Config struct {
	Project  string
	Instance string
	Database string
}

// LoadConfig reads RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, and
// RETCON_TEST_DATABASE from the environment and fails with a clear message if
// any variable is missing.
func LoadConfig() (Config, error) {
	cfg := Config{
		Project:  strings.TrimSpace(os.Getenv("RETCON_SPANNER_PROJECT")),
		Instance: strings.TrimSpace(os.Getenv("RETCON_SPANNER_INSTANCE")),
		Database: strings.TrimSpace(os.Getenv("RETCON_TEST_DATABASE")),
	}
	var missing []string
	if cfg.Project == "" {
		missing = append(missing, "RETCON_SPANNER_PROJECT")
	}
	if cfg.Instance == "" {
		missing = append(missing, "RETCON_SPANNER_INSTANCE")
	}
	if cfg.Database == "" {
		missing = append(missing, "RETCON_TEST_DATABASE")
	}
	if len(missing) > 0 {
		return Config{}, fmt.Errorf(
			"missing required Spanner integration test env var(s): %s (run via `make check-integration` or `go run ./internal/testdb/withdb -- ...`)",
			strings.Join(missing, ", "),
		)
	}
	return cfg, nil
}

// DatabasePath returns the full Cloud Spanner database resource path.
func DatabasePath(cfg Config) string {
	return fmt.Sprintf("projects/%s/instances/%s/databases/%s", cfg.Project, cfg.Instance, cfg.Database)
}

// Client opens a Spanner client against the test database configured in the
// environment and registers client.Close with t.Cleanup.
func Client(t testing.TB) *spanner.Client {
	t.Helper()
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("testdb.Client: %v", err)
	}
	client, err := spanner.NewClient(context.Background(), DatabasePath(cfg))
	if err != nil {
		t.Fatalf("testdb.Client: open %s: %v", DatabasePath(cfg), err)
	}
	t.Cleanup(client.Close)
	return client
}
