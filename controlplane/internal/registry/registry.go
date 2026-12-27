// Package registry loads multi-database Retcon coordinator configuration and
// opens isolated Cloud Spanner client pools (with optional per-database service
// account impersonation) for each registered database.
package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"cloud.google.com/go/spanner"
	"golang.org/x/oauth2"
	"google.golang.org/api/impersonate"
	"google.golang.org/api/option"
)

const (
	// EnvRegistry holds an inline JSON array of Entry objects.
	EnvRegistry = "RETCON_REGISTRY"
	// EnvRegistryFile holds a filesystem path to a JSON array of Entry objects.
	EnvRegistryFile = "RETCON_REGISTRY_FILE"
	// EnvSpannerProject is the fallback GCP project ID for single-database mode.
	EnvSpannerProject = "RETCON_SPANNER_PROJECT"
	// EnvSpannerInstance is the fallback Spanner instance ID for single-database mode.
	EnvSpannerInstance = "RETCON_SPANNER_INSTANCE"
	// EnvDatabase is the fallback Spanner database ID for single-database mode.
	EnvDatabase = "RETCON_DATABASE"
)

var validEntryID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// Entry describes one Cloud Spanner database managed by the coordinator.
type Entry struct {
	ID             string `json:"id"`
	Project        string `json:"project"`
	Instance       string `json:"instance"`
	Database       string `json:"database"`
	ServiceAccount string `json:"service_account,omitempty"`
}

// DatabasePath returns the full Cloud Spanner database resource path.
func (e Entry) DatabasePath() string {
	return fmt.Sprintf("projects/%s/instances/%s/databases/%s", e.Project, e.Instance, e.Database)
}

// Validate checks that all required fields are present and well-formed.
func (e Entry) Validate() error {
	if e.ID == "" {
		return errors.New("id is required")
	}
	if !validEntryID.MatchString(e.ID) {
		return fmt.Errorf("invalid id %q: must match %s", e.ID, validEntryID.String())
	}
	if err := validatePathPart("project", e.Project); err != nil {
		return err
	}
	if err := validatePathPart("instance", e.Instance); err != nil {
		return err
	}
	if err := validatePathPart("database", e.Database); err != nil {
		return err
	}
	if e.ServiceAccount != "" {
		if strings.ContainsAny(e.ServiceAccount, " \t\r\n") || !strings.Contains(e.ServiceAccount, "@") {
			return fmt.Errorf("invalid service_account %q: must be an email address", e.ServiceAccount)
		}
	}
	return nil
}

func validatePathPart(field, value string) error {
	if value == "" {
		return fmt.Errorf("%s is required", field)
	}
	if strings.ContainsAny(value, "/ \t\r\n") {
		return fmt.Errorf("invalid %s %q: must not contain '/' or whitespace", field, value)
	}
	return nil
}

// ValidateEntries validates a slice of registry entries, ensuring it is
// non-empty and all IDs are unique.
func ValidateEntries(entries []Entry) error {
	if len(entries) == 0 {
		return errors.New("registry must contain at least one database entry")
	}
	seen := make(map[string]struct{}, len(entries))
	for i, e := range entries {
		if err := e.Validate(); err != nil {
			return fmt.Errorf("registry entry[%d]: %w", i, err)
		}
		if _, dup := seen[e.ID]; dup {
			return fmt.Errorf("registry entry[%d]: duplicate database id %q", i, e.ID)
		}
		seen[e.ID] = struct{}{}
	}
	return nil
}

// ParseJSON decodes and validates a JSON array of registry entries.
func ParseJSON(data []byte) ([]Entry, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	var entries []Entry
	if err := dec.Decode(&entries); err != nil {
		return nil, fmt.Errorf("parse registry JSON: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("parse registry JSON: unexpected trailing data")
	}
	for i := range entries {
		entries[i].ID = strings.TrimSpace(entries[i].ID)
		entries[i].Project = strings.TrimSpace(entries[i].Project)
		entries[i].Instance = strings.TrimSpace(entries[i].Instance)
		entries[i].Database = strings.TrimSpace(entries[i].Database)
		entries[i].ServiceAccount = strings.TrimSpace(entries[i].ServiceAccount)
	}
	if err := ValidateEntries(entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// LoadFile reads, parses, and validates a registry JSON file.
func LoadFile(path string) ([]Entry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read registry file %q: %w", path, err)
	}
	entries, err := ParseJSON(data)
	if err != nil {
		return nil, fmt.Errorf("registry file %q: %w", path, err)
	}
	return entries, nil
}

// LoadFromEnv loads registry entries from the process environment using
// RETCON_REGISTRY, RETCON_REGISTRY_FILE, or the legacy single-database triplet
// RETCON_SPANNER_PROJECT / RETCON_SPANNER_INSTANCE / RETCON_DATABASE.
func LoadFromEnv() ([]Entry, error) {
	return LoadFromLookup(os.Getenv)
}

// LoadFromLookup loads registry entries using the provided env lookup function.
func LoadFromLookup(getenv func(string) string) ([]Entry, error) {
	rawJSON := strings.TrimSpace(getenv(EnvRegistry))
	filePath := strings.TrimSpace(getenv(EnvRegistryFile))

	if rawJSON != "" && filePath != "" {
		return nil, fmt.Errorf("both %s and %s are set; specify only one", EnvRegistry, EnvRegistryFile)
	}
	if rawJSON != "" {
		return ParseJSON([]byte(rawJSON))
	}
	if filePath != "" {
		return LoadFile(filePath)
	}

	project := strings.TrimSpace(getenv(EnvSpannerProject))
	instance := strings.TrimSpace(getenv(EnvSpannerInstance))
	database := strings.TrimSpace(getenv(EnvDatabase))
	var missing []string
	if project == "" {
		missing = append(missing, EnvSpannerProject)
	}
	if instance == "" {
		missing = append(missing, EnvSpannerInstance)
	}
	if database == "" {
		missing = append(missing, EnvDatabase)
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("missing required env var(s): %s (or set %s / %s)",
			strings.Join(missing, ", "), EnvRegistry, EnvRegistryFile)
	}
	entry := Entry{
		ID:       database,
		Project:  project,
		Instance: instance,
		Database: database,
	}
	if err := entry.Validate(); err != nil {
		return nil, fmt.Errorf("invalid fallback database config: %w", err)
	}
	return []Entry{entry}, nil
}

// Database pairs a validated registry Entry with its dedicated Spanner client.
type Database struct {
	Entry  Entry
	Client *spanner.Client
}

// Registry holds open, isolated Cloud Spanner clients for all registered
// databases. The first entry is the default database (D24).
type Registry struct {
	order     []string
	databases map[string]*Database
}

// ClientOpener opens a Spanner client for a single registry entry.
type ClientOpener func(ctx context.Context, entry Entry, opts ...option.ClientOption) (*spanner.Client, error)

// TokenSourceFactory creates an impersonated OAuth2 TokenSource for targetPrincipal.
type TokenSourceFactory func(ctx context.Context, targetPrincipal string, scopes []string) (oauth2.TokenSource, error)

type openOptions struct {
	clientOpener       ClientOpener
	tokenSourceFactory TokenSourceFactory
	extraClientOpts    []option.ClientOption
}

// OpenOption configures Registry opening (primarily for testing).
type OpenOption func(*openOptions)

// WithClientOpener overrides how Spanner clients are created for each entry.
func WithClientOpener(fn ClientOpener) OpenOption {
	return func(o *openOptions) {
		o.clientOpener = fn
	}
}

// WithTokenSourceFactory overrides how per-database impersonated credentials
// are created when Entry.ServiceAccount is set.
func WithTokenSourceFactory(fn TokenSourceFactory) OpenOption {
	return func(o *openOptions) {
		o.tokenSourceFactory = fn
	}
}

// WithClientOptions appends extra Google API client options passed when opening
// each Spanner client.
func WithClientOptions(opts ...option.ClientOption) OpenOption {
	return func(o *openOptions) {
		o.extraClientOpts = append(o.extraClientOpts, opts...)
	}
}

func defaultClientOpener(ctx context.Context, entry Entry, opts ...option.ClientOption) (*spanner.Client, error) {
	return spanner.NewClient(ctx, entry.DatabasePath(), opts...)
}

func defaultTokenSourceFactory(ctx context.Context, targetPrincipal string, scopes []string) (oauth2.TokenSource, error) {
	return impersonate.CredentialsTokenSource(ctx, impersonate.CredentialsConfig{
		TargetPrincipal: targetPrincipal,
		Scopes:          scopes,
	})
}

// Open creates a dedicated Spanner client for each registry entry. When an
// entry specifies ServiceAccount, the client authenticates via IAM service
// account impersonation scoped to Cloud Spanner data access (spanner.Scope).
// If opening any entry fails, all previously opened clients are closed.
func Open(ctx context.Context, entries []Entry, opts ...OpenOption) (*Registry, error) {
	if err := ValidateEntries(entries); err != nil {
		return nil, err
	}
	cfg := openOptions{
		clientOpener:       defaultClientOpener,
		tokenSourceFactory: defaultTokenSourceFactory,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	reg := &Registry{
		order:     make([]string, 0, len(entries)),
		databases: make(map[string]*Database, len(entries)),
	}

	for _, entry := range entries {
		clientOpts := append([]option.ClientOption(nil), cfg.extraClientOpts...)
		if entry.ServiceAccount != "" {
			ts, err := cfg.tokenSourceFactory(ctx, entry.ServiceAccount, []string{spanner.Scope})
			if err != nil {
				reg.Close()
				return nil, fmt.Errorf("registry: impersonate service account for database %q: %w", entry.ID, err)
			}
			clientOpts = append(clientOpts, option.WithTokenSource(ts))
		}

		client, err := cfg.clientOpener(ctx, entry, clientOpts...)
		if err != nil {
			reg.Close()
			return nil, fmt.Errorf("registry: open spanner client for database %q: %w", entry.ID, err)
		}

		reg.order = append(reg.order, entry.ID)
		reg.databases[entry.ID] = &Database{
			Entry:  entry,
			Client: client,
		}
	}

	return reg, nil
}

// Entries returns a copy of all registered entries in configuration order.
func (r *Registry) Entries() []Entry {
	out := make([]Entry, 0, len(r.order))
	for _, id := range r.order {
		out = append(out, r.databases[id].Entry)
	}
	return out
}

// Databases returns all registered databases in configuration order.
func (r *Registry) Databases() []*Database {
	out := make([]*Database, 0, len(r.order))
	for _, id := range r.order {
		out = append(out, r.databases[id])
	}
	return out
}

// DefaultID returns the ID of the first (default) database, or empty string.
func (r *Registry) DefaultID() string {
	if len(r.order) == 0 {
		return ""
	}
	return r.order[0]
}

// Default returns the first (default) database, or nil if empty.
func (r *Registry) Default() *Database {
	if len(r.order) == 0 {
		return nil
	}
	return r.databases[r.order[0]]
}

// Get looks up a database by logical ID.
func (r *Registry) Get(id string) (*Database, bool) {
	db, ok := r.databases[id]
	return db, ok
}

// Close closes every Spanner client opened by this Registry.
func (r *Registry) Close() {
	if r == nil {
		return
	}
	for _, id := range r.order {
		if db := r.databases[id]; db != nil && db.Client != nil {
			db.Client.Close()
		}
	}
}
