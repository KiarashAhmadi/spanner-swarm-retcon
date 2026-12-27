package config

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// BuildRegistry extracts the ordered RETCON_REGISTRY entries from a parsed Config.
// The first entry is the default database when unprefixed /v1/... routes are used.
func BuildRegistry(cfg *Config) []RegistryEntry {
	if cfg == nil || len(cfg.Databases) == 0 {
		return []RegistryEntry{}
	}
	entries := make([]RegistryEntry, len(cfg.Databases))
	for i, db := range cfg.Databases {
		entries[i] = RegistryEntry{
			ID:             db.ID,
			Project:        db.Project,
			Instance:       db.Instance,
			Database:       db.Database,
			ServiceAccount: db.ServiceAccount,
		}
	}
	return entries
}

// FormatRegistryJSON marshals the resolved database registry as indented JSON
// matching the RETCON_REGISTRY contract.
func FormatRegistryJSON(cfg *Config) ([]byte, error) {
	entries := BuildRegistry(cfg)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(entries); err != nil {
		return nil, fmt.Errorf("encode registry json: %w", err)
	}
	return buf.Bytes(), nil
}
