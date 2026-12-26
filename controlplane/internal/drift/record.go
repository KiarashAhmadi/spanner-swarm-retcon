package drift

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// PartitionState constants matching StreamPartitions.State in schema.
const (
	PartitionStateCreated  = store.StreamStateCreated
	PartitionStateRunning  = store.StreamStateRunning
	PartitionStateFinished = store.StreamStateFinished

	// RootPartitionToken is the sentinel stored in StreamPartitions for the
	// initial partition where Spanner expects partition_token = NULL.
	RootPartitionToken = ""
)

// DataChangeRecord is the decoded representation of a Spanner change stream
// data_change_record.
type DataChangeRecord struct {
	CommitTimestamp                      time.Time    `json:"commit_timestamp"`
	RecordSequence                       string       `json:"record_sequence"`
	ServerTransactionID                  string       `json:"server_transaction_id"`
	IsLastRecordInTransactionInPartition bool         `json:"is_last_record_in_transaction_in_partition"`
	TableName                            string       `json:"table_name"`
	ColumnTypes                          []ColumnType `json:"column_types"`
	Mods                                 []Mod        `json:"mods"`
	ModType                              string       `json:"mod_type"`
	ValueCaptureType                     string       `json:"value_capture_type"`
	NumberOfRecordsInTransaction         int64        `json:"number_of_records_in_transaction"`
	NumberOfPartitionsInTransaction      int64        `json:"number_of_partitions_in_transaction"`
	TransactionTag                       string       `json:"transaction_tag"`
	IsSystemTransaction                  bool         `json:"is_system_transaction"`
}

// ColumnType describes a column included in a DataChangeRecord.
type ColumnType struct {
	Name            string          `json:"name"`
	Type            json.RawMessage `json:"type"`
	IsPrimaryKey    bool            `json:"is_primary_key"`
	OrdinalPosition int64           `json:"ordinal_position"`
}

// Mod describes one row mutation within a DataChangeRecord.
type Mod struct {
	Keys      json.RawMessage `json:"keys"`
	NewValues json.RawMessage `json:"new_values"`
	OldValues json.RawMessage `json:"old_values"`
}

// HeartbeatRecord represents a Spanner change stream heartbeat_record.
type HeartbeatRecord struct {
	Timestamp time.Time `json:"timestamp"`
}

// ChildPartitionsRecord represents a Spanner change stream child_partitions_record.
type ChildPartitionsRecord struct {
	StartTimestamp  time.Time        `json:"start_timestamp"`
	RecordSequence  string           `json:"record_sequence"`
	ChildPartitions []ChildPartition `json:"child_partitions"`
}

// ChildPartition identifies a newly spawned change stream partition.
type ChildPartition struct {
	Token                 string   `json:"token"`
	ParentPartitionTokens []string `json:"parent_partition_tokens"`
}

// PKColumn describes one primary-key column name and its normalized Spanner
// base type (e.g. "STRING", "INT64", "BOOL", "UUID", "DATE", "TIMESTAMP", "BYTES").
type PKColumn struct {
	Name     string
	BaseType string
}

// PrimaryKeyColumnsFromRecord extracts primary-key columns (with normalized
// BaseType parsed from ColumnType.Type JSON {"code":"..."}) ordered by
// OrdinalPosition from a DataChangeRecord's ColumnTypes metadata.
func PrimaryKeyColumnsFromRecord(cols []ColumnType) []PKColumn {
	var pks []ColumnType
	for _, c := range cols {
		if c.IsPrimaryKey {
			pks = append(pks, c)
		}
	}
	sort.Slice(pks, func(i, j int) bool {
		return pks[i].OrdinalPosition < pks[j].OrdinalPosition
	})
	out := make([]PKColumn, len(pks))
	for i, c := range pks {
		var baseType string
		if trimmed := bytes.TrimSpace(c.Type); len(trimmed) > 0 && string(trimmed) != "null" {
			var td struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(trimmed, &td); err == nil {
				baseType = strings.ToUpper(strings.TrimSpace(td.Code))
			}
		}
		out[i] = PKColumn{Name: c.Name, BaseType: baseType}
	}
	return out
}

// ReconstructRowKey extracts primary-key values from a change stream mod's keys
// JSON object in the given PK column order and encodes them using the canonical
// Retcon RowKey format (docs/contracts.md §1).
func ReconstructRowKey(pkCols []PKColumn, keysJSON json.RawMessage) (string, error) {
	if len(pkCols) == 0 {
		return "", fmt.Errorf("no primary key columns provided")
	}
	trimmed := bytes.TrimSpace(keysJSON)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return "", fmt.Errorf("empty keys JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var kv map[string]any
	if err := dec.Decode(&kv); err != nil {
		return "", fmt.Errorf("decode mod keys JSON: %w", err)
	}

	parts := make([]any, len(pkCols))
	pkTypes := make([]string, len(pkCols))
	hasAllTypes := true
	hasAnyType := false
	for i, col := range pkCols {
		raw, ok := kv[col.Name]
		if !ok || raw == nil {
			return "", fmt.Errorf("missing primary key column %q in mod keys", col.Name)
		}
		switch v := raw.(type) {
		case string:
			parts[i] = v
		case json.Number:
			parts[i] = v
		case bool:
			parts[i] = v
		default:
			return "", fmt.Errorf("unsupported primary key value type %T for column %q", raw, col.Name)
		}
		bt := strings.TrimSpace(col.BaseType)
		pkTypes[i] = bt
		if bt == "" {
			hasAllTypes = false
		} else {
			hasAnyType = true
		}
	}
	if hasAllTypes {
		return store.RowKeyTyped(parts, pkTypes)
	}
	if !hasAnyType {
		return store.RowKey(parts...)
	}
	encodedParts := make([]any, len(parts))
	for i, p := range parts {
		if pkTypes[i] == "" {
			encodedParts[i] = p
			continue
		}
		single, err := store.RowKeyTyped([]any{p}, []string{pkTypes[i]})
		if err != nil {
			return "", err
		}
		parsed, err := store.ParseRowKey(single)
		if err != nil {
			return "", err
		}
		encodedParts[i] = parsed[0]
	}
	return store.RowKey(encodedParts...)
}
