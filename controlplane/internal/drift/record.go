package drift

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// PartitionState constants matching StreamPartitions.State in schema.
const (
	PartitionStateCreated  = "CREATED"
	PartitionStateRunning  = "RUNNING"
	PartitionStateFinished = "FINISHED"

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

// PrimaryKeyColumnsFromRecord extracts primary-key column names ordered by
// OrdinalPosition from a DataChangeRecord's ColumnTypes metadata.
func PrimaryKeyColumnsFromRecord(cols []ColumnType) []string {
	var pks []ColumnType
	for _, c := range cols {
		if c.IsPrimaryKey {
			pks = append(pks, c)
		}
	}
	sort.Slice(pks, func(i, j int) bool {
		return pks[i].OrdinalPosition < pks[j].OrdinalPosition
	})
	out := make([]string, len(pks))
	for i, c := range pks {
		out[i] = c.Name
	}
	return out
}

// ReconstructRowKey extracts primary-key values from a change stream mod's keys
// JSON object in the given PK column order and encodes them using the canonical
// Retcon RowKey format (docs/contracts.md §1).
func ReconstructRowKey(pkCols []string, keysJSON json.RawMessage) (string, error) {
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

	parts := make([]string, len(pkCols))
	for i, col := range pkCols {
		raw, ok := kv[col]
		if !ok || raw == nil {
			return "", fmt.Errorf("missing primary key column %q in mod keys", col)
		}
		switch v := raw.(type) {
		case string:
			parts[i] = v
		case json.Number:
			parts[i] = v.String()
		default:
			return "", fmt.Errorf("unsupported primary key value type %T for column %q", raw, col)
		}
	}
	return encodeRowKeyParts(parts)
}

func encodeRowKeyParts(parts []string) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(parts); err != nil {
		return "", fmt.Errorf("encode row key: %w", err)
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}
