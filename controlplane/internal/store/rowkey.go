package store

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/civil"
	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
)

// SupportedPKTypes lists the normalized Cloud Spanner primary-key base types
// supported by Retcon's canonical RowKey codec.
var SupportedPKTypes = map[string]bool{
	"STRING":    true,
	"INT64":     true,
	"BOOL":      true,
	"UUID":      true,
	"DATE":      true,
	"TIMESTAMP": true,
	"BYTES":     true,
}

// IsSupportedPKType reports whether baseType (or a full Spanner type such as
// "STRING(64)" or "BYTES(16)") is supported as a Retcon primary-key type.
func IsSupportedPKType(baseType string) bool {
	return SupportedPKTypes[normalizeBaseType(baseType)]
}

// RowKey encodes primary-key parts in primary-key ordinal order as a compact JSON
// array of strings with no HTML escaping and no extra whitespace.
// Supported native Go types: string, signed/unsigned integers (fitting in INT64),
// json.Number, bool, uuid.UUID, civil.Date, time.Time, non-nil []byte (raw bytes,
// encoded as standard padded base64), and their corresponding spanner.Null* types.
func RowKey(parts ...any) (string, error) {
	if len(parts) == 0 {
		return "", fmt.Errorf("rowkey: at least one primary-key part is required")
	}

	strParts := make([]string, len(parts))
	for i, part := range parts {
		s, err := formatKeyPart(part)
		if err != nil {
			return "", fmt.Errorf("rowkey part %d: %w", i, err)
		}
		strParts[i] = s
	}

	return encodeStringParts(strParts)
}

// RowKeyTyped encodes primary-key parts using the table's primary-key Spanner
// base types (e.g. "STRING", "INT64", "BOOL", "UUID", "DATE", "TIMESTAMP", "BYTES").
// It accepts native Go types, spanner.Null*, spanner.GenericColumnValue, and
// canonical/wire string or json.Number representations. For BYTES, raw []byte
// is base64-encoded while string inputs (e.g. from change stream mods[].keys or
// GenericColumnValue) are validated as standard padded base64 without double-encoding.
func RowKeyTyped(parts []any, pkTypes []string) (string, error) {
	if len(parts) == 0 {
		return "", fmt.Errorf("rowkey: at least one primary-key part is required")
	}
	if len(parts) != len(pkTypes) {
		return "", fmt.Errorf("rowkey: got %d parts, want %d", len(parts), len(pkTypes))
	}

	strParts := make([]string, len(parts))
	for i, part := range parts {
		s, err := formatKeyPartTyped(part, pkTypes[i])
		if err != nil {
			return "", fmt.Errorf("rowkey part %d (%s): %w", i, pkTypes[i], err)
		}
		strParts[i] = s
	}

	return encodeStringParts(strParts)
}

func encodeStringParts(strParts []string) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(strParts); err != nil {
		return "", fmt.Errorf("rowkey encode: %w", err)
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

// MustRowKey encodes primary-key parts or panics on invalid input.
func MustRowKey(parts ...any) string {
	rk, err := RowKey(parts...)
	if err != nil {
		panic(err)
	}
	return rk
}

func formatTimestampUTC(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func decodeStrictStdBase64(s string) ([]byte, error) {
	if strings.ContainsAny(s, "\r\n") {
		return nil, fmt.Errorf("invalid base64 %q: contains newline", s)
	}
	if s == "" {
		return []byte{}, nil
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("invalid standard padded base64 %q: %w", s, err)
	}
	if raw == nil {
		return []byte{}, nil
	}
	return raw, nil
}

func formatKeyPart(part any) (string, error) {
	switch v := part.(type) {
	case string:
		return v, nil
	case spanner.NullString:
		if !v.Valid {
			return "", fmt.Errorf("null string primary key part is not supported")
		}
		return v.StringVal, nil
	case int:
		return strconv.FormatInt(int64(v), 10), nil
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case spanner.NullInt64:
		if !v.Valid {
			return "", fmt.Errorf("null int64 primary key part is not supported")
		}
		return strconv.FormatInt(v.Int64, 10), nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return "", fmt.Errorf("uint value %d overflows INT64", v)
		}
		return strconv.FormatInt(int64(v), 10), nil
	case uint8:
		return strconv.FormatInt(int64(v), 10), nil
	case uint16:
		return strconv.FormatInt(int64(v), 10), nil
	case uint32:
		return strconv.FormatInt(int64(v), 10), nil
	case uint64:
		if v > math.MaxInt64 {
			return "", fmt.Errorf("uint64 value %d overflows INT64", v)
		}
		return strconv.FormatInt(int64(v), 10), nil
	case json.Number:
		n, err := strconv.ParseInt(v.String(), 10, 64)
		if err != nil {
			return "", fmt.Errorf("json.Number %q is not an INT64: %w", v.String(), err)
		}
		return strconv.FormatInt(n, 10), nil
	case bool:
		return strconv.FormatBool(v), nil
	case spanner.NullBool:
		if !v.Valid {
			return "", fmt.Errorf("null bool primary key part is not supported")
		}
		return strconv.FormatBool(v.Bool), nil
	case uuid.UUID:
		return strings.ToLower(v.String()), nil
	case spanner.NullUUID:
		if !v.Valid {
			return "", fmt.Errorf("null uuid primary key part is not supported")
		}
		return strings.ToLower(v.UUID.String()), nil
	case civil.Date:
		if !v.IsValid() {
			return "", fmt.Errorf("invalid civil.Date %q", v.String())
		}
		return v.String(), nil
	case spanner.NullDate:
		if !v.Valid {
			return "", fmt.Errorf("null date primary key part is not supported")
		}
		if !v.Date.IsValid() {
			return "", fmt.Errorf("invalid civil.Date %q", v.Date.String())
		}
		return v.Date.String(), nil
	case time.Time:
		return formatTimestampUTC(v), nil
	case spanner.NullTime:
		if !v.Valid {
			return "", fmt.Errorf("null timestamp primary key part is not supported")
		}
		return formatTimestampUTC(v.Time), nil
	case []byte:
		if v == nil {
			return "", fmt.Errorf("null bytes primary key part is not supported")
		}
		return base64.StdEncoding.EncodeToString(v), nil
	default:
		return "", fmt.Errorf("unsupported primary-key type %T", part)
	}
}

func formatKeyPartTyped(part any, pkType string) (string, error) {
	if gcv, ok := part.(spanner.GenericColumnValue); ok {
		return formatGenericKeyPart(gcv, pkType)
	}
	if gcv, ok := part.(*spanner.GenericColumnValue); ok {
		if gcv == nil {
			return "", fmt.Errorf("null GenericColumnValue primary key part is not supported")
		}
		return formatGenericKeyPart(*gcv, pkType)
	}

	bt := normalizeBaseType(pkType)
	switch bt {
	case "STRING":
		switch v := part.(type) {
		case string:
			return v, nil
		case spanner.NullString:
			if !v.Valid {
				return "", fmt.Errorf("null string primary key part is not supported")
			}
			return v.StringVal, nil
		default:
			return "", fmt.Errorf("expected string for STRING primary key, got %T", part)
		}

	case "INT64":
		switch v := part.(type) {
		case int:
			return strconv.FormatInt(int64(v), 10), nil
		case int8:
			return strconv.FormatInt(int64(v), 10), nil
		case int16:
			return strconv.FormatInt(int64(v), 10), nil
		case int32:
			return strconv.FormatInt(int64(v), 10), nil
		case int64:
			return strconv.FormatInt(v, 10), nil
		case spanner.NullInt64:
			if !v.Valid {
				return "", fmt.Errorf("null int64 primary key part is not supported")
			}
			return strconv.FormatInt(v.Int64, 10), nil
		case uint:
			if uint64(v) > math.MaxInt64 {
				return "", fmt.Errorf("uint value %d overflows INT64", v)
			}
			return strconv.FormatInt(int64(v), 10), nil
		case uint8:
			return strconv.FormatInt(int64(v), 10), nil
		case uint16:
			return strconv.FormatInt(int64(v), 10), nil
		case uint32:
			return strconv.FormatInt(int64(v), 10), nil
		case uint64:
			if v > math.MaxInt64 {
				return "", fmt.Errorf("uint64 value %d overflows INT64", v)
			}
			return strconv.FormatInt(int64(v), 10), nil
		case json.Number:
			n, err := strconv.ParseInt(v.String(), 10, 64)
			if err != nil {
				return "", fmt.Errorf("json.Number %q is not an INT64: %w", v.String(), err)
			}
			return strconv.FormatInt(n, 10), nil
		case string:
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return "", fmt.Errorf("string %q is not an INT64: %w", v, err)
			}
			return strconv.FormatInt(n, 10), nil
		default:
			return "", fmt.Errorf("expected int64 for INT64 primary key, got %T", part)
		}

	case "BOOL":
		switch v := part.(type) {
		case bool:
			return strconv.FormatBool(v), nil
		case spanner.NullBool:
			if !v.Valid {
				return "", fmt.Errorf("null bool primary key part is not supported")
			}
			return strconv.FormatBool(v.Bool), nil
		case string:
			switch strings.ToLower(v) {
			case "true":
				return "true", nil
			case "false":
				return "false", nil
			default:
				return "", fmt.Errorf("string %q is not a BOOL", v)
			}
		default:
			return "", fmt.Errorf("expected bool for BOOL primary key, got %T", part)
		}

	case "UUID":
		switch v := part.(type) {
		case uuid.UUID:
			return strings.ToLower(v.String()), nil
		case spanner.NullUUID:
			if !v.Valid {
				return "", fmt.Errorf("null uuid primary key part is not supported")
			}
			return strings.ToLower(v.UUID.String()), nil
		case string:
			u, err := uuid.Parse(v)
			if err != nil {
				return "", fmt.Errorf("invalid UUID %q: %w", v, err)
			}
			return strings.ToLower(u.String()), nil
		default:
			return "", fmt.Errorf("expected uuid.UUID or string for UUID primary key, got %T", part)
		}

	case "DATE":
		switch v := part.(type) {
		case civil.Date:
			if !v.IsValid() {
				return "", fmt.Errorf("invalid civil.Date %q", v.String())
			}
			return v.String(), nil
		case spanner.NullDate:
			if !v.Valid {
				return "", fmt.Errorf("null date primary key part is not supported")
			}
			if !v.Date.IsValid() {
				return "", fmt.Errorf("invalid civil.Date %q", v.Date.String())
			}
			return v.Date.String(), nil
		case string:
			d, err := civil.ParseDate(v)
			if err != nil {
				return "", fmt.Errorf("invalid DATE %q: %w", v, err)
			}
			if !d.IsValid() {
				return "", fmt.Errorf("invalid DATE %q", v)
			}
			return d.String(), nil
		default:
			return "", fmt.Errorf("expected civil.Date or string for DATE primary key, got %T", part)
		}

	case "TIMESTAMP":
		switch v := part.(type) {
		case time.Time:
			return formatTimestampUTC(v), nil
		case spanner.NullTime:
			if !v.Valid {
				return "", fmt.Errorf("null timestamp primary key part is not supported")
			}
			return formatTimestampUTC(v.Time), nil
		case string:
			ts, err := time.Parse(time.RFC3339Nano, v)
			if err != nil {
				return "", fmt.Errorf("invalid TIMESTAMP %q: %w", v, err)
			}
			return formatTimestampUTC(ts), nil
		default:
			return "", fmt.Errorf("expected time.Time or string for TIMESTAMP primary key, got %T", part)
		}

	case "BYTES":
		switch v := part.(type) {
		case []byte:
			if v == nil {
				return "", fmt.Errorf("null bytes primary key part is not supported")
			}
			return base64.StdEncoding.EncodeToString(v), nil
		case string:
			raw, err := decodeStrictStdBase64(v)
			if err != nil {
				return "", err
			}
			return base64.StdEncoding.EncodeToString(raw), nil
		default:
			return "", fmt.Errorf("expected []byte or base64 string for BYTES primary key, got %T", part)
		}

	default:
		return "", fmt.Errorf("unsupported PK type %q", pkType)
	}
}

func formatGenericKeyPart(gcv spanner.GenericColumnValue, pkType string) (string, error) {
	if gcv.Value == nil {
		return "", fmt.Errorf("null GenericColumnValue primary key part is not supported")
	}
	switch v := gcv.Value.Kind.(type) {
	case *structpb.Value_NullValue:
		return "", fmt.Errorf("null primary key part is not supported")
	case *structpb.Value_StringValue:
		return formatKeyPartTyped(v.StringValue, pkType)
	case *structpb.Value_BoolValue:
		return formatKeyPartTyped(v.BoolValue, pkType)
	default:
		return "", fmt.Errorf("unsupported GenericColumnValue kind %T for primary key", gcv.Value.Kind)
	}
}

// ParseRowKey decodes a JSON-array row key into its string-encoded primary-key parts.
func ParseRowKey(encoded string) ([]string, error) {
	dec := json.NewDecoder(strings.NewReader(encoded))
	var parts []string
	if err := dec.Decode(&parts); err != nil {
		return nil, fmt.Errorf("parse rowkey %q: %w", encoded, err)
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("parse rowkey %q: empty key array", encoded)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("parse rowkey %q: unexpected trailing content", encoded)
	}
	return parts, nil
}

// ParseRowKeyTyped decodes a row key and converts each part to its native Go
// Spanner key type according to pkTypes:
//   - STRING    -> string
//   - INT64     -> int64
//   - BOOL      -> bool
//   - UUID      -> uuid.UUID
//   - DATE      -> civil.Date
//   - TIMESTAMP -> time.Time (UTC)
//   - BYTES     -> []byte (raw decoded bytes; non-nil empty slice for "")
func ParseRowKeyTyped(encoded string, pkTypes []string) ([]any, error) {
	parts, err := ParseRowKey(encoded)
	if err != nil {
		return nil, err
	}
	if len(parts) != len(pkTypes) {
		return nil, fmt.Errorf("parse rowkey %q: got %d parts, want %d", encoded, len(parts), len(pkTypes))
	}

	vals := make([]any, len(parts))
	for i, raw := range parts {
		switch normalizeBaseType(pkTypes[i]) {
		case "STRING":
			vals[i] = raw
		case "INT64":
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("parse rowkey %q part %d as INT64: %w", encoded, i, err)
			}
			vals[i] = n
		case "BOOL":
			switch raw {
			case "true":
				vals[i] = true
			case "false":
				vals[i] = false
			default:
				return nil, fmt.Errorf("parse rowkey %q part %d as BOOL: invalid value %q", encoded, i, raw)
			}
		case "UUID":
			u, err := uuid.Parse(raw)
			if err != nil {
				return nil, fmt.Errorf("parse rowkey %q part %d as UUID: %w", encoded, i, err)
			}
			vals[i] = u
		case "DATE":
			d, err := civil.ParseDate(raw)
			if err != nil || !d.IsValid() {
				return nil, fmt.Errorf("parse rowkey %q part %d as DATE: invalid value %q", encoded, i, raw)
			}
			vals[i] = d
		case "TIMESTAMP":
			ts, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				return nil, fmt.Errorf("parse rowkey %q part %d as TIMESTAMP: %w", encoded, i, err)
			}
			vals[i] = ts.UTC()
		case "BYTES":
			b, err := decodeStrictStdBase64(raw)
			if err != nil {
				return nil, fmt.Errorf("parse rowkey %q part %d as BYTES: %w", encoded, i, err)
			}
			vals[i] = b
		default:
			return nil, fmt.Errorf("parse rowkey %q part %d: unsupported PK type %q", encoded, i, pkTypes[i])
		}
	}
	return vals, nil
}

// SpannerKey decodes a row key into a typed spanner.Key using pkTypes.
func SpannerKey(encoded string, pkTypes []string) (spanner.Key, error) {
	vals, err := ParseRowKeyTyped(encoded, pkTypes)
	if err != nil {
		return nil, err
	}
	return spanner.Key(vals), nil
}

func normalizeBaseType(spannerType string) string {
	t := strings.TrimSpace(strings.ToUpper(spannerType))
	if idx := strings.IndexAny(t, "(< "); idx != -1 {
		t = t[:idx]
	}
	return t
}
