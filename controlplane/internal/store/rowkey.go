package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"cloud.google.com/go/spanner"
)

// RowKey encodes primary-key parts in primary-key ordinal order as a compact JSON
// array of strings with no HTML escaping and no extra whitespace.
// Only STRING and INT64 primary-key values are supported.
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
	default:
		return "", fmt.Errorf("unsupported primary-key type %T (only STRING and INT64 are supported)", part)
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

// ParseRowKeyTyped decodes a row key and converts each part to string or int64
// according to pkTypes (each entry must be "STRING" or "INT64", or a Spanner type
// prefix such as "STRING(64)").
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
