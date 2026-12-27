package escrow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// HoldRule is one payload-aware dynamic escrow rule stored in
// retcon.EscrowPolicies.HoldRules (M7.3, I9).
type HoldRule struct {
	Path            string          `json:"path"`
	Op              string          `json:"op"`
	Value           json.RawMessage `json:"value"`
	HoldSeconds     int64           `json:"hold_seconds"`
	RequireApproval bool            `json:"require_approval"`
}

// HoldEvaluation is the aggregated outcome of evaluating a policy's base
// HoldSeconds and HoldRules against an action payload.
type HoldEvaluation struct {
	HoldSeconds     int64
	RequireApproval bool
}

// ParseHoldRules decodes a JSON array of HoldRule entries (or returns nil for
// empty / null input).
func ParseHoldRules(raw json.RawMessage) ([]HoldRule, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var rules []HoldRule
	if err := json.Unmarshal(trimmed, &rules); err != nil {
		return nil, fmt.Errorf("parse hold_rules: %w", err)
	}
	return rules, nil
}

// EvaluateHoldRules evaluates all matching rules against payload, returning the
// largest matching hold_seconds (never less than baseHoldSeconds) and whether
// any matching rule requires operator approval (I9).
//
// Semantics match sdk/src/retcon/committer.py::evaluate_hold_rules and are
// cross-checked against schema/hold_rule_vectors.json.
func EvaluateHoldRules(baseHoldSeconds int64, rules []HoldRule, payload json.RawMessage) HoldEvaluation {
	effective := baseHoldSeconds
	if effective < 0 {
		effective = 0
	}
	res := HoldEvaluation{
		HoldSeconds:     effective,
		RequireApproval: false,
	}
	if len(rules) == 0 {
		return res
	}

	root, err := decodeJSONValue(payload)
	if err != nil {
		root = nil
	}

	for _, rule := range rules {
		if matchHoldRule(rule, root) {
			if rule.HoldSeconds > res.HoldSeconds {
				res.HoldSeconds = rule.HoldSeconds
			}
			if rule.RequireApproval {
				res.RequireApproval = true
			}
		}
	}
	return res
}

func decodeJSONValue(raw json.RawMessage) (any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

func lookupPayloadPath(root any, path string) (any, bool) {
	if path == "" {
		return nil, false
	}
	segments := strings.Split(path, ".")
	cur := root
	for _, seg := range segments {
		if seg == "" {
			return nil, false
		}
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			if !isNonNegDigits(seg) {
				return nil, false
			}
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, false
			}
			cur = node[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

func isNonNegDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func matchHoldRule(rule HoldRule, root any) bool {
	if rule.Path == "" || rule.Op == "" {
		return false
	}
	ruleVal, err := decodeJSONValue(rule.Value)
	if err != nil {
		return false
	}

	fieldVal, exists := lookupPayloadPath(root, rule.Path)
	if rule.Op == "exists" {
		want, ok := ruleVal.(bool)
		if !ok {
			return false
		}
		return exists == want
	}

	if !exists {
		return false
	}

	switch rule.Op {
	case ">", ">=", "<", "<=":
		lhs, ok1 := toBigRat(fieldVal)
		rhs, ok2 := toBigRat(ruleVal)
		if !ok1 || !ok2 {
			return false
		}
		cmp := lhs.Cmp(rhs)
		switch rule.Op {
		case ">":
			return cmp > 0
		case ">=":
			return cmp >= 0
		case "<":
			return cmp < 0
		case "<=":
			return cmp <= 0
		}
	case "==":
		return jsonValuesEqual(fieldVal, ruleVal)
	case "!=":
		return !jsonValuesEqual(fieldVal, ruleVal)
	case "in":
		list, ok := ruleVal.([]any)
		if !ok {
			return false
		}
		for _, item := range list {
			if jsonValuesEqual(fieldVal, item) {
				return true
			}
		}
		return false
	case "not_in":
		list, ok := ruleVal.([]any)
		if !ok {
			return false
		}
		for _, item := range list {
			if jsonValuesEqual(fieldVal, item) {
				return false
			}
		}
		return true
	}
	return false
}

func toBigRat(v any) (*big.Rat, bool) {
	switch n := v.(type) {
	case json.Number:
		r, ok := new(big.Rat).SetString(n.String())
		return r, ok
	case int:
		return big.NewRat(int64(n), 1), true
	case int64:
		return big.NewRat(n, 1), true
	case float64:
		r := new(big.Rat).SetFloat64(n)
		return r, r != nil
	default:
		return nil, false
	}
}

func jsonValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if ra, okA := toBigRat(a); okA {
		rb, okB := toBigRat(b)
		if !okB {
			return false
		}
		return ra.Cmp(rb) == 0
	}
	if _, okB := toBigRat(b); okB {
		return false
	}
	switch va := a.(type) {
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case []any:
		vb, ok := b.([]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for i := range va {
			if !jsonValuesEqual(va[i], vb[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		vb, ok := b.(map[string]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for k, v := range va {
			other, exists := vb[k]
			if !exists || !jsonValuesEqual(v, other) {
				return false
			}
		}
		return true
	default:
		return false
	}
}
