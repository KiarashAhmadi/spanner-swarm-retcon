package dashboard

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

var validIdentRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

var validIncidentPhases = map[string]bool{
	store.IncidentPhaseFlagged:    true,
	store.IncidentPhaseContaining: true,
	store.IncidentPhaseContained:  true,
	store.IncidentPhaseResolving:  true,
	store.IncidentPhaseReview:     true,
	store.IncidentPhaseResolved:   true,
}

var validStepKinds = map[string]bool{
	store.StepKindAgent:  true,
	store.StepKindHuman:  true,
	store.StepKindRetcon: true,
	store.StepKindImport: true,
}

var validStepStatuses = map[string]bool{
	store.StepStatusClean:       true,
	store.StepStatusQuarantined: true,
}

// NormalizePage validates and bounds pagination parameters.
// A zero limit defaults to DefaultLimit (50); limits above MaxLimit (200) are capped.
// Negative limit or offset returns ErrInvalidInput.
func NormalizePage(p Page) (Page, error) {
	if p.Limit < 0 {
		return Page{}, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	if p.Limit == 0 {
		p.Limit = DefaultLimit
	}
	if p.Limit > MaxLimit {
		p.Limit = MaxLimit
	}
	if p.Offset < 0 {
		return Page{}, fmt.Errorf("%w: offset must be non-negative", ErrInvalidInput)
	}
	return p, nil
}

// NormalizeLineageOptions validates and caps lineage traversal options.
func NormalizeLineageOptions(opts LineageOptions) (LineageOptions, error) {
	dir := strings.TrimSpace(strings.ToLower(opts.Direction))
	if dir == "" {
		dir = DirectionBoth
	}
	switch dir {
	case DirectionBoth, DirectionForward, DirectionUpstream:
	default:
		return LineageOptions{}, fmt.Errorf("%w: invalid direction %q (want both, forward, or upstream)", ErrInvalidInput, opts.Direction)
	}

	maxDepth := opts.MaxDepth
	if !opts.HasMaxDepth && maxDepth == 0 {
		maxDepth = DefaultMaxDepth
	}
	if maxDepth < 0 {
		return LineageOptions{}, fmt.Errorf("%w: max_depth must be non-negative", ErrInvalidInput)
	}
	if maxDepth > MaxLineageDepth {
		maxDepth = MaxLineageDepth
	}

	maxNodes := opts.MaxNodes
	if maxNodes == 0 {
		maxNodes = DefaultMaxNodes
	}
	if maxNodes < 0 {
		return LineageOptions{}, fmt.Errorf("%w: max_nodes must be positive", ErrInvalidInput)
	}
	if maxNodes > MaxLineageNodes {
		maxNodes = MaxLineageNodes
	}

	return LineageOptions{
		Direction:   dir,
		MaxDepth:    maxDepth,
		MaxNodes:    maxNodes,
		HasMaxDepth: true,
	}, nil
}

// ValidateIncidentPhase checks that phase is either empty or a valid Incidents.Phase.
func ValidateIncidentPhase(phase string) error {
	if phase == "" {
		return nil
	}
	if !validIncidentPhases[phase] {
		return fmt.Errorf("%w: invalid incident phase %q", ErrInvalidInput, phase)
	}
	return nil
}

// ValidateStepFilter checks that optional kind and status values match schema constraints.
func ValidateStepFilter(f StepFilter) error {
	if f.Kind != "" && !validStepKinds[f.Kind] {
		return fmt.Errorf("%w: invalid step kind %q", ErrInvalidInput, f.Kind)
	}
	if f.Status != "" && !validStepStatuses[f.Status] {
		return fmt.Errorf("%w: invalid step status %q", ErrInvalidInput, f.Status)
	}
	return nil
}

// IsValidIdent reports whether s is a safe unquoted GoogleSQL identifier.
func IsValidIdent(s string) bool {
	return validIdentRe.MatchString(s)
}

// QuoteIdent validates and backtick-quotes a Spanner SQL identifier.
// Callers must additionally validate table names against store.LoadCatalog.
func QuoteIdent(name string) (string, error) {
	if !IsValidIdent(name) {
		return "", fmt.Errorf("%w: unsafe SQL identifier %q", ErrInvalidInput, name)
	}
	return "`" + name + "`", nil
}

// IsValidTableName reports whether s is a valid canonical Spanner table name
// ("table" or "schema.table").
func IsValidTableName(s string) bool {
	return store.IsValidTableName(s)
}

// QuoteTableName validates and backtick-quotes each segment of a canonical
// Spanner table name (e.g. `Entities` or `app`.`Assets`).
// Callers must additionally validate table names against store.LoadCatalog.
func QuoteTableName(name string) (string, error) {
	quoted, err := store.QuoteTableName(name)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return quoted, nil
}

// IsVectorColumn reports whether a Spanner column type is ARRAY<FLOAT32> or ARRAY<FLOAT64>
// (with or without a vector_length annotation).
func IsVectorColumn(col store.Column) bool {
	t := strings.ToUpper(strings.ReplaceAll(col.SpannerType, " ", ""))
	return strings.HasPrefix(t, "ARRAY<FLOAT32>") || strings.HasPrefix(t, "ARRAY<FLOAT64>")
}

// ParseCommitTimestamp parses an RFC3339 / RFC3339Nano timestamp and normalizes it to UTC.
func ParseCommitTimestamp(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, fmt.Errorf("%w: commit_ts is required", ErrInvalidInput)
	}
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid commit_ts %q (want RFC3339/RFC3339Nano): %v", ErrInvalidInput, raw, err)
	}
	return ts.UTC(), nil
}

// ValidateDiffTimestamp rejects commit timestamps that are zero or strictly in
// the future relative to asOf (a strong-read Spanner snapshot timestamp),
// preventing spanner.ReadTimestamp from blocking until TrueTime reaches commitTs.
func ValidateDiffTimestamp(commitTs, asOf time.Time) error {
	if commitTs.IsZero() {
		return fmt.Errorf("%w: commit_ts is required", ErrInvalidInput)
	}
	if !asOf.IsZero() && commitTs.UTC().After(asOf.UTC()) {
		return fmt.Errorf("%w: commit_ts %s is in the future", ErrInvalidInput, commitTs.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

// ComputeLagSeconds returns non-negative watermark lag in seconds rounded to
// millisecond precision. Finished partitions return 0.
func ComputeLagSeconds(asOf, watermark time.Time, state string) float64 {
	if state == store.StreamStateFinished {
		return 0
	}
	lag := asOf.UTC().Sub(watermark.UTC()).Seconds()
	if lag <= 0 {
		return 0
	}
	return math.Round(lag*1000) / 1000
}

func paginate[T any](items []T, page Page) (trimmed []T, hasMore bool, nextOffset int) {
	if items == nil {
		items = []T{}
	}
	if len(items) > page.Limit {
		return items[:page.Limit], true, page.Offset + page.Limit
	}
	return items, false, page.Offset + len(items)
}

func chunkStrings(in []string, size int) [][]string {
	if len(in) == 0 {
		return nil
	}
	if size <= 0 || len(in) <= size {
		return [][]string{in}
	}
	out := make([][]string, 0, (len(in)+size-1)/size)
	for start := 0; start < len(in); start += size {
		end := start + size
		if end > len(in) {
			end = len(in)
		}
		out = append(out, in[start:end])
	}
	return out
}
