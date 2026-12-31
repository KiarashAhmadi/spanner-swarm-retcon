package replay

import (
	"sort"
)

// HandoffCandidate represents a handoff consumed by a contaminated step.
type HandoffCandidate struct {
	HandoffID        string
	SenderStepID     string
	ConsumedByStepID string
	ToAgent          string
	PayloadJSON      string
}

// ReplayedHandoff describes one original handoff and its replay handoff.
type ReplayedHandoff struct {
	OriginalHandoffID string `json:"original_handoff_id"`
	NewHandoffID      string `json:"new_handoff_id"`
	ToAgent           string `json:"to_agent"`
	AlreadyExisted    bool   `json:"already_existed"`
}

// ReplayResult summarizes a healing replay invocation.
type ReplayResult struct {
	IncidentID string            `json:"incident_id"`
	StepID     string            `json:"step_id,omitempty"`
	Replayed   []ReplayedHandoff `json:"replayed"`
}

// SelectReplayCandidates filters handoffs consumed by contaminated steps according to docs/contracts.md, "Healing replay":
//   - ConsumedByStepID must be inside coneSteps.
//   - SenderStepID must be outside coneSteps (legitimate external work).
//   - Handoff consumed by flaggedStepID is excluded unless includeRoot is true.
//
// Results are deduplicated by HandoffID and returned in deterministic ascending HandoffID order.
func SelectReplayCandidates(
	flaggedStepID string,
	coneSteps map[string]bool,
	consumed []HandoffCandidate,
	includeRoot bool,
) []HandoffCandidate {
	seen := make(map[string]bool, len(consumed))
	out := make([]HandoffCandidate, 0, len(consumed))
	for _, h := range consumed {
		if h.HandoffID == "" || seen[h.HandoffID] {
			continue
		}
		if !coneSteps[h.ConsumedByStepID] {
			continue
		}
		if coneSteps[h.SenderStepID] {
			continue
		}
		if !includeRoot && h.ConsumedByStepID == flaggedStepID {
			continue
		}
		seen[h.HandoffID] = true
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].HandoffID < out[j].HandoffID
	})
	return out
}
