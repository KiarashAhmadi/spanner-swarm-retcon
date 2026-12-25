package replay

import (
	"reflect"
	"testing"
)

func TestSelectReplayCandidates(t *testing.T) {
	cone := map[string]bool{
		"step-root":  true,
		"step-child": true,
		"step-leaf":  true,
	}

	consumed := []HandoffCandidate{
		{
			HandoffID:        "h-root",
			SenderStepID:     "step-external-0",
			ConsumedByStepID: "step-root",
			ToAgent:          "agent-7",
			PayloadJSON:      `{"ticket":"t0"}`,
		},
		{
			HandoffID:        "h-internal",
			SenderStepID:     "step-root",
			ConsumedByStepID: "step-child",
			ToAgent:          "agent-8",
			PayloadJSON:      `{"msg":"poison"}`,
		},
		{
			HandoffID:        "h-legit-b",
			SenderStepID:     "step-external-2",
			ConsumedByStepID: "step-leaf",
			ToAgent:          "agent-9",
			PayloadJSON:      `{"ticket":"t2"}`,
		},
		{
			HandoffID:        "h-legit-a",
			SenderStepID:     "step-external-1",
			ConsumedByStepID: "step-child",
			ToAgent:          "agent-8",
			PayloadJSON:      `{"ticket":"t1"}`,
		},
		// Duplicate entry should be deduplicated.
		{
			HandoffID:        "h-legit-a",
			SenderStepID:     "step-external-1",
			ConsumedByStepID: "step-child",
			ToAgent:          "agent-8",
			PayloadJSON:      `{"ticket":"t1"}`,
		},
		// Consumed by a step outside the cone should be ignored.
		{
			HandoffID:        "h-outside",
			SenderStepID:     "step-external-3",
			ConsumedByStepID: "step-healthy",
			ToAgent:          "agent-10",
			PayloadJSON:      `{"ticket":"t3"}`,
		},
	}

	gotExcludeRoot := SelectReplayCandidates("step-root", cone, consumed, false)
	wantExcludeRoot := []string{"h-legit-a", "h-legit-b"}
	if ids := candidateIDs(gotExcludeRoot); !reflect.DeepEqual(ids, wantExcludeRoot) {
		t.Fatalf("includeRoot=false got %v, want %v", ids, wantExcludeRoot)
	}

	gotIncludeRoot := SelectReplayCandidates("step-root", cone, consumed, true)
	wantIncludeRoot := []string{"h-legit-a", "h-legit-b", "h-root"}
	if ids := candidateIDs(gotIncludeRoot); !reflect.DeepEqual(ids, wantIncludeRoot) {
		t.Fatalf("includeRoot=true got %v, want %v", ids, wantIncludeRoot)
	}
}

func candidateIDs(cs []HandoffCandidate) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.HandoffID
	}
	return out
}
