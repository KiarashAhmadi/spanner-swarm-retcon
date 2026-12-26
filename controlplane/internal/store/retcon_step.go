package store

import (
	"crypto/sha256"
	"encoding/binary"

	"cloud.google.com/go/spanner"
)

// Write describes a single business-table write recorded in RowWrites for a RETCON step.
type Write struct {
	TableName string
	RowKey    string
	Op        string // OpInsert | OpUpdate | OpDelete
}

// RetconStep returns mutations inserting a Kind='RETCON' step authored by the reserved
// 'retcon' agent (D7) along with its interleaved RowWrites rows.
//
// TurnSeq is derived deterministically from stepID (63-bit positive hash) so multiple
// RETCON transactions sharing the same runID (e.g. an incident ID) never collide on the
// unique AgentStepsByConversation(AgentId, RunId, TurnSeq) index.
func RetconStep(stepID, runID string, writes []Write) []*spanner.Mutation {
	if runID == "" {
		runID = stepID
	}

	muts := make([]*spanner.Mutation, 0, 1+len(writes))
	muts = append(muts, spanner.Insert(
		TableAgentSteps,
		[]string{"StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"},
		[]any{
			stepID,
			RetconAgentID,
			runID,
			turnSeqForStep(stepID),
			StepKindRetcon,
			spanner.CommitTimestamp,
			StepStatusClean,
		},
	))

	for _, w := range writes {
		muts = append(muts, spanner.Insert(
			TableRowWrites,
			[]string{"StepId", "TableName", "RowKey", "Op", "CommitTs"},
			[]any{
				stepID,
				w.TableName,
				w.RowKey,
				w.Op,
				spanner.CommitTimestamp,
			},
		))
	}

	return muts
}

// RowHeadUpsert returns a mutation upserting the latest writer step metadata for
// a sidecar-tracked business row in retcon.RowHeads.
func RowHeadUpsert(tableName, rowKey, stepID string) *spanner.Mutation {
	return spanner.InsertOrUpdate(
		TableRowHeads,
		[]string{"TableName", "RowKey", "LastStepId", "LastCommitTs"},
		[]any{tableName, rowKey, stepID, spanner.CommitTimestamp},
	)
}

// RowHeadDelete returns a mutation removing the retcon.RowHeads row for a
// deleted sidecar-tracked business row.
func RowHeadDelete(tableName, rowKey string) *spanner.Mutation {
	return spanner.Delete(TableRowHeads, spanner.Key{tableName, rowKey})
}

func turnSeqForStep(stepID string) int64 {
	sum := sha256.Sum256([]byte(stepID))
	v := int64(binary.BigEndian.Uint64(sum[:8]) & 0x7fffffffffffffff)
	if v == 0 {
		return 1
	}
	return v
}
