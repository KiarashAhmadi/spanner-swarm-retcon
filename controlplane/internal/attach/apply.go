package attach

import (
	"context"
	"fmt"
	"strings"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/migrate"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// CountQueueMessages returns the number of currently queued rows in
// retcon_HandoffQueue and retcon_ActionQueue (skipping queues that do not exist).
func CountQueueMessages(ctx context.Context, client *spanner.Client, report *InspectReport) (QueueCounts, error) {
	var counts QueueCounts
	if report == nil || len(report.Retcon.ExistingQueues) == 0 {
		return counts, nil
	}
	if client == nil {
		return counts, fmt.Errorf("count queue messages: spanner client is required")
	}
	existing := toStringSet(report.Retcon.ExistingQueues)
	if existing[store.QueueHandoff] {
		n, err := countTableRows(ctx, client, store.QueueHandoff)
		if err != nil {
			return counts, err
		}
		counts.HandoffQueue = n
	}
	if existing[store.QueueAction] {
		n, err := countTableRows(ctx, client, store.QueueAction)
		if err != nil {
			return counts, err
		}
		counts.ActionQueue = n
	}
	return counts, nil
}

func countTableRows(ctx context.Context, client *spanner.Client, tableName string) (int64, error) {
	quoted, err := store.QuoteTableName(tableName)
	if err != nil {
		return 0, err
	}
	iter := client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{
		SQL: "SELECT COUNT(*) FROM " + quoted,
	})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		return 0, fmt.Errorf("count %s: %w", tableName, err)
	}
	var n int64
	if err := row.Columns(&n); err != nil {
		return 0, fmt.Errorf("scan %s count: %w", tableName, err)
	}
	return n, nil
}

// ApplyAttach executes an AttachPlan against the target Spanner database:
// first applying DDL batches, then upserting rows in retcon.TrackedTables.
func ApplyAttach(ctx context.Context, project, instanceID, databaseID string, plan *AttachPlan) error {
	if plan == nil || plan.IsNoop() {
		return nil
	}
	batches := plan.DDLBatches
	if len(batches) == 0 && len(plan.DDL) > 0 {
		batches = [][]string{plan.DDL}
	}
	for _, batch := range batches {
		if len(batch) == 0 {
			continue
		}
		if err := migrate.UpdateDatabaseDDL(ctx, project, instanceID, databaseID, batch); err != nil {
			return fmt.Errorf("apply attach ddl: %w", err)
		}
	}

	if len(plan.Upserts) > 0 {
		dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instanceID, databaseID)
		client, err := spanner.NewClient(ctx, dbName)
		if err != nil {
			return fmt.Errorf("apply attach open spanner client: %w", err)
		}
		defer client.Close()

		muts := make([]*spanner.Mutation, len(plan.Upserts))
		for i, u := range plan.Upserts {
			muts[i] = spanner.InsertOrUpdate(
				store.TableTrackedTables,
				[]string{"TableName", "TrackingMode", "AttachedAt"},
				[]any{u.TableName, u.TrackingMode, spanner.CommitTimestamp},
			)
		}
		if _, err := client.Apply(ctx, muts); err != nil {
			return fmt.Errorf("apply attach upsert %s: %w", store.TableTrackedTables, err)
		}
	}
	return nil
}

// ApplyDetach executes a DetachPlan against the target Spanner database.
// For per-table detach, any ALTER CHANGE STREAM batch runs first, then rows are
// deleted from retcon.TrackedTables, then any DROP COLUMN batch runs.
func ApplyDetach(ctx context.Context, project, instanceID, databaseID string, plan *DetachPlan) error {
	if plan == nil || plan.IsNoop() {
		return nil
	}
	batches := plan.DDLBatches
	if len(batches) == 0 && len(plan.DDL) > 0 {
		batches = [][]string{plan.DDL}
	}

	deletedTracked := len(plan.DeleteTrackedTables) == 0
	deleteTracked := func() error {
		if deletedTracked {
			return nil
		}
		dbName := fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instanceID, databaseID)
		client, err := spanner.NewClient(ctx, dbName)
		if err != nil {
			return fmt.Errorf("apply detach open spanner client: %w", err)
		}
		defer client.Close()

		keys := make([]spanner.KeySet, len(plan.DeleteTrackedTables))
		for i, name := range plan.DeleteTrackedTables {
			keys[i] = spanner.Key{name}
		}
		if _, err := client.Apply(ctx, []*spanner.Mutation{
			spanner.Delete(store.TableTrackedTables, spanner.KeySets(keys...)),
		}); err != nil {
			return fmt.Errorf("apply detach delete %s: %w", store.TableTrackedTables, err)
		}
		deletedTracked = true
		return nil
	}

	for _, batch := range batches {
		if len(batch) == 0 {
			continue
		}
		isDropColumnBatch := strings.Contains(strings.ToUpper(batch[0]), "DROP COLUMN")
		if isDropColumnBatch && !deletedTracked {
			if err := deleteTracked(); err != nil {
				return err
			}
		}
		if err := migrate.UpdateDatabaseDDL(ctx, project, instanceID, databaseID, batch); err != nil {
			return fmt.Errorf("apply detach ddl: %w", err)
		}
	}
	if !deletedTracked {
		if err := deleteTracked(); err != nil {
			return err
		}
	}
	return nil
}

// ApplyUpgrade executes an additive UpgradePlan against the target Spanner
// database via UpdateDatabaseDdl.
func ApplyUpgrade(ctx context.Context, project, instanceID, databaseID string, plan *UpgradePlan) error {
	if plan == nil || plan.IsNoop() {
		return nil
	}
	batches := plan.DDLBatches
	if len(batches) == 0 && len(plan.DDL) > 0 {
		batches = [][]string{plan.DDL}
	}
	for _, batch := range batches {
		if len(batch) == 0 {
			continue
		}
		if err := migrate.UpdateDatabaseDDL(ctx, project, instanceID, databaseID, batch); err != nil {
			return fmt.Errorf("apply upgrade ddl: %w", err)
		}
	}
	return nil
}
