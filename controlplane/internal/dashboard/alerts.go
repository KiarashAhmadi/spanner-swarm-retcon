package dashboard

import (
	"context"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// AlertSummary describes one row from retcon.Alerts returned by GET /v1/alerts.
type AlertSummary struct {
	AlertID        string     `json:"alert_id"`
	Kind           string     `json:"kind"`
	Severity       string     `json:"severity"`
	Table          string     `json:"table,omitempty"`
	RowKey         string     `json:"row_key,omitempty"`
	CommitTs       *time.Time `json:"commit_ts,omitempty"`
	IncidentID     string     `json:"incident_id,omitempty"`
	StepID         string     `json:"step_id,omitempty"`
	TransactionTag string     `json:"transaction_tag,omitempty"`
	Source         string     `json:"source,omitempty"`
	Detail         any        `json:"detail,omitempty"`
	NotifiedAt     *time.Time `json:"notified_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
}

// AlertFilter filters GET /v1/alerts.
type AlertFilter struct {
	Kind string
	Page Page
}

// AlertList is returned by GET /v1/alerts.
type AlertList struct {
	Alerts     []AlertSummary `json:"alerts"`
	HasMore    bool           `json:"has_more"`
	NextOffset int            `json:"next_offset"`
}

// ValidateAlertKind validates an optional alert kind filter.
func ValidateAlertKind(kind string) error {
	switch kind {
	case "", store.AlertKindQuarantinedRowMutated, store.AlertKindGuardBreach:
		return nil
	default:
		return fmt.Errorf("%w: invalid alert kind %q", ErrInvalidInput, kind)
	}
}

// ListAlerts returns a paginated list of alerts from retcon.Alerts ordered by
// CreatedAt DESC, AlertId DESC using a single-use strong read.
func (s *Service) ListAlerts(ctx context.Context, filter AlertFilter) (*AlertList, error) {
	if err := ValidateAlertKind(filter.Kind); err != nil {
		return nil, err
	}
	page, err := NormalizePage(filter.Page)
	if err != nil {
		return nil, err
	}

	ro, err := s.newStrongSingle()
	if err != nil {
		return nil, err
	}
	defer ro.Close()

	var (
		sqlBuf strings.Builder
		params = map[string]any{
			"fetchLimit": int64(page.Limit + 1),
			"offset":     int64(page.Offset),
		}
	)
	sqlBuf.WriteString(`SELECT AlertId, Kind, Severity, TableName, RowKey, CommitTs, IncidentId, StepId, TransactionTag, Source, Detail, NotifiedAt, CreatedAt
	                    FROM retcon.Alerts`)
	if filter.Kind != "" {
		sqlBuf.WriteString(" WHERE Kind = @kind")
		params["kind"] = filter.Kind
	}
	sqlBuf.WriteString(" ORDER BY CreatedAt DESC, AlertId DESC LIMIT @fetchLimit OFFSET @offset")

	iter := ro.Query(ctx, spanner.Statement{SQL: sqlBuf.String(), Params: params})
	defer iter.Stop()

	items := []AlertSummary{}
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list alerts: %w", err)
		}
		var (
			a          AlertSummary
			tableName  spanner.NullString
			rowKey     spanner.NullString
			commitTs   spanner.NullTime
			incidentID spanner.NullString
			stepID     spanner.NullString
			txTag      spanner.NullString
			source     spanner.NullString
			detail     spanner.NullJSON
			notifiedAt spanner.NullTime
		)
		if err := row.Columns(
			&a.AlertID, &a.Kind, &a.Severity,
			&tableName, &rowKey, &commitTs,
			&incidentID, &stepID, &txTag, &source,
			&detail, &notifiedAt, &a.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan alert: %w", err)
		}
		a.CreatedAt = a.CreatedAt.UTC()
		if tableName.Valid {
			a.Table = tableName.StringVal
		}
		if rowKey.Valid {
			a.RowKey = rowKey.StringVal
		}
		if commitTs.Valid {
			t := commitTs.Time.UTC()
			a.CommitTs = &t
		}
		if incidentID.Valid {
			a.IncidentID = incidentID.StringVal
		}
		if stepID.Valid {
			a.StepID = stepID.StringVal
		}
		if txTag.Valid {
			a.TransactionTag = txTag.StringVal
		}
		if source.Valid {
			a.Source = source.StringVal
		}
		if detail.Valid {
			a.Detail = detail.Value
		}
		if notifiedAt.Valid {
			t := notifiedAt.Time.UTC()
			a.NotifiedAt = &t
		}
		items = append(items, a)
	}

	trimmed, hasMore, nextOffset := paginate(items, page)
	return &AlertList{
		Alerts:     trimmed,
		HasMore:    hasMore,
		NextOffset: nextOffset,
	}, nil
}
