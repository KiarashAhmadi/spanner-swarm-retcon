package guard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
)

// RuleStore abstracts Spanner access for the scheduled guard rule evaluator.
type RuleStore interface {
	ListEnabledRules(ctx context.Context) ([]Rule, error)
	QueryRuleSteps(ctx context.Context, query string) ([]RuleMatch, error)
	UpdateRuleLastRunAt(ctx context.Context, ruleName string, runAt time.Time) error
	MarkAlertNotified(ctx context.Context, alertID string, notifiedAt time.Time) error
}

// EvaluatorConfig configures an Evaluator.
type EvaluatorConfig struct {
	Notifier *Notifier
	Logger   *log.Logger
	Now      func() time.Time
}

// Evaluator loads enabled retcon.GuardRules, executes each due rule's SQL
// query in a single-use read-only transaction, posts triggers to the
// coordinator, and delivers alerts to configured channels.
type Evaluator struct {
	store    RuleStore
	client   TriggerClient
	notifier *Notifier
	logger   *log.Logger
	nowFn    func() time.Time
}

// NewEvaluator constructs an Evaluator.
func NewEvaluator(ruleStore RuleStore, client TriggerClient, cfg EvaluatorConfig) (*Evaluator, error) {
	if ruleStore == nil {
		return nil, errors.New("guard: rule store is required")
	}
	if client == nil {
		return nil, errors.New("guard: trigger client is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Evaluator{
		store:    ruleStore,
		client:   client,
		notifier: cfg.Notifier,
		logger:   logger,
		nowFn:    nowFn,
	}, nil
}

// RunOnce evaluates every enabled and due GuardRule once and returns a summary.
func (e *Evaluator) RunOnce(ctx context.Context) (*RunSummary, error) {
	rules, err := e.store.ListEnabledRules(ctx)
	if err != nil {
		return nil, fmt.Errorf("guard: list enabled rules: %w", err)
	}

	now := e.nowFn().UTC()
	summary := &RunSummary{
		RulesChecked: len(rules),
	}

	var evalErrs []error
	for _, rule := range rules {
		if ctx.Err() != nil {
			return summary, ctx.Err()
		}
		if !isRuleDue(rule, now) {
			summary.RulesSkippedNotDue++
			continue
		}

		mode, err := NormalizeMode(rule.Mode)
		if err != nil {
			summary.Errors = append(summary.Errors, fmt.Sprintf("rule %s: %v", rule.RuleName, err))
			evalErrs = append(evalErrs, fmt.Errorf("rule %s: %w", rule.RuleName, err))
			continue
		}

		matches, err := e.store.QueryRuleSteps(ctx, rule.Query)
		if err != nil {
			summary.Errors = append(summary.Errors, fmt.Sprintf("rule %s: %v", rule.RuleName, err))
			evalErrs = append(evalErrs, fmt.Errorf("rule %s: %w", rule.RuleName, err))
			continue
		}
		summary.RulesEvaluated++

		ruleHadTriggerErr := false
		for _, m := range matches {
			reason := strings.TrimSpace(m.Reason)
			if reason == "" {
				reason = fmt.Sprintf("guard rule breach: %s", rule.RuleName)
			}
			req := TriggerRequest{
				Source:    rule.RuleName,
				Mode:      ModeLower(mode),
				StepID:    m.StepID,
				Reason:    reason,
				DedupeKey: strings.TrimSpace(m.DedupeKey),
			}
			resp, err := e.client.Trigger(ctx, req)
			if err != nil {
				ruleHadTriggerErr = true
				summary.Errors = append(summary.Errors, fmt.Sprintf("rule %s step %s: %v", rule.RuleName, m.StepID, err))
				evalErrs = append(evalErrs, fmt.Errorf("rule %s step %s: %w", rule.RuleName, m.StepID, err))
				continue
			}

			if resp.Deduplicated {
				summary.TriggersDeduplicated++
			} else {
				summary.TriggersFired++
			}

			if len(rule.AlertChannels) > 0 && !resp.Notified {
				if e.notifier == nil {
					err := fmt.Errorf("rule %s step %s: alert channels configured (%v) but no notifier available", rule.RuleName, m.StepID, rule.AlertChannels)
					summary.Errors = append(summary.Errors, err.Error())
					evalErrs = append(evalErrs, err)
					continue
				}
				severity := SeverityMedium
				if mode == ModeContain {
					severity = SeverityHigh
				}
				payload := AlertPayloadFromTrigger(resp, reason, severity)
				if err := e.notifier.Notify(ctx, rule.AlertChannels, payload); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("rule %s step %s notify: %v", rule.RuleName, m.StepID, err))
					evalErrs = append(evalErrs, fmt.Errorf("rule %s step %s notify: %w", rule.RuleName, m.StepID, err))
					continue
				}
				summary.AlertsSent++
				if resp.AlertID != "" {
					if err := e.store.MarkAlertNotified(ctx, resp.AlertID, e.nowFn().UTC()); err != nil {
						summary.Errors = append(summary.Errors, fmt.Sprintf("rule %s step %s mark notified: %v", rule.RuleName, m.StepID, err))
						evalErrs = append(evalErrs, fmt.Errorf("rule %s step %s mark notified: %w", rule.RuleName, m.StepID, err))
					}
				}
			}
		}

		// Record LastRunAt when the rule query and triggers succeeded so a failed
		// coordinator call is retried on the next evaluation tick without waiting
		// a full interval.
		if !ruleHadTriggerErr {
			if err := e.store.UpdateRuleLastRunAt(ctx, rule.RuleName, e.nowFn().UTC()); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("rule %s update LastRunAt: %v", rule.RuleName, err))
				evalErrs = append(evalErrs, fmt.Errorf("rule %s update LastRunAt: %w", rule.RuleName, err))
			}
		}
	}

	if len(evalErrs) > 0 {
		return summary, errors.Join(evalErrs...)
	}
	return summary, nil
}

// RunLoop repeatedly runs RunOnce every pollInterval until ctx is canceled.
func (e *Evaluator) RunLoop(ctx context.Context, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		pollInterval = 15 * time.Second
	}
	for {
		summary, err := e.RunOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Printf("evaluation pass finished with errors: %v (checked=%d evaluated=%d fired=%d deduped=%d alerts=%d)",
				err, summary.RulesChecked, summary.RulesEvaluated, summary.TriggersFired, summary.TriggersDeduplicated, summary.AlertsSent)
		} else if summary != nil {
			e.logger.Printf("evaluation pass ok (checked=%d evaluated=%d skipped=%d fired=%d deduped=%d alerts=%d)",
				summary.RulesChecked, summary.RulesEvaluated, summary.RulesSkippedNotDue, summary.TriggersFired, summary.TriggersDeduplicated, summary.AlertsSent)
		}

		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func isRuleDue(r Rule, now time.Time) bool {
	if r.LastRunAt == nil || r.IntervalSeconds <= 0 {
		return true
	}
	elapsed := now.Sub(r.LastRunAt.UTC())
	return elapsed >= time.Duration(r.IntervalSeconds)*time.Second
}

// SpannerRuleStore implements RuleStore against Cloud Spanner.
type SpannerRuleStore struct {
	client *spanner.Client
}

// NewSpannerRuleStore constructs a Spanner-backed RuleStore.
func NewSpannerRuleStore(client *spanner.Client) (*SpannerRuleStore, error) {
	if client == nil {
		return nil, errors.New("guard: spanner client is required")
	}
	return &SpannerRuleStore{client: client}, nil
}

// ListEnabledRules loads all enabled rows from retcon.GuardRules.
func (s *SpannerRuleStore) ListEnabledRules(ctx context.Context) ([]Rule, error) {
	stmt := spanner.Statement{
		SQL: fmt.Sprintf(
			"SELECT RuleName, Query, IntervalSeconds, Mode, AlertChannels, Enabled, LastRunAt FROM %s WHERE Enabled = TRUE ORDER BY RuleName ASC",
			tableGuardRules,
		),
	}
	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, stmt)
	defer iter.Stop()

	var rules []Rule
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("guard: query GuardRules: %w", err)
		}
		var (
			r             Rule
			alertChannels []spanner.NullString
			lastRunAt     spanner.NullTime
		)
		if err := row.Columns(&r.RuleName, &r.Query, &r.IntervalSeconds, &r.Mode, &alertChannels, &r.Enabled, &lastRunAt); err != nil {
			return nil, fmt.Errorf("guard: scan GuardRules row: %w", err)
		}
		for _, ch := range alertChannels {
			if ch.Valid && strings.TrimSpace(ch.StringVal) != "" {
				r.AlertChannels = append(r.AlertChannels, strings.TrimSpace(ch.StringVal))
			}
		}
		if lastRunAt.Valid {
			t := lastRunAt.Time.UTC()
			r.LastRunAt = &t
		}
		rules = append(rules, r)
	}
	return rules, nil
}

// QueryRuleSteps runs a GuardRules SQL query in a single-use read-only
// transaction and extracts distinct non-empty StepId values (plus optional
// Reason and DedupeKey columns if returned by the query).
func (s *SpannerRuleStore) QueryRuleSteps(ctx context.Context, query string) ([]RuleMatch, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, fmt.Errorf("%w: empty SQL query", ErrInvalidRuleQuery)
	}

	iter := s.client.Single().WithTimestampBound(spanner.StrongRead()).Query(ctx, spanner.Statement{SQL: query})
	defer iter.Stop()

	var (
		matches       []RuleMatch
		seen          = make(map[string]bool)
		checkedSchema bool
		stepColName   string
		reasonColName string
		dedupeColName string
	)

	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("guard: execute rule query: %w", err)
		}

		if !checkedSchema {
			for _, col := range row.ColumnNames() {
				switch {
				case col == "StepId" || (stepColName == "" && strings.EqualFold(col, "StepId")):
					stepColName = col
				case col == "Reason" || (reasonColName == "" && strings.EqualFold(col, "Reason")):
					reasonColName = col
				case col == "DedupeKey" || (dedupeColName == "" && strings.EqualFold(col, "DedupeKey")):
					dedupeColName = col
				}
			}
			if stepColName == "" {
				return nil, fmt.Errorf("%w: query result missing required StepId column (got %v)", ErrInvalidRuleQuery, row.ColumnNames())
			}
			checkedSchema = true
		}

		var stepID spanner.NullString
		if err := row.ColumnByName(stepColName, &stepID); err != nil {
			return nil, fmt.Errorf("%w: read StepId column: %v", ErrInvalidRuleQuery, err)
		}
		if !stepID.Valid || strings.TrimSpace(stepID.StringVal) == "" {
			continue
		}
		id := strings.TrimSpace(stepID.StringVal)

		var reason, dedupeKey string
		if reasonColName != "" {
			var ns spanner.NullString
			if err := row.ColumnByName(reasonColName, &ns); err == nil && ns.Valid {
				reason = strings.TrimSpace(ns.StringVal)
			}
		}
		if dedupeColName != "" {
			var ns spanner.NullString
			if err := row.ColumnByName(dedupeColName, &ns); err == nil && ns.Valid {
				dedupeKey = strings.TrimSpace(ns.StringVal)
			}
		}

		key := id + "\x00" + dedupeKey
		if seen[key] {
			continue
		}
		seen[key] = true
		matches = append(matches, RuleMatch{
			StepID:    id,
			Reason:    reason,
			DedupeKey: dedupeKey,
		})
	}

	return matches, nil
}

// UpdateRuleLastRunAt records LastRunAt on retcon.GuardRules.
func (s *SpannerRuleStore) UpdateRuleLastRunAt(ctx context.Context, ruleName string, runAt time.Time) error {
	ts := runAt.UTC()
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.UpdateMap(tableGuardRules, map[string]any{
				"RuleName":  ruleName,
				"LastRunAt": ts,
			}),
		})
	})
	if err != nil {
		return fmt.Errorf("guard: update GuardRules LastRunAt for %q: %w", ruleName, err)
	}
	return nil
}

// MarkAlertNotified updates retcon.Alerts.NotifiedAt for alertID.
func (s *SpannerRuleStore) MarkAlertNotified(ctx context.Context, alertID string, notifiedAt time.Time) error {
	if alertID == "" {
		return nil
	}
	ts := notifiedAt.UTC()
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		return txn.BufferWrite([]*spanner.Mutation{
			spanner.UpdateMap(tableAlerts, map[string]any{
				"AlertId":    alertID,
				"NotifiedAt": ts,
			}),
		})
	})
	if err != nil {
		return fmt.Errorf("guard: mark alert %s notified: %w", alertID, err)
	}
	return nil
}
