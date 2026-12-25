package escrow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

// ClaimedAction holds the action metadata needed to invoke an external sink
// outside the Spanner read-write transaction.
type ClaimedAction struct {
	ActionID   string
	StepID     string
	ActionType string
	Payload    json.RawMessage
	SendingAt  time.Time
}

// Store abstracts the Spanner queue and transaction operations required by
// Dispatcher so the dispatch state machine can be tested both offline and
// against a real Cloud Spanner instance.
type Store interface {
	// Receive streams ready ActionIDs from ActionQueue using a strong read for
	// up to maxDuration, calling onAction for each received action ID.
	Receive(ctx context.Context, maxDuration string, onAction func(ctx context.Context, actionID string) error) error

	// ClaimAction runs one read-write transaction checking that the action is
	// PENDING, HoldUntil <= CURRENT_TIMESTAMP(), and the source step is CLEAN.
	// If eligible, it transitions the action to SENDING with SendingAt set to
	// PENDING_COMMIT_TIMESTAMP() and acks/deletes the ActionQueue message.
	ClaimAction(ctx context.Context, actionID string) (*ClaimedAction, ClaimDecision, error)

	// MarkSent runs one read-write transaction after sink delivery succeeds:
	// if still SENDING, sets Status='SENT' and SentAt; if already
	// COMPENSATION_REQUIRED, preserves COMPENSATION_REQUIRED and sets SentAt.
	MarkSent(ctx context.Context, actionID string) error

	// ListStuckSending returns actions in SENDING whose SendingAt is older than
	// olderThan relative to Spanner CURRENT_TIMESTAMP().
	ListStuckSending(ctx context.Context, olderThan time.Duration) ([]ClaimedAction, error)
}

// Config configures a Dispatcher instance.
type Config struct {
	ReceiveDuration  string
	StuckThreshold   time.Duration
	SweepInterval    time.Duration
	ReconnectBackoff time.Duration
	Logger           *log.Logger
}

func (c Config) withDefaults() Config {
	if c.ReceiveDuration == "" {
		c.ReceiveDuration = DefaultReceiveDuration
	}
	if c.StuckThreshold <= 0 {
		c.StuckThreshold = DefaultStuckThreshold
	}
	if c.SweepInterval <= 0 {
		c.SweepInterval = DefaultSweepInterval
	}
	if c.ReconnectBackoff <= 0 {
		c.ReconnectBackoff = time.Second
	}
	if c.Logger == nil {
		c.Logger = log.Default()
	}
	return c
}

// Dispatcher consumes ActionQueue, gates dispatch on hold window and clean
// lineage (I9), invokes an external Sink outside Spanner transactions, and
// runs a periodic crash-recovery sweeper for actions stuck in SENDING (D10).
type Dispatcher struct {
	store Store
	sink  Sink
	cfg   Config
}

// NewDispatcher constructs a Dispatcher.
func NewDispatcher(store Store, sink Sink, cfg Config) (*Dispatcher, error) {
	if store == nil {
		return nil, fmt.Errorf("escrow store is required")
	}
	if sink == nil {
		return nil, fmt.Errorf("escrow sink is required")
	}
	return &Dispatcher{
		store: store,
		sink:  sink,
		cfg:   cfg.withDefaults(),
	}, nil
}

// ProcessAction executes the full transactional claim -> external send ->
// transactional mark-sent protocol for one action ID.
func (d *Dispatcher) ProcessAction(ctx context.Context, actionID string) (ClaimDecision, error) {
	claimed, decision, err := d.store.ClaimAction(ctx, actionID)
	if err != nil {
		return decision, fmt.Errorf("claim action %s: %w", actionID, err)
	}
	if decision != ClaimProceed || claimed == nil {
		return decision, nil
	}
	if err := d.deliverClaimed(ctx, *claimed); err != nil {
		return decision, err
	}
	return decision, nil
}

// deliverClaimed invokes the external sink outside any Spanner transaction and
// then records SentAt (and Status='SENT' unless containment moved it to
// COMPENSATION_REQUIRED).
func (d *Dispatcher) deliverClaimed(ctx context.Context, action ClaimedAction) error {
	req := DispatchRequest{
		ActionID:   action.ActionID,
		ActionType: action.ActionType,
		StepID:     action.StepID,
		Payload:    action.Payload,
	}
	if err := d.sink.Send(ctx, req); err != nil {
		return fmt.Errorf("send action %s: %w", action.ActionID, err)
	}
	if err := d.store.MarkSent(ctx, action.ActionID); err != nil {
		return fmt.Errorf("mark action %s sent: %w", action.ActionID, err)
	}
	return nil
}

// SweepStuck scans for actions stuck in SENDING beyond StuckThreshold and
// re-delivers them using the same ActionID as Idempotency-Key (D10, I9).
// Returns the number of actions successfully re-delivered and marked sent.
func (d *Dispatcher) SweepStuck(ctx context.Context) (int, error) {
	stuck, err := d.store.ListStuckSending(ctx, d.cfg.StuckThreshold)
	if err != nil {
		return 0, fmt.Errorf("list stuck sending actions: %w", err)
	}
	var firstErr error
	delivered := 0
	for _, action := range stuck {
		if ctx.Err() != nil {
			return delivered, ctx.Err()
		}
		if err := d.deliverClaimed(ctx, action); err != nil {
			d.cfg.Logger.Printf("escrow sweeper: retry action %s failed: %v", action.ActionID, err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		delivered++
	}
	return delivered, firstErr
}

// Run loops consuming ActionQueue and sweeping stuck SENDING actions until ctx
// is canceled.
func (d *Dispatcher) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		d.runSweeper(ctx)
	}()

	defer wg.Wait()

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := d.store.Receive(ctx, d.cfg.ReceiveDuration, func(cbCtx context.Context, actionID string) error {
			if _, pErr := d.ProcessAction(cbCtx, actionID); pErr != nil {
				d.cfg.Logger.Printf("escrow dispatcher: action %s error: %v", actionID, pErr)
			}
			return nil
		})
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return ctx.Err()
			}
			d.cfg.Logger.Printf("escrow dispatcher: receive loop reconnecting after error: %v", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d.cfg.ReconnectBackoff):
			}
		}
	}
}

func (d *Dispatcher) runSweeper(ctx context.Context) {
	ticker := time.NewTicker(d.cfg.SweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := d.SweepStuck(ctx); err != nil && ctx.Err() == nil {
				d.cfg.Logger.Printf("escrow sweeper: %v", err)
			}
		}
	}
}
