package exec

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"fxts_trading/internal/model"
)

// ErrRollback says a batch transaction was rolled back because a guard refused
// something in it. It is not an infrastructure error: the batch is replayed one
// item at a time so each command gets its own precise reason, and no retry is
// attempted.
var ErrRollback = errors.New("exec: batch rolled back")

// QuoteAt looks up a price at a given instant. It returns a model.Reject when
// there is no quote (NO_QUOTE) or the newest one is too old (QUOTE_STALE), so the
// caller can answer with the right error code rather than a generic failure.
//
// The instant is passed in because a close must be priced at the moment its
// transaction runs, not at the moment the message arrived: pricing from a
// snapshot held across a queue would credit a price that had already moved.
type QuoteAt func(symbol string, now time.Time) (model.Quote, error)

// Applier is the database side of the engine. internal/repo implements it; tests
// implement it with fakes.
//
// Batch methods are all-or-nothing. They return ErrRollback when any item's guard
// fails (account missing or deleted, quota insufficient, order not open), because
// a rolled-back batch has told us nothing about which item was at fault.
type Applier interface {
	ApplyPlace(ctx context.Context, items []Item) ([]Outcome, error)
	ApplyClose(ctx context.Context, items []Item, at QuoteAt) ([]Outcome, error)
	ApplyAccount(ctx context.Context, items []Item) ([]Outcome, error)

	// ApplyOne runs a single command in its own transaction and diagnoses the
	// exact reason it failed, including the idempotent-replay cases: a duplicate
	// order_id or close_id that matches the stored row is reported as OK, because
	// the original command already succeeded.
	ApplyOne(ctx context.Context, item Item, at QuoteAt) (Outcome, error)
}

// InfraCodes are PostgreSQL SQLSTATEs that mean our infrastructure rather than
// the caller: serialization and deadlock conflicts, connection and resource
// failures, cancelled statements. Any other PgError is a constraint or a data
// problem, which retrying cannot fix.
var InfraCodes = map[string]bool{
	"40001": true, // serialization_failure
	"40P01": true, // deadlock_detected
	"08000": true, // connection_exception
	"08003": true, // connection_closed
	"08006": true, // connection_failure
	"53000": true, // resource_failure
	"53101": true, // too_many_connections
	"53200": true, // out_of_memory
	"53400": true, // too_many_configurations
	"55P03": true, // lock_not_available
	"57014": true, // query_canceled
	"57P01": true, // admin_shutdown
	"57P02": true, // crash
	"57P03": true, // crash
	"58000": true, // system_error
}

// IsInfra reports whether an error is worth retrying.
func IsInfra(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return InfraCodes[pgErr.Code]
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	// context.Canceled means we are shutting down: report it as infrastructure so
	// the item is not acked and the broker hands it to whoever owns the partition
	// next, instead of us answering it with a bogus FAILED event.
	return errors.Is(err, context.Canceled)
}
