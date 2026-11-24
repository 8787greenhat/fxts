// Package repo is the only place that talks to Postgres, and it implements
// exec.Applier: batch applies plus a one-at-a-time apply with precise diagnosis.
//
// Every write path is a conditional statement whose guard is re-checked by
// PostgreSQL after the row lock is acquired. That is what makes the close-once
// and quota guards correct at READ COMMITTED, which is why no transaction here
// asks for a stronger isolation level. See
// docs/adr/0002-postgres-is-the-serialization-point.md.
package repo

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"sort"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/metrics"
	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
)

//go:embed schema.sql
var schema string

// ApplyTimeout bounds one batch transaction. A transaction that cannot finish
// inside this window is rolled back and drained, so the bound is what keeps a
// hung statement from holding a partition worker indefinitely.
const ApplyTimeout = 5 * time.Second

// DB is the Postgres side of the service.
type DB struct {
	pool *pgxpool.Pool

	// acquireWaits is the pool's cumulative wait count at the last metrics tick.
	// Only the metrics goroutine reads and writes it.
	acquireWaits int64
}

// Open connects the pool and applies schema.sql. Startup fails on a database it
// cannot reach or cannot make correct: there is no point serving a trading service
// whose ledger is unavailable.
func Open(ctx context.Context, url string, maxConns int) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("repo: parse DATABASE_URL: %w", err)
	}
	cfg.MaxConns = int32(maxConns)
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("repo: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("repo: ping: %w", err)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("repo: apply schema: %w", err)
	}
	return &DB{pool: pool}, nil
}

func (d *DB) Close() { d.pool.Close() }

// ObservePool publishes pgx pool state so DB_MAX_CONNS can be tuned against what
// the workers actually want. A pool pinned at `max` while the wait counter climbs
// is the signal to raise it, or to shrink the number of partition workers.
//
// pgx reports waits as a cumulative count, so the delta since the last tick is
// what goes into our counter. Only the metrics ticker calls this, so the previous
// value needs no lock.
func (d *DB) ObservePool() {
	s := d.pool.Stat()
	metrics.DBConnections.WithLabelValues("used").Set(float64(s.AcquiredConns()))
	metrics.DBConnections.WithLabelValues("idle").Set(float64(s.IdleConns()))
	metrics.DBConnections.WithLabelValues("max").Set(float64(s.MaxConns()))

	total := s.EmptyAcquireCount()
	if total > d.acquireWaits {
		metrics.DBAcquireWaits.Add(float64(total - d.acquireWaits))
		d.acquireWaits = total
	}
}

// withTx runs fn in one transaction bounded by ApplyTimeout: commit when fn
// succeeds, rollback otherwise. The deadline belongs to the transaction, so it is
// released here rather than by whichever caller forgot to cancel it.
//
// A transaction that is rolled back tells us nothing about which item was at
// fault, so callers that need per-item answers use oneTx instead.
func (d *DB) withTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	tctx, cancel := context.WithTimeout(ctx, ApplyTimeout)
	defer cancel()

	tx, err := d.pool.BeginTx(tctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	if err := fn(tctx, tx); err != nil {
		_ = tx.Rollback(tctx)
		return err
	}
	return tx.Commit(tctx)
}

// oneTx is the single-command form: the outcome is the answer whether or not the
// transaction commits, and only a durable OK is worth committing. A refusal or a
// failure rolls back, which releases the row locks the diagnosis needed.
func (d *DB) oneTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) (exec.Outcome, error)) (exec.Outcome, error) {
	tctx, cancel := context.WithTimeout(ctx, ApplyTimeout)
	defer cancel()

	tx, err := d.pool.BeginTx(tctx, pgx.TxOptions{})
	if err != nil {
		return exec.Outcome{}, err
	}
	outcome, err := fn(tctx, tx)
	if err != nil || outcome.Status != model.StatusOK {
		_ = tx.Rollback(tctx)
		return outcome, err
	}
	return outcome, tx.Commit(tctx)
}

// accountIDs returns the distinct accounts a batch touches, sorted. Sorted order is
// the deadlock rule: every transaction locks the rows it needs in the same order, so
// a batch and a one-at-a-time drain cannot take the same rows in opposite orders.
// See docs/adr/0002.
func accountIDs(items []exec.Item) []uuid.UUID {
	return distinctIDs(items, func(it exec.Item) uuid.UUID { return it.Account })
}

// orderIDs returns the distinct orders a batch touches, sorted, for the same reason.
func orderIDs(items []exec.Item) []uuid.UUID {
	return distinctIDs(items, func(it exec.Item) uuid.UUID { return it.OrderID })
}

func distinctIDs(items []exec.Item, id func(exec.Item) uuid.UUID) []uuid.UUID {
	seen := make(map[uuid.UUID]bool, len(items))
	out := make([]uuid.UUID, 0, len(items))
	for _, it := range items {
		i := id(it)
		if !seen[i] {
			seen[i] = true
			out = append(out, i)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Compare(out[j]) < 0 })
	return out
}

// moneyPair is the post-state a guarded UPDATE returned: what a row holds after this
// transaction wrote it, which is what an OK event reports.
type moneyPair struct {
	Balance money.Money
	Quota   money.Money
}

// moneyPairFrom reads the two numerics back. A NULL means the query shape is wrong,
// not that the value is zero.
func moneyPairFrom(balance, quota pgtype.Numeric) (moneyPair, error) {
	if !balance.Valid || !quota.Valid {
		return moneyPair{}, errors.New("repo: expected two numerics, got a NULL")
	}
	b, err := money.FromNumeric(balance)
	if err != nil {
		return moneyPair{}, err
	}
	q, err := money.FromNumeric(quota)
	if err != nil {
		return moneyPair{}, err
	}
	return moneyPair{Balance: b, Quota: q}, nil
}

// uuidArg is how an id crosses the wire. pgx has no codec for the standard
// library's uuid.UUID — it is a named [16]byte, not [16]byte — so ids go as
// pgtype.UUID: the same sixteen bytes, in binary, with no cast for PostgreSQL to
// perform and no string to parse on the way back.
func uuidArg(u uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: [16]byte(u), Valid: true}
}

// uuidArgs is the batch form, for the `= ANY($1)` lookups that touch every account
// or order in a flush with one statement.
func uuidArgs(us []uuid.UUID) []pgtype.UUID {
	out := make([]pgtype.UUID, len(us))
	for i, u := range us {
		out[i] = uuidArg(u)
	}
	return out
}

// uuidOf reads an id back. Every id column read here is NOT NULL, so there is no
// NULL case to handle.
func uuidOf(u pgtype.UUID) uuid.UUID { return uuid.UUID(u.Bytes) }
