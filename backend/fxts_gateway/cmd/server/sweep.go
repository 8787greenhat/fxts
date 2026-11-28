package main

import (
	"context"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

const (
	// sweepGrace is how long after expiry a row waits before it is purged. A
	// refresh token is still accepted for one second past its exp, and the
	// cutoff is this process's clock, so deleting earlier could evict the row
	// under a token a client is about to refresh.
	sweepGrace = 5 * time.Second

	// sweepBatch and sweepMaxBatches bound one tick: it purges at most
	// sweepBatch * sweepMaxBatches rows and the rest wait for the next tick.
	sweepBatch      = 1000
	sweepMaxBatches = 50
)

// tokenSweeper is the persistence the sweep needs. *repo.Tokens implements it.
type tokenSweeper interface {
	PurgeExpired(ctx context.Context, cutoff time.Time, limit int) (int, error)
}

// runTokenSweep purges expired refresh tokens every interval, starting
// immediately so a process that restarts more often than interval still sweeps.
// It stops when ctx is cancelled and then closes done, which is how main joins
// it before closing the connection pool.
func runTokenSweep(ctx context.Context, sweeper tokenSweeper, interval time.Duration, done chan<- struct{}) {
	defer close(done)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	purge(ctx, sweeper)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			purge(ctx, sweeper)
		}
	}
}

// purge drains expired tokens in bounded batches. A failed batch is a warning,
// not a fault: the next tick is a fresh attempt, and a database that is down is
// already visible in the request logs.
func purge(ctx context.Context, sweeper tokenSweeper) {
	start := time.Now()
	cutoff := time.Now().Add(-sweepGrace)
	rows, batches := 0, 0

	for batches < sweepMaxBatches {
		if ctx.Err() != nil {
			break // shutting down: the rest waits for a process that is not leaving
		}
		// Each batch gets the budget of an in-flight request, and survives the
		// cancellation that ends the loop, so SIGTERM cannot abort a DELETE
		// half-way. Checking ctx before starting a batch is what bounds the
		// shutdown wait to the one batch already running.
		batchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		deleted, err := sweeper.PurgeExpired(batchCtx, cutoff, sweepBatch)
		cancel()
		if err != nil {
			logger.L.Warn("sweep: cannot purge expired refresh tokens",
				"error", err.Error(), "rows", rows, "batches", batches)
			return
		}
		rows += deleted
		batches++
		if deleted < sweepBatch {
			break // drained
		}
	}

	if rows == 0 {
		logger.L.Debug("sweep: no expired refresh tokens")
		return
	}
	logger.L.Info("sweep: purged expired refresh tokens",
		"rows", rows, "batches", batches, "duration", time.Since(start))
	if batches == sweepMaxBatches {
		logger.L.Warn("sweep: batch cap reached, more may remain until the next tick",
			"rows", rows, "batches", batches)
	}
}
