package risk

import (
	"context"
	"fmt"
	"time"

	"fxts_risk/internal/debug"
	"fxts_risk/internal/logger"
	"fxts_risk/internal/state"
)

// maxLoggedDrift bounds the drift lines written by one reconcile. A book that
// drifts everywhere is one cause, not ten thousand findings.
const maxLoggedDrift = 20

// applySnapshot installs a reconcile's snapshot as truth, then decides the whole
// book against it.
//
// A failed read leaves the view alone. That is not caution — it is the only
// behaviour that keeps watching: a database outage must not stop the price feed
// from deciding accounts it already knows about, and the retry loop keeps asking.
// The gap this leaves is bounded by SYNC_INTERVAL, because the next reconcile
// replaces everything.
//
// The full evaluation pass after a successful read is the point of a reconcile: it
// re-decides accounts no quote batch touched, which covers an event this process
// missed and a position that opened while the consumer was rebalancing.
func (e *Engine) applySnapshot(res snapshotResult) {
	if res.err != nil {
		debug.SyncFailures.Inc()
		logger.L.Warn("reconcile failed, keeping the view from the last one",
			"err", res.err, "accounts_held", e.view.Count())
		return
	}

	start := res.at
	drift := e.view.Replace(res.snap)
	if len(drift) > 0 {
		debug.StateDrift.Add(float64(len(drift)))
		e.logDrift(drift)
	}
	logger.L.Info("reconcile",
		"accounts", e.view.Count(),
		"open_positions", len(res.snap.Orders),
		"drift", len(drift))

	verdicts := e.decide(e.view.Accounts(), start)
	planned := e.plan(verdicts, start)

	var publishErr error
	if len(planned) > 0 {
		if e.stopping.Load() {
			publishErr = errStopping
		} else {
			// Its own context: the pass context here is the loop's, and a
			// shutdown that arrives mid-publish should stop emitting rather than
			// strand a burst already built.
			publishErr = e.publish(context.Background(), planned, start)
		}
	}
	e.report(verdicts, planned, publishErr, 0, 0, start, time.Since(e.now()))
}

// logDrift reports accounts whose quota does not match balance minus used margin.
//
// It is reported and never repaired: this service has no write path, and the
// invariant is trading's to maintain. Quota never decides a stop-out — Margin
// Level is Equity over Used Margin — so drift cannot cause a wrong close. It is a
// signal that something elsewhere in the family is not holding its own invariant.
func (e *Engine) logDrift(drift []state.Drift) {
	lines := make([]string, 0, maxLoggedDrift)
	for i, d := range drift {
		if i == maxLoggedDrift {
			lines = append(lines, fmt.Sprintf("…and %d more", len(drift)-maxLoggedDrift))
			break
		}
		lines = append(lines, fmt.Sprintf("%s expected %s actual %s",
			d.Account, d.Expected.StringFixed(10), d.Actual.StringFixed(10)))
	}
	logger.L.Warn("quota does not match balance minus used margin",
		"accounts", len(drift), "drift", lines)
}

// ObserveMetrics sets the gauges no pass writes: cache size and age, queue depth,
func (e *Engine) ObserveMetrics(now time.Time) {
	debug.QuoteSymbols.Set(float64(e.cache.Held()))
	debug.QuoteAgeSeconds.Set(e.cache.OldestAge(now).Seconds())
	debug.QueueDepth.Set(float64(len(e.quoteReqs)))
	debug.ClosePending.Set(float64(e.view.PendingCount()))
	debug.AccountsCached.Set(float64(e.view.Count()))
	for topic, lag := range e.Lag() {
		debug.ConsumerLag.WithLabelValues(topic).Set(float64(lag))
	}
}
