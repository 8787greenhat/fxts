// Package metrics is this service's operational surface: what it can decide, what
// it decided, and what it asked trading to close.
//
// Every name is fxts_risk_<metric>, built through the shared module's naming
// convention (fxts_common/docs/adr/0007), over a registry from the same package.
// What is declared here is risk's alone — no other service holds the whole book,
// prices positions, or waits for a close it asked for.
//
// The three counters that matter are the ones for the ways this service fails
// quietly: accounts held but not decided for want of a price, closes asked for and
// never answered, and a lagging fx.trades consumer. Each looks like a calm market
// from the outside, which is why they are gauges with help text rather than
// incidental numbers.
//
// There are no per-account or per-symbol labels anywhere. The account view is the
// whole book, and a label per account would make /metrics the thing that runs out of
// memory — a worse failure than not knowing which account drifted.
package metrics

import (
	"github.com/kurotail/fxts/backend/fxts_common/metrics"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Registry is what /metrics exposes.
var Registry = metrics.NewRegistry()

// name prefixes a metric this service declares with fxts_risk_.
func name(metric string) string { return metrics.Name("risk", metric) }

var (
	QuoteSymbols = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("quote_symbols"),
		Help: "Symbols with a quote held, fresh or not.",
	})
	// QuoteAgeSeconds is the age of the stalest held quote. It climbs before any
	// account becomes Unpriced, so it is the earliest warning that the feed has
	// gone quiet.
	QuoteAgeSeconds = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("quote_age_seconds"),
		Help: "Age of the oldest quote held, in seconds.",
	})

	AccountsCached = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("accounts_cached"),
		Help: "Accounts in the in-memory view.",
	})
	// AccountsUnpriced is one of the three ways this service fails quietly: an
	// account holding a symbol with no fresh price is undecided, and being
	// undecided looks a lot like being safe.
	AccountsUnpriced = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("accounts_unpriced"),
		Help: "Accounts held but not decided, for want of a fresh price.",
	})
	AccountsEvaluated = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("accounts_evaluated"),
		Help: "Accounts decided on the last evaluation pass.",
	})
	AccountsBelowThreshold = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("accounts_below_threshold"),
		Help: "Accounts at or below the stop-out level on the last pass.",
	})

	ClosePublished = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("close_published_total"),
		Help: "FORCE_CLOSE commands published.",
	})
	// ClosePending is the second quiet failure: closes asked for and not yet
	// answered. Held flat for a while with refusals at zero means trading is not
	// answering.
	ClosePending = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("close_pending"),
		Help: "Closes asked for and not yet answered.",
	})
	CloseRefusals = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("close_refusals_total"),
		Help: "FORCE_CLOSE refusals from trading, by error_code.",
	}, []string{"code"})
	CloseAttemptsExhausted = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("close_attempts_exhausted_total"),
		Help: "Closes released after exhausting CLOSE_MAX_ATTEMPTS, to be re-decided.",
	})
	// CloseClockFaults counts refusals that mean a clock is wrong: a process
	// running ahead has every close refused FUTURE_TIMESTAMP, and nothing else
	// here looks broken.
	CloseClockFaults = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("close_clock_faults_total"),
		Help: "Refusals caused by clock disagreement, STALE_COMMAND or FUTURE_TIMESTAMP.",
	})

	StateDrift = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("state_drift_total"),
		Help: "Accounts whose quota did not match balance minus used margin at a reconcile.",
	})
	SyncFailures = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("sync_failures_total"),
		Help: "Reconcile reads that failed, leaving the view held from the last one.",
	})
	// DecodeFailures is what a message the contract refused costs this service.
	// It is not applied and not dead-lettered, so without a counter the only sign
	// of a producer writing a field nobody can read is a warning line an operator
	// has to be watching.
	DecodeFailures = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("decode_failures_total"),
		Help: "Messages on fx.quotes or fx.trades the wire contract refused, skipped rather than applied.",
	})

	// ConsumerLag is the third quiet failure: a lagging fx.trades consumer stops
	// hearing about closes while the view keeps deciding from what it last knew.
	ConsumerLag = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("consumer_lag"),
		Help: "Records behind the high watermark, by topic.",
	}, []string{"topic"})

	QueueDepth = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("queue_depth"),
		Help: "Quote batches buffered for the evaluation loop.",
	})
	EvaluateDuration = promauto.With(Registry).NewHistogram(prometheus.HistogramOpts{
		Name:    name("evaluate_duration_seconds"),
		Help:    "One evaluation pass, including the publish it produces.",
		Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
	})
)

// ObserveRefusal counts a trading refusal under its code, and counts a clock
// disagreement a second time under its own name: a process running ahead of trading
// has every close refused FUTURE_TIMESTAMP while nothing else here looks broken, so
// the refusals counter alone would read as a market problem.
func ObserveRefusal(code wire.Code) {
	CloseRefusals.WithLabelValues(string(code)).Inc()
	if code.ClockFault() {
		CloseClockFaults.Inc()
	}
}
