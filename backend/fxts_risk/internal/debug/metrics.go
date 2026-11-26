package debug

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"fxts_risk/internal/model"
)

// Registry is what /metrics exposes. It is a registry of its own rather than
// prometheus' default one, so the set published here is exactly the set declared
// below.
var Registry = prometheus.NewRegistry()

// Every name is prefixed fxts_risk_ so both services in this family publish under
// one fxts_ namespace without colliding.
//
// There are no per-account or per-symbol labels anywhere. The account view is the
// whole book, and a label per account would make /metrics the thing that runs out
// of memory — which is a worse failure than not knowing which account drifted.
var (
	QuoteSymbols = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_quote_symbols",
		Help: "Symbols with a quote held, fresh or not.",
	})
	// QuoteAgeSeconds is the age of the stalest held quote. It climbs before any
	// account becomes Unpriced, so it is the earliest warning that the feed has
	// gone quiet.
	QuoteAgeSeconds = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_quote_age_seconds",
		Help: "Age of the oldest quote held, in seconds.",
	})

	AccountsCached = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_accounts_cached",
		Help: "Accounts in the in-memory view.",
	})
	// AccountsUnpriced is one of the three ways this service fails quietly: an
	// account holding a symbol with no fresh price is undecided, and being
	// undecided looks a lot like being safe.
	AccountsUnpriced = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_accounts_unpriced",
		Help: "Accounts held but not decided, for want of a fresh price.",
	})
	AccountsEvaluated = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_accounts_evaluated",
		Help: "Accounts decided on the last evaluation pass.",
	})
	AccountsBelowThreshold = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_accounts_below_threshold",
		Help: "Accounts at or below the stop-out level on the last pass.",
	})

	ClosePublished = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: "fxts_risk_close_published_total",
		Help: "FORCE_CLOSE commands published.",
	})
	// ClosePending is the second quiet failure: closes asked for and not yet
	// answered. Held flat for a while with refusals at zero means trading is not
	// answering.
	ClosePending = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_close_pending",
		Help: "Closes asked for and not yet answered.",
	})
	CloseRefusals = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: "fxts_risk_close_refusals_total",
		Help: "FORCE_CLOSE refusals from trading, by error_code.",
	}, []string{"code"})
	CloseAttemptsExhausted = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: "fxts_risk_close_attempts_exhausted_total",
		Help: "Closes released after exhausting CLOSE_MAX_ATTEMPTS, to be re-decided.",
	})
	// CloseClockFaults counts refusals that mean a clock is wrong: a process
	// running ahead has every close refused FUTURE_TIMESTAMP, and nothing else
	// here looks broken.
	CloseClockFaults = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: "fxts_risk_close_clock_faults_total",
		Help: "Refusals caused by clock disagreement, STALE_COMMAND or FUTURE_TIMESTAMP.",
	})

	StateDrift = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: "fxts_risk_state_drift_total",
		Help: "Accounts whose quota did not match balance minus used margin at a reconcile.",
	})
	SyncFailures = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: "fxts_risk_sync_failures_total",
		Help: "Reconcile reads that failed, leaving the view held from the last one.",
	})

	// ConsumerLag is the third quiet failure: a lagging fx.trades consumer stops
	// hearing about closes while the view keeps deciding from what it last knew.
	ConsumerLag = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: "fxts_risk_consumer_lag",
		Help: "Records behind the high watermark, by topic.",
	}, []string{"topic"})

	QueueDepth = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: "fxts_risk_queue_depth",
		Help: "Quote batches buffered for the evaluation loop.",
	})
	EvaluateDuration = promauto.With(Registry).NewHistogram(prometheus.HistogramOpts{
		Name:    "fxts_risk_evaluate_duration_seconds",
		Help:    "One evaluation pass, including the publish it produces.",
		Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
	})
)

// ObserveRefusal counts a trading refusal under its code, and counts a clock
// disagreement a second time under its own name: a process running ahead of trading
// has every close refused FUTURE_TIMESTAMP while nothing else here looks broken, so
// the refusals counter alone would read as a market problem.
func ObserveRefusal(code model.Code) {
	CloseRefusals.WithLabelValues(string(code)).Inc()
	if code.ClockFault() {
		CloseClockFaults.Inc()
	}
}
