// Package metrics is the service's operational surface: what a batch looked like,
// why commands were refused, and how full the queues are.
//
// Every name is fxts_trading_<metric>, built through the shared module's naming
// convention (docs/adr/fxts_common/0007): the family namespace means one dashboard
// can select the whole system, and the service in the name means two services never
// publish the same gauge about different things. What is declared here is trading's
// alone — no other service has a batch, a drain path, or a pgx pool.
//
// The reject counter split by error_code is the primary signal: it is what tells
// you whether batch rollbacks are ordinary business noise or a real fault.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/kurotail/fxts/backend/fxts_common/metrics"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// Registry is what the debug server exposes at /metrics.
var Registry = metrics.NewRegistry()

// name prefixes a metric this service declares with fxts_trading_.
func name(metric string) string { return metrics.Name("trading", metric) }

var (
	BatchSize = promauto.With(Registry).NewHistogram(prometheus.HistogramOpts{
		Name:    name("batch_size"),
		Help:    "Commands resolved per batch transaction.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 10),
	})
	BatchAge = promauto.With(Registry).NewHistogram(prometheus.HistogramOpts{
		Name:    name("batch_age_seconds"),
		Help:    "How long a batch waited for its flush trigger.",
		Buckets: []float64{0.0005, 0.001, 0.002, 0.005, 0.01, 0.05, 0.1},
	})
	TxDuration = promauto.With(Registry).NewHistogram(prometheus.HistogramOpts{
		Name:    name("tx_duration_seconds"),
		Help:    "Wall time of one batch transaction, including retries.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
	})
	BatchRollbacks = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("batch_rollbacks_total"),
		Help: "Batch transactions rolled back and replayed one by one.",
	})
	DrainItems = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("drain_items_total"),
		Help: "Commands resolved through the one-by-one drain path.",
	})
	InfraRetries = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("infra_retries_total"),
		Help: "Batch or item retries against infrastructure errors.",
	})
	InfraFailures = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("infra_failures_total"),
		Help: "Commands reported FAILED after exhausting retries.",
	})
	Rejections = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("rejections_total"),
		Help: "Commands refused, by error_code; one increment per answer published.",
	}, []string{"code"})
	Accepted = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("accepted_total"),
		Help: "Commands committed to Postgres, by command_type.",
	}, []string{"command_type"})
	ProduceFailures = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("produce_failures_total"),
		Help: "fx.trades publishes that failed and were dropped.",
	})
	DLQPublished = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("dlq_published_total"),
		Help: "Poison messages dead-lettered, by topic.",
	}, []string{"topic"})
	QueueDepth = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("queue_depth"),
		Help: "Messages buffered in a partition worker, by topic.",
	}, []string{"topic"})
	QuoteSymbols = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("quote_symbols"),
		Help: "Symbols with a live quote in the cache.",
	})
	QuoteDiscarded = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("quote_discarded_total"),
		Help: "Quote entries discarded as not-newer-or-invalid.",
	})
	DBConnections = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("db_connections"),
		Help: "pgx pool state: used, idle, max.",
	}, []string{"state"})
	// DBAcquireWaits is cumulative: any growth at all means the pool was the
	// bottleneck at that moment, which is what tells you DB_MAX_CONNS is too low
	// for the number of partition workers running.
	DBAcquireWaits = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("db_acquire_waits_total"),
		Help: "Pool acquisitions that had to wait for a connection.",
	})
	// CommitStampFailures counts commit_at stamps that never landed. The rows they
	// stamped are durable and answered either way, so this is a measurement gap
	// rather than a money problem: it reads as commit_at IS NULL in orders and
	// closes, and any growth here means the stamps are being lost (docs/adr/fxts_trading/0018).
	CommitStampFailures = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("commit_stamps_failed_total"),
		Help: "Rows whose post-commit commit_at stamp did not reach Postgres.",
	})
	// CommandLatency is the end-to-end age of a command: broker publish time to
	// the moment its status event was produced. It is the number the SLO is
	// written against, and it includes queue lag, which no in-process timing can
	// show you.
	CommandLatency = promauto.With(Registry).NewHistogram(prometheus.HistogramOpts{
		Name:    name("command_latency_seconds"),
		Help:    "Publish time to fx.trades publish, for accepted commands.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 1, 5},
	})
)

// ObserveReject counts a rejection under its code. Called where the answer is built,
// never where a price lookup failed: a command can be priced three times and answered
// once, and this counter is read as refusals per command.
func ObserveReject(code wire.Code) { Rejections.WithLabelValues(string(code)).Inc() }

// ObserveAccept counts an accepted command under its type.
func ObserveAccept(commandType wire.CommandType) {
	Accepted.WithLabelValues(string(commandType)).Inc()
}
