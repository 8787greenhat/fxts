// Package metrics is this service's operational surface: what it publishes, what
// it refuses, and what its two live streams are actually doing.
//
// Every name is fxts_gateway_<metric>, built through the shared module's naming
// convention (docs/adr/fxts_common/0007), over a registry from the same package.
// What is declared here is the gateway's alone — no other service holds sockets
// open, drops a frame because one client stopped reading, or reads two databases.
//
// The three counters that matter are the ones for the ways this service fails
// quietly: a stream slot ceiling nobody can see from outside, frames dropped to a
// slow client while the topic keeps moving, and a consumer that stopped being
// handed messages. Each looks like a healthy deployment from the outside, which is
// why they are gauges and counters with help text rather than incidental numbers.
//
// What nginx already counts is not counted here: response codes per endpoint are
// visible to the proxy that terminates them. These are the decisions only this
// process can see — that a socket was too slow, that a message on a topic was not
// a message it could use, that a command the caller was told "pending" for never
// reached the broker.
//
// There are no per-user, per-account or per-symbol labels anywhere. A gateway runs
// thousands of sockets and accounts, and a label per one of them would make
// /metrics the thing that runs out of memory — a worse failure than not knowing
// which client drifted.
package metrics

import (
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Registry is what /metrics exposes.
var Registry = metrics.NewRegistry()

// name prefixes a metric this service declares with fxts_gateway_.
func name(metric string) string { return metrics.Name("gateway", metric) }

var (
	// Commands, by type and by whether the broker took them. A publish that failed
	// is a caller that was told nothing about the outcome (docs/adr/fxts_gateway/0003), so the
	// only honest answer about it is a count beside the one that succeeded.
	CommandsPublished = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("commands_published_total"),
		Help: "Commands published, by type and outcome.",
	}, []string{"type", "outcome"})

	// The POST /orders ceiling: a refusal here is a client publishing commands
	// another service executes with money behind them.
	RateLimitRejections = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("order_rate_rejections_total"),
		Help: "POST /orders requests refused by the per-user ceiling.",
	})

	// An upgrade refused at the door. The reason is the answer the caller got, so
	// the ceiling being reached is distinguishable from one user asking too often
	// and from a process on its way out.
	StreamRejections = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("stream_rejections_total"),
		Help: "Stream upgrades refused, by reason.",
	}, []string{"reason"})

	// The streams themselves: how many are open, and how much of the ceiling is
	// spent. Without these, "how close is WS_MAX_CONNECTIONS?" is a guess, and the
	// ceiling is the thing that refuses upgrades with 503.
	StreamsOpen = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("streams_open"),
		Help: "Open streams, by endpoint.",
	}, []string{"stream"})
	StreamSlotsUsed = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("stream_slots_used"),
		Help: "Connection slots spent, of stream_slots_max.",
	})
	StreamSlotsMax = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("stream_slots_max"),
		Help: "The ceiling on open streams in this process.",
	})

	// A slow client costs it a dropped frame and nothing else: the consumer never
	// waits for a socket. Per stream, because "one client is too slow" and "every
	// client is too slow" are different problems that the closing log lines cannot
	// tell apart.
	FramesDropped = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("frames_dropped_total"),
		Help: "Frames dropped because a connection had stopped reading, by stream.",
	}, []string{"stream"})

	// Messages the two topics handed this process, and the ones it could not use.
	// A refused message is a warn line today, so a producer changing its format is
	// visible only as a flood of identical lines rather than as a rate.
	MessagesReceived = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("messages_received_total"),
		Help: "Messages received from the streamed topics.",
	}, []string{"topic"})
	MessagesRefused = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: name("messages_refused_total"),
		Help: "Messages received that this service refused to forward, by topic.",
	}, []string{"topic"})
	// Events the duplicate ring quieted. It is a redelivery counter, not a ledger:
	// seeing it climb says the broker is handing the same message twice, which the
	// ring exists to make harmless (docs/adr/fxts_gateway/0008).
	EventsDuplicated = promauto.With(Registry).NewCounter(prometheus.CounterOpts{
		Name: name("events_duplicated_total"),
		Help: "Trade events dropped as exact duplicates of one already forwarded.",
	})

	// Feed health, the same two numbers fxts_risk publishes for the same feed: the
	// age climbs before any connection is offered an empty snapshot.
	QuoteSymbols = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("quote_symbols"),
		Help: "Symbols with a quote held, fresh or not.",
	})
	QuoteAgeSeconds = promauto.With(Registry).NewGauge(prometheus.GaugeOpts{
		Name: name("quote_age_seconds"),
		Help: "Age of the oldest quote held, in seconds.",
	})

	// How far behind each streamed topic this instance is. A consumer that stalls
	// shows here first: a stream that answers nothing looks like a quiet market.
	ConsumerLag = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("consumer_lag"),
		Help: "Messages on a streamed topic this instance has not consumed.",
	}, []string{"topic"})

	// Both pools. The read-only one has a ceiling the database itself enforces —
	// 20 connections on the fxts_gateway role — so it is the limit most likely to
	// be hit first and the one nothing else reports.
	DBPoolInUse = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("db_pool_in_use"),
		Help: "Connections checked out of a pool, by pool.",
	}, []string{"pool"})
	DBPoolMax = promauto.With(Registry).NewGaugeVec(prometheus.GaugeOpts{
		Name: name("db_pool_max"),
		Help: "The ceiling on a pool, by pool.",
	}, []string{"pool"})
)

// Publish records one command and whether the broker took it.
func Publish(commandType, outcome string) {
	CommandsPublished.WithLabelValues(commandType, outcome).Inc()
}

// RateLimitReject counts one POST /orders refused by the per-user ceiling.
func RateLimitReject() { RateLimitRejections.Inc() }

// StreamReject counts an upgrade refused at the door. The reason is the answer the
// caller got, so a ceiling being reached is distinguishable from one user asking too
// often.
func StreamReject(reason string) { StreamRejections.WithLabelValues(reason).Inc() }

// The reasons stream_rejections_total takes. They are this service's refusals, and
// nothing else: a broker outage ends a stream's status frame, not an upgrade.
const (
	ReasonSlotsFull     = "slots_full"
	ReasonTradesPerUser = "trades_per_user"
	// ReasonShuttingDown is the refusal a connection gets between SIGTERM and the
	// last socket closing: the process is leaving, and a stream opened now would be
	// ended before it had anything to say.
	ReasonShuttingDown = "shutting_down"
)

// DropFrames counts the frames a connection had no room for. It is told how many
// were lost rather than one at a time because a queue that is full loses a frame per
// message handed to it, and a counter that ticked once per frame would be a counter
// that only moves when a client is already failing.
func DropFrames(stream string, lost int64) {
	if lost <= 0 {
		return
	}
	FramesDropped.WithLabelValues(stream).Add(float64(lost))
}

// Receive counts the messages one of the streamed topics handed this process.
func Receive(topic string, messages int) {
	if messages <= 0 {
		return
	}
	MessagesReceived.WithLabelValues(topic).Add(float64(messages))
}

// Refuse counts one message this process could not forward.
func Refuse(topic string) { MessagesRefused.WithLabelValues(topic).Inc() }

// DuplicateEvent counts one trade event the duplicate ring quieted.
func DuplicateEvent() { EventsDuplicated.Inc() }

// Streams sets the open-stream gauges from one pass over the hub: how many streams
// each endpoint holds, how many slots are spent, and the ceiling they are bounded
// by. All four are set together so /metrics cannot show a count against a ceiling
// that has since changed. The two labels are the endpoints a caller can reach —
// "trades" and "quotes", the same words the status frames use — and nothing else.
func Streams(trades, quotes, slots, max int) {
	StreamsOpen.WithLabelValues("trades").Set(float64(trades))
	StreamsOpen.WithLabelValues("quotes").Set(float64(quotes))
	StreamSlotsUsed.Set(float64(slots))
	StreamSlotsMax.Set(float64(max))
}

// Feed sets the two numbers that say whether the quote feed is healthy: how many
// symbols are held, and how old the oldest of them is. The age climbs before any
// connection is offered an empty snapshot, which is the point of publishing it.
func Feed(symbols int, oldest time.Duration) {
	QuoteSymbols.Set(float64(symbols))
	if oldest < 0 {
		oldest = 0
	}
	QuoteAgeSeconds.Set(oldest.Seconds())
}

// Lag sets what each streamed topic still owes this instance, from whatever
// consumers are live right now. A consumer that stopped being handed messages looks,
// from outside, like a quiet market; this is the number that says otherwise.
func Lag(lag map[string]int64) {
	for topic, n := range lag {
		ConsumerLag.WithLabelValues(topic).Set(float64(n))
	}
}

// Pool reports one database pool's checked-out connections and its ceiling. The
// read-only pool against fxts_trading has a limit the database itself enforces, so
// the number that gets hit first is the one nothing else would report.
func Pool(pool string, inUse, max int32) {
	DBPoolInUse.WithLabelValues(pool).Set(float64(inUse))
	DBPoolMax.WithLabelValues(pool).Set(float64(max))
}
