package exec

import (
	"context"
	"time"

	"fxts_trading/internal/metrics"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// QuoteWorker keeps the process-wide price snapshot current.
//
// Every instance consumes the whole quotes topic: Kafka through a per-instance
// consumer group, Pulsar through a per-instance subscription name. A shared group
// would split the feed between instances, so half the fleet would price orders
// against prices it never saw. See docs/adr/fxts_trading/0004-quote-fan-out-is-broadcast.md.
//
// It shares Engine's queue discipline with nothing: quotes are applied straight
// into the cache, because a superseded price is worth nothing and the queue for
// them must never fill up and block.
type QuoteWorker struct {
	Quotes   *quote.Cache
	Producer broker.Producer

	// MaxSkew is how far ahead of this process a quote may be stamped. Beyond it
	// the whole batch is discarded: a producer with a broken clock must not be
	// able to pin a price that never expires.
	MaxSkew time.Duration
}

// Handle applies every quote batch in the job, then acknowledges. A batch whose
// JSON cannot be read is dead-lettered and acked anyway: the next message already
// carries a better price for every symbol, so re-delivering garbage buys nothing.
func (w *QuoteWorker) Handle(ctx context.Context, job broker.Job) error {
	now := time.Now().UTC()
	for _, m := range job.Msgs {
		b, err := wire.ParseQuoteBatch(m.Value)
		if err != nil {
			DeadLetter(ctx, w.Producer, m, asReject(err))
			continue
		}
		_, discarded := w.Quotes.Apply(b, w.MaxSkew, now)
		if discarded > 0 {
			metrics.QuoteDiscarded.Add(float64(discarded))
			logger.L.Debug("quote entries discarded", "count", discarded)
		}
	}
	metrics.QuoteSymbols.Set(float64(w.Quotes.Held()))
	return job.Commit()
}
