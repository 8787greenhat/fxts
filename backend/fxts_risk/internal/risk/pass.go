package risk

import (
	"context"
	"errors"
	"sort"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/metrics"
	"fxts_risk/internal/state"
)

// quoteMaxSkew is how far ahead of this process's own clock a quote may be
// stamped and still be believed. It stays here rather than in the shared cache
// because the cache takes the limit as a parameter — how far ahead is tolerable
// depends on what the price decides, and for a risk engine an unrecoverable future
// stamp is a price that can never be replaced, which is why one entry is dropped
// instead of the batch it arrived in.
const quoteMaxSkew = 5 * time.Second

// pass is one evaluation: apply what arrived, decide the accounts it could have
// moved, publish at most one burst, then answer every request that fed it.
//
// The order matters and is not a detail. Deciding before applying means deciding
// against prices that have already been superseded. Committing before publishing
// means a crash loses a decision Kafka believes was acted on.
func (e *Engine) pass(ctx context.Context, quoteReqs, tradeReqs []*request) {
	start := e.now()

	var batches []wire.QuoteBatch
	for _, req := range quoteReqs {
		for _, m := range req.job.Msgs {
			b, err := wire.ParseQuoteBatch(m.Value)
			if err != nil {
				// A malformed batch is the producer's mistake. Dropping it is
				// the same thing trading does with one, and the next batch
				// carries the same symbols. The contract refuses a batch with no
				// usable quote in it, so a batch that parses here always carries
				// at least one price.
				metrics.DecodeFailures.Inc()
				logger.L.Warn("quote batch refused", "topic", req.job.Topic,
					"partition", req.job.Partition, "err", err)
				continue
			}
			batches = append(batches, b)
		}
	}

	var events []wire.Event
	for _, req := range tradeReqs {
		for _, m := range req.job.Msgs {
			evn, err := wire.ParseEvent(m.Value)
			if err != nil {
				metrics.DecodeFailures.Inc()
				logger.L.Warn("event refused", "topic", req.job.Topic,
					"partition", req.job.Partition, "err", err)
				continue
			}
			events = append(events, evn)
		}
	}

	var symbols []string
	var applied, discarded int
	if len(batches) > 0 {
		symbols, applied, discarded = e.applyQuotes(batches, start)
	}

	var touched []*state.Account
	if len(events) > 0 {
		touched = e.applyEvents(events)
	}

	// The accounts worth deciding are the ones a price or a balance could have
	// moved. Everything else holds the same Equity it held a moment ago, and
	// re-deciding it would re-emit closes it already has pending.
	var accounts []*state.Account
	switch {
	case len(symbols) > 0 && len(touched) > 0:
		accounts = union(e.view.ForSymbols(symbols), touched)
	case len(symbols) > 0:
		accounts = e.view.ForSymbols(symbols)
	case len(touched) > 0:
		accounts = touched
	}

	verdicts := e.decide(accounts, start)
	planned := e.plan(verdicts, start)

	var publishErr error
	if len(planned) > 0 {
		if e.stopping.Load() {
			publishErr = errStopping
		} else {
			publishErr = e.publish(ctx, planned, start)
		}
	}

	// The clock that decided the pass also measures it, so a test clock reports a
	// duration a test can reason about rather than the gap between two epochs.
	e.report(verdicts, planned, publishErr, applied, discarded, start, e.now().Sub(start))
	e.commit(quoteReqs, tradeReqs, publishErr)
}

// errStopping reports a pass that refused to publish because the process is
// shutting down. Leaving the offsets uncommitted is what makes the close happen
// after a restart rather than never.
var errStopping = errors.New("risk: shutting down, closes not published")

// applyQuotes merges batches last-wins per symbol and installs them. Merging
// before applying is what makes one burst decide once: applying three batches for
// EURUSD in turn would rebuild the cache map three times to reach one price.
func (e *Engine) applyQuotes(batches []wire.QuoteBatch, now time.Time) (symbols []string, applied, discarded int) {
	merged := make(map[string]wire.Quote)
	var newest int64
	future := 0
	for _, b := range batches {
		for _, q := range b.Quotes {
			// A price stamped ahead of this process is dropped per entry rather
			// than per batch: one producer with a broken clock must not be able to
			// discard the valid prices in the same message, and an unreplacable
			// quote would be a price that never moves.
			if time.Unix(0, q.Timestamp).Sub(now) > quoteMaxSkew {
				future++
				continue
			}
			if cur, ok := merged[q.Symbol]; ok && q.Timestamp <= cur.Timestamp {
				continue
			}
			merged[q.Symbol] = q
			if q.Timestamp > newest {
				newest = q.Timestamp
			}
		}
	}
	if future > 0 {
		logger.L.Warn("quote entries stamped ahead of this process, dropped",
			"entries", future, "skew_limit", quoteMaxSkew)
	}
	if len(merged) == 0 {
		return nil, 0, 0
	}

	batch := wire.QuoteBatch{
		Timestamp: newest,
		Quotes:    make([]wire.Quote, 0, len(merged)),
	}
	symbols = make([]string, 0, len(merged))
	for _, q := range merged {
		batch.Quotes = append(batch.Quotes, q)
		symbols = append(symbols, q.Symbol)
	}

	applied, discarded = e.cache.Apply(batch, quoteMaxSkew, now)
	if discarded > 0 {
		logger.L.Debug("quote entries discarded as not newer", "discarded", discarded)
	}
	sort.Strings(symbols)
	return symbols, applied, discarded
}

// applyEvents applies fx.trades events and returns the accounts they moved.
func (e *Engine) applyEvents(events []wire.Event) []*state.Account {
	touched := make(map[uuid.UUID]*state.Account)
	for _, evn := range events {
		id, ok := evn.Account()
		if !ok {
			// Trading omits account_id when it could not read the payload at
			// all. There is no account to move, and the zero UUID would name
			// one that exists.
			continue
		}
		if !e.view.Applied(evn.CommandID, evn.Timestamp) {
			// At-least-once delivery. Applying a close's balance delta twice
			// would move an account nobody asked to move.
			continue
		}

		switch wire.CommandType(evn.CommandType) {
		case wire.PlaceOrder:
			if evn.Status != wire.StatusOK {
				continue
			}
			d, err := evn.PlaceOrderData()
			if err != nil {
				metrics.DecodeFailures.Inc()
				logger.L.Warn("PLACE_ORDER event data refused", "err", err)
				continue
			}
			orderID, err := uuid.Parse(d.OrderID)
			if err != nil {
				metrics.DecodeFailures.Inc()
				logger.L.Warn("PLACE_ORDER event order_id is not a uuid", "err", err)
				continue
			}
			e.view.AddPosition(id, state.Position{
				OrderID: orderID, Symbol: d.Symbol, Side: d.Side,
				Amount: d.Amount, Quote: d.OrderQuote.Money, Margin: d.Margin.Money,
			})
			touched[id] = e.view.AccountOrNil(id)

		case wire.CloseOrder, wire.ForceClose:
			if evn.Status == wire.StatusOK {
				d, err := evn.CloseData()
				if err != nil {
					metrics.DecodeFailures.Inc()
					logger.L.Warn("close event data refused", "err", err)
					continue
				}
				orderID, err := uuid.Parse(d.OrderID)
				if err != nil {
					metrics.DecodeFailures.Inc()
					logger.L.Warn("close event order_id is not a uuid",
						"order_id", d.OrderID, "command_id", evn.CommandID)
					continue
				}
				e.view.ClosePosition(id, orderID, d.BalanceChange.Money)
				delete(e.byCommand, evn.CommandID)
				touched[id] = e.view.AccountOrNil(id)
				continue
			}
			// A refusal. Only ours matter: an event whose command_id this process
			// never published is somebody else's close being refused.
			e.refusal(evn, id)

		case wire.CreateAccount, wire.UpdateBalance:
			if evn.Status != wire.StatusOK {
				continue
			}
			d, err := evn.AccountData()
			if err != nil {
				metrics.DecodeFailures.Inc()
				logger.L.Warn("account event data refused", "err", err)
				continue
			}
			e.view.AddAccount(id, d.BalanceAfter.Money, d.QuotaAfter.Money, "")
			touched[id] = e.view.AccountOrNil(id)

		case wire.DeleteAccount:
			if evn.Status != wire.StatusOK {
				continue
			}
			// The positions went with it, and the claim with them.
			e.view.ForgetAccount(id)
			delete(e.logged, id)
		}
	}

	out := make([]*state.Account, 0, len(touched))
	for _, a := range touched {
		if a != nil {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Compare(out[j].ID) < 0 })
	return out
}

// decide evaluates each account. It logs nothing here: a per-account line every
// pass would be the only log line anyone reads, and it says nothing interesting
// about a book that is mostly fine. The summary in report carries the counts, and
// an Unpriced account is reported when it first becomes one.
func (e *Engine) decide(accounts []*state.Account, now time.Time) []Verdict {
	out := make([]Verdict, 0, len(accounts))
	for _, a := range accounts {
		out = append(out, Evaluate(a, e.cache, e.cfg.QuoteMaxAge, e.cfg.StopoutLevel, now))
	}
	return out
}

// union merges two account lists, deduplicating by id and keeping id order.
func union(a, b []*state.Account) []*state.Account {
	seen := make(map[uuid.UUID]bool, len(a)+len(b))
	out := make([]*state.Account, 0, len(a)+len(b))
	for _, list := range [][]*state.Account{a, b} {
		for _, acc := range list {
			if acc == nil || seen[acc.ID] {
				continue
			}
			seen[acc.ID] = true
			out = append(out, acc)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Compare(out[j].ID) < 0 })
	return out
}

// commit answers every request that fed the pass, and only then commits.
//
// A publish failure leaves the offsets uncommitted, which is the whole point: the
// same records come back, the same state gives the same decision, and the same
// close_id is asked for again — which trading answers as a replay rather than a
// second close.
func (e *Engine) commit(quoteReqs, tradeReqs []*request, publishErr error) {
	for _, req := range append(quoteReqs, tradeReqs...) {
		if publishErr != nil {
			select {
			case req.done <- publishErr:
			default:
			}
			continue
		}
		if err := req.job.Commit(); err != nil {
			// Redelivery is tolerable for the same reason a replay is: applying
			// an event twice changes nothing.
			logger.L.Warn("commit failed, records will be redelivered",
				"topic", req.job.Topic, "partition", req.job.Partition, "err", err)
		}
		select {
		case req.done <- nil:
		default:
		}
	}
}

var _ = context.Background
