// Command tradingd is the trading service.
//
// It consumes fx.orders, fx.accounts and fx.quotes, applies every command to
// Postgres in batches, and publishes the outcome of each command to fx.trades.
// The broker is chosen by MQ_KIND: both implementations are compiled in, so the
// binary deployed to Kafka and the one deployed to Pulsar are the same binary.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"fxts_trading/internal/broker"
	"fxts_trading/internal/broker/kafka"
	"fxts_trading/internal/broker/pulsar"
	"fxts_trading/internal/config"
	"fxts_trading/internal/debug"
	"fxts_trading/internal/exec"
	"fxts_trading/internal/logger"
	"fxts_trading/internal/metrics"
	"fxts_trading/internal/quote"
	"fxts_trading/internal/repo"
	"fxts_trading/internal/state"
)

// shutdownBudget is how long a signal gets: engines finish the commands they have
// already read, commits land, and the broker connections close. Work an engine
// could not finish stays unacknowledged, which is why the budget is a latency
// allowance rather than a correctness one.
const shutdownBudget = 10 * time.Second

// metricsInterval is how often process-wide gauges refresh. Pool and cache sizes
// have no worker to report them, so without a ticker they read as zero forever.
const metricsInterval = 5 * time.Second

// runtime is everything the process owns, so shutdown is one function whose order
// is readable rather than a defer stack nobody can see.
type runtime struct {
	db       *repo.DB
	accounts *state.Cache
	producer broker.Producer
	quotes   *exec.QuoteWorker

	// commandTopics pairs each command engine with the consumer that feeds it,
	// in the same order, so a shutdown cannot mix a partition's worker with the
	// wrong subscription.
	commandTopics []commandTopic
	quoteConsumer broker.Consumer
}

type commandTopic struct {
	consumer broker.Consumer
	engine   *exec.Engine
}

func main() {
	if err := config.Load(); err != nil {
		logger.L.Error("startup failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := build(ctx)
	if err != nil {
		logger.L.Error("startup failed", "err", err)
		os.Exit(1)
	}
	defer rt.close()

	logger.L.Info("tradingd started",
		"broker", config.BrokerKind,
		"instance", config.InstanceID,
		"orders", config.TopicOrders,
		"accounts", config.TopicAccount,
		"quotes", config.TopicQuotes,
		"trades", config.TopicTrades,
		"batch_msgs", config.BatchMaxMsgs,
		"batch_age", config.BatchMaxAge,
		"db_max_conns", config.MaxConns,
	)

	srv := debug.New(config.Host, config.Port)

	g, gctx := errgroup.WithContext(ctx)
	for _, ct := range rt.commandTopics {
		ct := ct
		g.Go(func() error { return ct.engine.Run(gctx) })
		g.Go(func() error { return ct.consumer.Start(gctx, ct.engine.Handle) })
	}
	g.Go(func() error { return rt.quoteConsumer.Start(gctx, rt.quotes.Handle) })
	g.Go(func() error { return srv.Serve(gctx, shutdownBudget) })
	g.Go(func() error {
		debug.Observe(gctx, metricsInterval, func() {
			rt.db.ObservePool()
			metrics.AccountsCached.Set(float64(rt.accounts.Len()))
		})
		return nil
	})

	srv.SetReady(true)
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		logger.L.Error("run failed", "err", err)
		os.Exit(1)
	}
	logger.L.Info("tradingd stopped")
}

// build connects the database and the broker, then wires one engine per command
// topic. Nothing runs yet: main starts everything.
func build(ctx context.Context) (*runtime, error) {
	quotes := quote.NewCache()
	accounts := state.NewCache(config.AccountsMax)

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns, accounts)
	if err != nil {
		return nil, err
	}

	rt := &runtime{db: db, accounts: accounts}
	switch config.BrokerKind {
	case config.BrokerKafka:
		if err := rt.buildKafka(quotes, accounts, db); err != nil {
			rt.close()
			return nil, err
		}
	case config.BrokerPulsar:
		if err := rt.buildPulsar(quotes, accounts, db); err != nil {
			rt.close()
			return nil, err
		}
	default:
		rt.close()
		return nil, fmt.Errorf("unsupported MQ_KIND %q", config.BrokerKind)
	}
	return rt, nil
}

func (rt *runtime) buildKafka(quotes *quote.Cache, accounts *state.Cache, db *repo.DB) error {
	producer, err := kafka.NewProducer(config.KafkaBrokers)
	if err != nil {
		return err
	}
	rt.producer = producer

	// Command topics: one shared group, so partitions split across instances and
	// every partition has exactly one worker. Losing a partition drops the
	// account cache — the rows we were remembering may now belong to somebody
	// else, and a stale entry can only refuse something the database would allow.
	for _, topic := range []string{config.TopicOrders, config.TopicAccount} {
		group := config.GroupOrders
		if topic == config.TopicAccount {
			group = config.GroupAccount
		}
		c, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers:   config.KafkaBrokers,
			Group:     group,
			Topics:    []string{topic},
			MaxPoll:   config.BatchMaxMsgs,
			QueueSize: jobQueueSize(),
			OnRevoked: func([]string) { accounts.DropAll() },
		})
		if err != nil {
			return err
		}
		rt.commandTopics = append(rt.commandTopics, commandTopic{
			consumer: c,
			engine:   newEngine(quotes, accounts, producer, db, topic),
		})
	}

	// Quotes: a group named per instance, which is how broadcast works on Kafka.
	// From the earliest offset, so a restarting instance is priced before it
	// accepts a command instead of answering NO_QUOTE until the next tick.
	qc, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers:      config.KafkaBrokers,
		Group:        config.GroupQuotes,
		Topics:       []string{config.TopicQuotes},
		FromEarliest: true,
		MaxPoll:      config.QuoteQueueMax,
		QueueSize:    quoteJobs(),
	})
	if err != nil {
		return err
	}
	rt.quoteConsumer = qc
	rt.quotes = &exec.QuoteWorker{Quotes: quotes, Producer: producer, MaxSkew: config.CmdMaxSkew}
	return nil
}

func (rt *runtime) buildPulsar(quotes *quote.Cache, accounts *state.Cache, db *repo.DB) error {
	producer, err := pulsar.NewProducer(config.PulsarURL)
	if err != nil {
		return err
	}
	rt.producer = producer

	// KeyShared routes a message key — the account id — to exactly one consumer,
	// which is what keeps one account's commands in order. This client has no
	// Broadcast subscription type, so broadcast is a subscription name that only
	// this instance uses: docs/adr/0004-quote-fan-out-is-broadcast.md.
	for _, topic := range []string{config.TopicOrders, config.TopicAccount} {
		sub := config.GroupOrders
		if topic == config.TopicAccount {
			sub = config.GroupAccount
		}
		c, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
			URL:          config.PulsarURL,
			Topic:        topic,
			Subscription: sub,
			KeyShared:    true,
			ReceiverSize: config.BatchMaxMsgs,
		})
		if err != nil {
			return err
		}
		rt.commandTopics = append(rt.commandTopics, commandTopic{
			consumer: c,
			engine:   newEngine(quotes, accounts, producer, db, topic),
		})
	}

	qc, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
		URL:          config.PulsarURL,
		Topic:        config.TopicQuotes,
		Subscription: config.GroupQuotes,
		FromEarliest: true,
		ReceiverSize: config.QuoteQueueMax,
	})
	if err != nil {
		return err
	}
	rt.quoteConsumer = qc
	rt.quotes = &exec.QuoteWorker{Quotes: quotes, Producer: producer, MaxSkew: config.CmdMaxSkew}
	return nil
}

func newEngine(quotes *quote.Cache, accounts *state.Cache, producer broker.Producer,
	db *repo.DB, topic string) *exec.Engine {

	return exec.NewEngine(exec.Engine{
		Applier:        db,
		Producer:       producer,
		Quotes:         quotes,
		Accounts:       accounts,
		Topic:          topic,
		Trades:         config.TopicTrades,
		MaxMsgs:        config.BatchMaxMsgs,
		MaxAge:         config.BatchMaxAge,
		Retries:        config.RetryAttempts,
		TxTimeout:      config.TxTimeout,
		QuoteMaxAge:    config.QuoteMaxAge,
		CmdMaxAge:      config.CmdMaxAge,
		CmdMaxSkew:     config.CmdMaxSkew,
		ShutdownBudget: shutdownBudget,
	})
}

// jobQueueSize is how many polls of work may wait for a partition worker. The
// bound is QUEUE_MAX_MSGS expressed in Jobs, because a Job is one MaxPoll worth of
// records: the limit is on messages, not on queue entries.
func jobQueueSize() int {
	n := config.QueueMaxMsgs / config.BatchMaxMsgs
	if n < 1 {
		return 1
	}
	return n
}

// quoteJobs bounds the quote queue the same way. One Job is one batch message, and
// a queue of a few of them is plenty: the handler applies and acknowledges.
func quoteJobs() int {
	n := config.QuoteQueueMax / config.BatchMaxMsgs
	if n < 1 {
		return 1
	}
	return n
}

// close releases the broker before the database. Engines have stopped by the time
// main gets here; a producer that vanished mid-flush would lose status messages,
// not rows.
func (rt *runtime) close() {
	if rt.quoteConsumer != nil {
		_ = rt.quoteConsumer.Close()
	}
	for _, ct := range rt.commandTopics {
		_ = ct.consumer.Close()
	}
	if rt.producer != nil {
		_ = rt.producer.Close()
	}
	if rt.db != nil {
		rt.db.Close()
	}
}
