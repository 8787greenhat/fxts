// Command riskd is the risk engine: it holds the account view in memory, prices
// open positions from fx.quotes, and publishes FORCE_CLOSE to fx.orders for
// accounts at or below the stop-out level.
//
// Startup is a gate, not a readiness report (docs/adr/0005). The broker must be
// reachable, the three topics must already exist, the database must answer, the
// role must have its grants, and the first snapshot must load. Each of those is a
// thing this process cannot do without, so failing one exits with a message an
// operator can act on rather than starting a process that looks healthy while
// watching nothing.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	runtimedebug "runtime/debug" // aliased: internal/debug is the package this process serves
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"fxts_risk/internal/broker/kafka"
	"fxts_risk/internal/config"
	"fxts_risk/internal/debug"
	"fxts_risk/internal/logger"
	"fxts_risk/internal/quote"
	"fxts_risk/internal/repo"
	"fxts_risk/internal/risk"
	"fxts_risk/internal/state"
)

// views are the read contract this service is granted: trading's two gateway
// views, and nothing else. See fxts_trading's scripts/readonly-role.sql.
var views = []string{"gateway_accounts", "gateway_orders"}

// pingTries and pingWait cover a database container still coming up. Three tries
// five seconds apart is long enough for Postgres' own first-start sequence and
// short enough that an operator notices a wrong URL inside fifteen seconds.
const (
	pingTries = 3
	pingWait  = 5 * time.Second
)

func main() {
	if err := run(); err != nil {
		logger.L.Error("riskd exiting", "err", err)
		os.Exit(1)
	}
}

func run() error {
	if err := config.Load(); err != nil {
		return err
	}
	logBuildInfo()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	topics := []string{config.TopicOrders, config.TopicQuotes, config.TopicTrades}
	if err := kafka.Gate(ctx, config.KafkaBrokers, topics); err != nil {
		return err
	}

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := pingDatabase(ctx, db); err != nil {
		return err
	}
	if err := db.CheckViews(ctx, views); err != nil {
		return err
	}

	prod, err := kafka.NewProducer(config.KafkaBrokers)
	if err != nil {
		return fmt.Errorf("riskd: producer: %w", err)
	}
	defer prod.Close()

	view := state.New()
	cache := quote.NewCache()

	// The first snapshot is the starting point of the view, so it is fatal. A
	// service that started with an empty view would decide nothing at all while
	// its /metrics looked fine and its /healthz answered ok.
	snap, err := db.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("riskd: first snapshot: %w", err)
	}
	drift := view.Replace(snap)
	if len(drift) > 0 {
		debug.StateDrift.Add(float64(len(drift)))
		logger.L.Warn("quota does not match balance minus used margin at startup",
			"accounts", len(drift))
	}
	logger.L.Info("starting with the whole book",
		"accounts", view.Count(), "open_positions", len(snap.Orders),
		"stopout_level", config.StopoutLevel.StringFixed(2),
		"quote_max_age", config.QuoteMaxAge, "sync_interval", config.SyncInterval,
		"instance_id", config.InstanceID)

	engine := risk.New(risk.Config{
		StopoutLevel:     config.StopoutLevel,
		QuoteMaxAge:      config.QuoteMaxAge,
		SyncInterval:     config.SyncInterval,
		CloseMaxAttempts: config.CloseMaxAttempts,
		ClosePendingTTL:  config.ClosePendingTTL,
		QuoteQueueMax:    config.QuoteQueueMax,
		TradeQueueMax:    256,
		TopicOrders:      config.TopicOrders,
	}, view, cache, prod, db)

	quotes, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: config.KafkaBrokers,
		Group:   config.GroupQuotes,
		Topics:  []string{config.TopicQuotes},
		// Prices are absolute and last-wins makes a replay harmless, so reading
		// the topic from the start means the first pass has prices rather than an
		// empty cache and a book full of Unpriced accounts.
		FromEarliest: true,
	})
	if err != nil {
		return fmt.Errorf("riskd: quote consumer: %w", err)
	}
	defer quotes.Close()

	trades, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: config.KafkaBrokers,
		Group:   config.GroupTrades,
		Topics:  []string{config.TopicTrades},
		// A replay of close deltas would credit the same balance twice against a
		// snapshot that already contains those closes, so this group starts at the
		// committed offset, or at the end when it has none.
		FromEarliest: false,
		// Losing a partition must not lose the accounts that came through it: the
		// state comes from the snapshot plus events, not from partition ownership.
		OnRevoked: func(_ []string) { engine.TriggerReconcile() },
	})
	if err != nil {
		return fmt.Errorf("riskd: trade consumer: %w", err)
	}
	defer trades.Close()

	engine.SetLag(func() map[string]int64 {
		out := make(map[string]int64)
		for topic, lag := range quotes.Lag() {
			out[topic] += lag
		}
		for topic, lag := range trades.Lag() {
			out[topic] += lag
		}
		return out
	})

	// A shutdown stops emitting closes before it stops the loop: a SIGTERM must
	// not leave a process liquidating accounts on its way out.
	context.AfterFunc(ctx, engine.StopQueued)

	srv := debug.New(config.Host, config.Port)
	go debug.Observe(ctx, 5*time.Second, func() { engine.ObserveMetrics(engine.Now()) })

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return srv.Serve(gctx, 3*time.Second) })
	g.Go(func() error { return engine.Run(gctx) })
	g.Go(func() error { return quotes.Start(gctx, engine.QuoteHandler) })
	g.Go(func() error { return trades.Start(gctx, engine.TradeHandler) })

	err = g.Wait()
	if errors.Is(err, context.Canceled) {
		// A signal is an expected ending. Anything else is a consumer or the
		// debug server giving up, which the caller reports and exits non-zero on.
		logger.L.Info("riskd stopped", "closes_pending", view.PendingCount())
		return nil
	}
	return err
}

// pingDatabase retries the first ping so a database container still coming up is a
// wait rather than a crash. It gives up with the last error, which names the URL's
// host as much as pgx does.
func pingDatabase(ctx context.Context, db *repo.DB) error {
	var err error
	for attempt := 1; attempt <= pingTries; attempt++ {
		err = db.Ping(ctx)
		if err == nil {
			return nil
		}
		logger.L.Warn("trading database not answering",
			"attempt", attempt, "tries", pingTries, "wait", pingWait, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pingWait):
		}
	}
	return err
}

// logBuildInfo records what this process is, once. A wrong image tag is otherwise
// invisible: every log line looks the same whichever build produced it, and a
// decision that stopped out the book on the wrong threshold looks like a market
// event rather than a deploy.
func logBuildInfo() {
	info, ok := runtimedebug.ReadBuildInfo()
	if !ok {
		logger.L.Info("riskd starting", "build", "unknown")
		return
	}
	logger.L.Info("riskd starting", buildInfoFields(info)...)
}

// buildInfoFields is the part that decides what is worth saying about a build:
// which program, which toolchain, which commit, and whether that commit was the
// tree it was built from. Everything else in the build info — every transitive
// dependency — belongs in `go version -m <binary>`, not in a log line read by
// someone debugging a liquidation at three in the morning.
func buildInfoFields(info *runtimedebug.BuildInfo) []any {
	fields := []any{"module", info.Path, "go_version", info.GoVersion}
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			fields = append(fields, "revision", s.Value)
		case "vcs.modified":
			// A revision alone cannot be reproduced: whether the working tree was
			// dirty decides whether the binary is the commit it names.
			fields = append(fields, "vcs_modified", s.Value)
		}
	}
	// "(devel)" is what a build from a working tree reports, which the revision
	// already says. Naming a version nobody tagged is worse than naming nothing.
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		fields = append(fields, "version", info.Main.Version)
	}
	return fields
}
