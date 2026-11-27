// Command server runs the fxts_gateway HTTP API.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fxts_gateway/internal/broker"
	"fxts_gateway/internal/config"
	"fxts_gateway/internal/handler"
	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
	"fxts_gateway/internal/service"
	"fxts_gateway/internal/stream"
)

// shutdownTimeout bounds how long in-flight requests may finish after SIGINT or
// SIGTERM, which is how podman stops the container.
const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		logger.L.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	if err := config.Load(); err != nil {
		return err
	}
	// This process publishes, so the broker settings are checked before it can
	// answer anything. Starting without them would mean serving a GET /orders that
	// works and a POST /orders that fails on every request.
	if err := config.RequireMQ(); err != nil {
		return err
	}
	orderTopic, err := config.OrderTopic()
	if err != nil {
		return err
	}
	// The two topics the live streams read are checked here as well, for the same
	// reason as the one this service publishes: a gateway that starts against a
	// topic nobody created answers 101 Switching Protocols and then streams nothing,
	// which is the worst possible failure for a caller — it looks like it worked.
	tradesTopic, err := config.TradesTopic()
	if err != nil {
		return err
	}
	quotesTopic, err := config.QuotesTopic()
	if err != nil {
		return err
	}
	// The group names are checked before anything connects: a gateway pointed at a
	// name in fxts_trading's namespace would be consuming that service's own
	// messages, and every stream would be silently partial.
	tradesGroup, err := config.TradesGroup()
	if err != nil {
		return err
	}
	quotesGroup, err := config.QuotesGroup()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := db.ApplySchema(ctx); err != nil {
		return err
	}

	// The second pool is fxts_trading's database, read through its published
	// views. Checking the views here is what turns "nobody ran trading's schema"
	// into a startup message instead of a user's 500.
	trading, err := repo.OpenTrading(ctx, config.TradingDatabaseURL, config.TradingDBMaxConns)
	if err != nil {
		return err
	}
	defer trading.Close()

	if err := trading.RequireViews(ctx); err != nil {
		return err
	}

	producer, err := broker.New(broker.Kind(config.MQKind), config.KafkaBrokers, config.PulsarURL)
	if err != nil {
		return err
	}
	defer producer.Close()

	if err := requireTopic(ctx, producer, orderTopic); err != nil {
		return err
	}
	if err := requireTopic(ctx, producer, tradesTopic); err != nil {
		return err
	}
	if err := requireTopic(ctx, producer, quotesTopic); err != nil {
		return err
	}

	users := repo.NewUsers(db)
	tokens := repo.NewTokens(db)
	bindings := repo.NewBindings(db)
	reader := repo.NewGatewayReader(trading)

	if err := seedAdmin(ctx, users, config.AdminUsername, config.AdminPassword); err != nil {
		return err
	}

	authService := service.NewAuth(users, tokens)
	userService := service.NewUsers(users, tokens)
	accountService := service.NewAccounts(bindings, reader)
	orderService, err := service.NewOrders(bindings, reader, producer, orderTopic)
	if err != nil {
		return err
	}

	hub := stream.NewHub(stream.Limits{
		MaxConnections:   config.WSMaxConnections,
		MaxTradesPerUser: config.WSTradesMaxPerUser,
		SendQueueMax:     config.WSSendQueueMax,
		QuoteMaxAge:      config.WSQuoteMaxAge,
		QuoteMaxSkew:     config.WSQuoteMaxSkew,
	})

	mqKind := broker.Kind(config.MQKind)
	streamOptions := func(topic, group string) broker.ConsumerOptions {
		return broker.ConsumerOptions{
			KafkaBrokers: config.KafkaBrokers,
			PulsarURL:    config.PulsarURL,
			Topic:        topic,
			Group:        group,
		}
	}

	// The two consumers start before the listener: a stream opened one second after
	// startup should already be seeing the topic, and a broker that cannot be
	// subscribed to is reported as a paused stream rather than as a first connection
	// that got nothing.
	tradesDone := make(chan struct{})
	quotesDone := make(chan struct{})
	go runStream(ctx, hub, model.StreamTrades, hub.Trades,
		func() (broker.Consumer, error) {
			return broker.NewConsumer(mqKind, streamOptions(tradesTopic, tradesGroup))
		}, tradesDone)
	go runStream(ctx, hub, model.StreamQuotes, hub.Quotes,
		func() (broker.Consumer, error) {
			return broker.NewConsumer(mqKind, streamOptions(quotesTopic, quotesGroup))
		}, quotesDone)

	mux := handler.Routes(
		handler.NewAuthHandler(authService),
		handler.NewUserHandler(userService, authService),
		handler.NewAccountHandler(accountService, authService),
		// The order ceiling belongs to the HTTP layer: an over-limit POST /orders is
		// refused here, before the request reaches the service that would publish it.
		handler.NewOrderHandler(orderService, authService, handler.NewRateLimiter(config.OrderRatePerUserPerSec, nil)),
		handler.NewWSHandler(authService, userService, accountService, hub, config.WSPingInterval),
	)
	logger.L.Info("server: publishing order commands", "kind", config.MQKind, "topic", orderTopic)
	logger.L.Info("server: streaming trade events",
		"kind", config.MQKind, "topic", tradesTopic, "group", tradesGroup,
		"max_connections", config.WSMaxConnections, "trades_per_user", config.WSTradesMaxPerUser,
		"send_queue", config.WSSendQueueMax, "ping", config.WSPingInterval.String())
	logger.L.Info("server: streaming quote batches",
		"kind", config.MQKind, "topic", quotesTopic, "group", quotesGroup,
		"quote_max_age", config.WSQuoteMaxAge.String())

	// The sweep runs on the request pool but not on the request path. Joining it
	// below is what stops it from reaching a pool that has already been closed.
	sweepDone := make(chan struct{})
	if config.TokenSweepInterval > 0 {
		go runTokenSweep(ctx, tokens, config.TokenSweepInterval, sweepDone)
		logger.L.Info("server: sweeping expired refresh tokens", "interval", config.TokenSweepInterval)
	} else {
		close(sweepDone)
		logger.L.Warn("server: refresh-token sweep disabled, TOKEN_SWEEP_INTERVAL=0")
	}

	server := &http.Server{
		Addr: net.JoinHostPort(config.Host, config.Port),
		// ReadHeaderTimeout bounds a slowloris-style request. It does not apply to an
		// upgraded connection — headers are already read by then — so a stream is
		// bounded instead by the pong deadline in internal/handler, which is what
		// ends a socket whose peer vanished without a close frame. ReadTimeout and
		// WriteTimeout stay unwritten: either one would kill a stream that has
		// nothing to say (docs/TODO.md).
		ReadHeaderTimeout: 10 * time.Second,
		Handler:           logger.RequestLogger(handler.JSONErrors(mux)),
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	logger.L.Info("server: listening", "addr", server.Addr)

	var serveResult error
	select {
	case err := <-serveErr:
		serveResult = err
		stop() // cancel ctx so the sweep ends instead of ticking forever
	case <-ctx.Done():
		logger.L.Info("server: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		// The streams end first, inside the same window. An upgraded connection is
		// only finished when its handler returns, and server.Shutdown waits for
		// exactly that — so ending the hub here is what turns SIGTERM into a close
		// frame each caller can read, rather than a socket that vanishes mid-frame.
		// It also refuses a new upgrade, which is the right answer while leaving.
		if err := hub.Shutdown(shutdownCtx); err != nil {
			serveResult = err
		}
		if err := server.Shutdown(shutdownCtx); err != nil && serveResult == nil {
			serveResult = err
		}
	}

	<-sweepDone
	<-tradesDone
	<-quotesDone
	if errors.Is(serveResult, http.ErrServerClosed) {
		return nil
	}
	return serveResult
}

// seedAdmin checks the ADMIN_* pair with the same rules the API refuses a malformed
// username or password with (see internal/handler/validate.go), so the pair an
// operator puts in the environment is held to what a user would be refused for.
//
// The count comes first on purpose: the pair only has to be usable when there is an
// admin to create, so an environment that already has one stays a no-op whatever its
// variables say, rather than a failed deploy over a value that is never used.
// service.SeedAdmin counts again to decide what it does with — one startup query for
// a rule that belongs at the edge rather than inside the service.
func seedAdmin(ctx context.Context, users *repo.Users, username, password string) error {
	if username != "" && password != "" {
		count, err := users.CountAdmins(ctx)
		if err != nil {
			return err
		}
		if count == 0 {
			normalized, err := handler.ValidateAdminSeed(username, password)
			if err != nil {
				return fmt.Errorf("server: ADMIN_USERNAME/ADMIN_PASSWORD: %w", err)
			}
			username = normalized
		}
	}
	return service.SeedAdmin(ctx, users, username, password)
}

// requireTopic fails startup when a configured topic is not on the cluster.
// Neither driver creates one on demand: fxts_trading was deployed with a partition
// count, and a broker that auto-created the topic on our first publish would give
// it the cluster default instead, silently changing how commands spread. A missing
// topic is therefore a deployment mistake to report, not a topic to invent.
func requireTopic(ctx context.Context, prod broker.Producer, topic string) error {
	exists, err := prod.TopicExists(ctx, topic)
	if err != nil {
		return fmt.Errorf("server: cannot check whether topic %q exists: %w", topic, err)
	}
	if !exists {
		return fmt.Errorf("%w: %q; create it with the partition count fxts_trading was deployed with",
			broker.ErrTopicMissing, topic)
	}
	return nil
}
