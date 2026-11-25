// Command accountctl provisions a trading account for an existing user: it mints
// an account id, records that the user owns it, and publishes CREATE_ACCOUNT to
// fxts_trading. It is a maintainer's tool, not an endpoint — nobody creates an
// account over HTTP. See docs/adr/0001.
//
// It reads the same environment as the server, including TRADING_DATABASE_URL,
// which it uses only to confirm the command landed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"uuid"

	"fxts_gateway/internal/broker"
	"fxts_gateway/internal/config"
	"fxts_gateway/internal/handler"
	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/repo"
	"fxts_gateway/internal/service"
)

const (
	// defaultBalance is the seed a new account starts with, in quote currency.
	// Trading seeds quota from the same number, so this is also what the account
	// can commit on its first order.
	defaultBalance = "1000000"

	// provisionWait is how long to watch for fxts_trading to consume the command.
	// It travels through a topic, so the row appears when the consumer gets to it:
	// waiting a little turns "created" into something the operator can see rather
	// than an assumption.
	provisionWait = 10 * time.Second
	provisionPoll = 500 * time.Millisecond
)

func main() {
	if err := run(); err != nil {
		logger.L.Error("accountctl: " + err.Error())
		os.Exit(1)
	}
}

func run() error {
	var (
		userIDText = flag.String("user", "", "user id (uuid) to attach the account to")
		username   = flag.String("username", "", "username to attach the account to, instead of -user")
		alias      = flag.String("alias", "", "the label the user sees in GET /accounts; required")
		balance    = flag.String("balance", defaultBalance, "balance the account starts with, as a decimal")
	)
	flag.Parse()

	if err := config.Load(); err != nil {
		return err
	}
	if err := config.RequireMQ(); err != nil {
		return err
	}
	topic, err := config.AccountTopic()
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

	// Same idempotent DDL the server applies, so provisioning an account on a
	// database that has never served a request still works.
	if err := db.ApplySchema(ctx); err != nil {
		return err
	}

	userID, err := resolveUser(ctx, db, *userIDText, *username)
	if err != nil {
		return err
	}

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

	if err := requireTopic(ctx, producer, topic); err != nil {
		return err
	}

	provisioner, err := service.NewProvisioner(repo.NewBindings(db), repo.NewGatewayReader(trading), producer, topic)
	if err != nil {
		return err
	}

	// What the operator typed is held to the same rules the API answers a caller
	// with, before anything is minted or published: a wrongly typed alias or seed
	// should be a message at the terminal, not a binding and a command nobody can
	// undo (see docs/adr/0001).
	label, err := handler.ValidateAlias(*alias)
	if err != nil {
		return err
	}
	seed, err := handler.ValidateBalance(*balance)
	if err != nil {
		return err
	}

	binding, err := provisioner.Provision(ctx, userID, label, seed)
	if err != nil {
		return err
	}
	logger.L.Info("accountctl: account bound and published",
		"account_id", binding.AccountID.String(),
		"user_id", binding.UserID.String(),
		"alias", binding.Alias,
		"topic", topic,
	)

	return reportProvisioned(ctx, provisioner, binding.AccountID)
}

// resolveUser accepts either form of identity, because a maintainer knows a
// username and the API returns an id. Exactly one must be given: two that
// disagree would mean attaching an account to whichever flag happened to be read
// first.
func resolveUser(ctx context.Context, db *repo.DB, idText, username string) (uuid.UUID, error) {
	if (idText == "") == (username == "") {
		return uuid.UUID{}, errors.New("accountctl: give exactly one of -user or -username")
	}
	if idText != "" {
		id, err := uuid.Parse(idText)
		if err != nil {
			return uuid.UUID{}, fmt.Errorf("accountctl: -user is not a uuid: %w", err)
		}
		return id, nil
	}

	users := repo.NewUsers(db)
	user, err := users.GetByUsername(ctx, strings.ToLower(username))
	if err != nil {
		if errors.Is(err, repo.ErrNoUser) {
			return uuid.UUID{}, fmt.Errorf("accountctl: no user named %q; create it with POST /users first", username)
		}
		return uuid.UUID{}, err
	}
	return user.ID, nil
}

// reportProvisioned waits for the account to appear in fxts_trading's view and
// says so either way. A timeout is not a failure of the command: it means the
// consumer has not reached it yet, and the account is bound either way.
func reportProvisioned(ctx context.Context, provisioner *service.Provisioner, accountID uuid.UUID) error {
	deadline := time.NewTimer(provisionWait)
	defer deadline.Stop()

	ticker := time.NewTicker(provisionPoll)
	defer ticker.Stop()

	for {
		provisioned, err := provisioner.IsProvisioned(ctx, accountID)
		if err != nil {
			return err
		}
		if provisioned {
			logger.L.Info("accountctl: fxts_trading has the account", "account_id", accountID.String())
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			logger.L.Warn("accountctl: not provisioned yet; the command is published and the account is bound",
				"account_id", accountID.String(), "waited", provisionWait)
			return nil
		case <-ticker.C:
		}
	}
}

// requireTopic is the same startup rule the server follows: the topic is created
// by the deployment, with the partition count fxts_trading was built for.
func requireTopic(ctx context.Context, prod broker.Producer, topic string) error {
	exists, err := prod.TopicExists(ctx, topic)
	if err != nil {
		return fmt.Errorf("accountctl: cannot check whether topic %q exists: %w", topic, err)
	}
	if !exists {
		return fmt.Errorf("%w: %q; create it with the partition count fxts_trading was deployed with",
			broker.ErrTopicMissing, topic)
	}
	return nil
}
