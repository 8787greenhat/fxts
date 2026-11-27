//go:build integration

package risk

import (
	"context"
	"os"
	"sort"
	"testing"
	"time"
	"uuid"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"fxts_risk/internal/broker"
	"fxts_risk/internal/broker/kafka"
	"fxts_risk/internal/broker/pulsar"
	"fxts_risk/internal/model"
	"fxts_risk/internal/repo"
)

// This is the whole loop against a live stack: an open position read from trading's
// view, a FORCE_CLOSE produced the way the engine produces it, trading's answer on
// fx.trades, and the book afterwards saying the position is gone and the balance
// moved by exactly what the event said.
//
// It is the only test in this repository that changes anything outside itself:
// trading really closes the position it is asked to close, on whatever database
// INTEGRATION points at. Point it at the dev stack and nothing else:
//
//	podman compose up -d                       # in fxts_trading: postgres, redpanda, trading
//	psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' -f scripts/readonly-role.sql
//	INTEGRATION=1 go test -tags integration ./internal/risk -race -run TestForceCloseEndToEnd
//
// MQ_KIND picks the broker, as cmd/riskd does, so this proves the same loop on either
// transport. It defaults to kafka because that is the profile trading's plain
// `compose up` runs. A test that always talked Kafka would instead read a topic nobody
// is consuming while a trading on Pulsar never saw the command at all.
const (
	defaultTestDatabaseURL = "postgres://fxts_risk:fxts_risk@127.0.0.1:5433/fxts_trading?sslmode=disable"
	defaultTestBrokers     = "127.0.0.1:9092"
	defaultTestPulsarURL   = "pulsar://127.0.0.1:6650"
	defaultTestPulsarAdmin = "http://127.0.0.1:8082"
)

// transport is the broker-specific part of this loop: how the topics are checked, how
// a command is published, and how the answer is read back. The assertions after it are
// the same either way, which is the point — a close is a close.
type transport struct {
	// kind is named in the failure messages, so a test that timed out says which
	// broker it was waiting on.
	kind string

	// gate is the startup gate, and what it returns is the set everything else in
	// this run is built with — the same hand-off cmd/riskd makes, so the test cannot
	// reach a topic the gate did not check.
	gate func(ctx context.Context, topics []string) (*broker.Topics, error)

	// newReader subscribes fx.trades under a throwaway name. On Kafka that is a group
	// nothing else uses; on Pulsar it is a subscription of the same kind, and a
	// subscription is the broker's, so the reader registers its own removal.
	newReader func(ctx context.Context, topic, name string, verified *broker.Topics) (broker.Consumer, error)

	newProducer func(verified *broker.Topics) (broker.Producer, error)
}

func requireStack(t *testing.T) (dbURL, tradesTopic, ordersTopic string, tp transport) {
	t.Helper()
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a live stack; this test closes a real position")
	}

	dbURL = envOr("TEST_DATABASE_URL", defaultTestDatabaseURL)
	tradesTopic = envOr("TOPIC_TRADES", "fx.trades")
	ordersTopic = envOr("TOPIC_ORDERS", "fx.orders")

	switch kind := envOr("MQ_KIND", "kafka"); kind {
	case "kafka":
		brokers := splitBrokers(envOr("KAFKA_BROKERS", defaultTestBrokers))
		tp = transport{
			kind: "kafka",
			gate: func(ctx context.Context, topics []string) (*broker.Topics, error) {
				return kafka.Gate(ctx, brokers, topics)
			},
			newReader: func(_ context.Context, topic, name string, verified *broker.Topics) (broker.Consumer, error) {
				return kafka.NewConsumer(kafka.ConsumerOptions{
					Brokers:   brokers,
					Group:     name,
					Topics:    []string{topic},
					Verified:  verified,
					MaxPoll:   100,
					QueueSize: 8,
				})
			},
			newProducer: func(verified *broker.Topics) (broker.Producer, error) {
				return kafka.NewProducer(brokers, verified)
			},
		}

	case "pulsar":
		url := envOr("PULSAR_URL", defaultTestPulsarURL)
		adminURL := envOr("PULSAR_ADMIN_URL", defaultTestPulsarAdmin)
		tp = transport{
			kind: "pulsar",
			gate: func(ctx context.Context, topics []string) (*broker.Topics, error) {
				return pulsar.Gate(ctx, adminURL, topics)
			},
			newReader: func(_ context.Context, topic, name string, verified *broker.Topics) (broker.Consumer, error) {
				// Registered before subscribing so it runs last: the broker refuses to
				// delete a subscription while a consumer is connected to it, and the
				// test's consumer is closed by a defer that runs before t.Cleanup. A
				// subscription left behind would keep its cursor and the messages
				// published after it in trading's dev topic.
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					require.NoError(t, pulsar.DropSubscription(ctx, adminURL, topic, name))
				})

				return pulsar.NewConsumer(pulsar.ConsumerOptions{
					URL:          url,
					AdminURL:     adminURL,
					Topic:        topic,
					Verified:     verified,
					Subscription: name,
					// Key_Shared, as the service's own trade subscription is, so the answer
					// arrives in the order trading wrote it. Latest rather than from the
					// start: the reader joins before the command is sent, and replaying
					// other accounts' closes is noise rather than evidence.
					KeyShared:    true,
					ReceiverSize: 100,
					// The admin poll is off: this reader is here for the answer, and
					// fxts_risk_consumer_lag belongs to the service, not to a test.
					LagInterval: time.Hour,
				})
			},
			newProducer: func(verified *broker.Topics) (broker.Producer, error) {
				return pulsar.NewProducer(url, verified)
			},
		}

	default:
		t.Fatalf("MQ_KIND must be kafka or pulsar, got %q", kind)
	}
	return dbURL, tradesTopic, ordersTopic, tp
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func splitBrokers(s string) []string {
	out := []string{}
	for len(s) > 0 {
		i := -1
		for j := 0; j < len(s); j++ {
			if s[j] == ',' {
				i = j
				break
			}
		}
		if i < 0 {
			out = append(out, s)
			return out
		}
		out = append(out, s[:i])
		s = s[i+1:]
	}
	return out
}

// openOrders sorts a snapshot's positions by order_id, so a test run picks the same
// position whenever the database has not changed underneath it.
func openOrders(snap repo.Snapshot) []repo.OrderRow {
	out := append([]repo.OrderRow(nil), snap.Orders...)
	sort.Slice(out, func(i, j int) bool { return out[i].OrderID.Compare(out[j].OrderID) < 0 })
	return out
}

func TestForceCloseEndToEnd(t *testing.T) {
	dbURL, tradesTopic, ordersTopic, tp := requireStack(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	verified, err := tp.gate(ctx, []string{ordersTopic, tradesTopic})
	require.NoError(t, err)

	db, err := repo.Open(ctx, dbURL, 4)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Ping(ctx))
	require.NoError(t, db.CheckViews(ctx, []string{"gateway_accounts", "gateway_orders"}))

	before, err := db.Snapshot(ctx)
	require.NoError(t, err)

	positions := openOrders(before)
	if len(positions) == 0 {
		t.Skip("the dev book has no open position to close; place one in fxts_trading first")
	}
	target := positions[0]

	// The answer is what proves the loop, so the reader joins before the command is
	// sent: a cursor starting at the end of the topic cannot see a reply that arrived
	// before it subscribed.
	answers := make(chan model.Event, 32)
	// A throwaway cursor, named for this run: this test is not the service's trade
	// consumer, and on Pulsar a subscription name is the broker's, so a name reused
	// across runs would inherit where an earlier run stopped.
	cons, err := tp.newReader(ctx, tradesTopic, "fxts-risk-e2e-"+uuid.NewV7().String(), verified)
	require.NoError(t, err)
	defer func() { require.NoError(t, cons.Close()) }()

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		_ = cons.Start(runCtx, func(_ context.Context, job broker.Job) error {
			for _, m := range job.Msgs {
				evn, err := model.ParseEvent(m.Value)
				if err != nil {
					continue
				}
				select {
				case answers <- evn:
				default:
				}
			}
			// Moved after reading, which is what the service's own consumer does and
			// is harmless here: this cursor belongs to no decision, and its name is
			// deleted at the end of the run.
			return job.Commit()
		})
	}()

	// Give the reader time to join and reach the end of the topic before producing.
	time.Sleep(2 * time.Second)

	commandID := uuid.NewV7()
	closeID := uuid.NewV7()
	value := model.ClosePayload{
		CommandID: commandID, AccountID: target.AccountID, CloseID: closeID, OrderID: target.OrderID,
	}.Marshal()

	prod, err := tp.newProducer(verified)
	require.NoError(t, err)
	defer func() { require.NoError(t, prod.Close()) }()

	msg := broker.Message{
		Topic:   ordersTopic,
		Key:     target.AccountID.String(),
		Value:   value,
		Headers: map[string]string{"source": model.SourceRiskEngine},
	}
	require.NoError(t, prod.Produce(ctx, []broker.Message{msg}))
	t.Logf("asking trading to close order %s (%s %s) on account %s",
		target.OrderID, target.Side, target.Symbol, target.AccountID)

	var answer model.Event
	deadline := time.After(30 * time.Second)
	for answer.CommandID != commandID {
		select {
		case <-deadline:
			t.Fatalf("trading never answered command_id %s on %s within 30s. Is fxts_trading running on %s, and is its fxts-trading-orders subscription consuming?",
				commandID, tradesTopic, tp.kind)
		case evn := <-answers:
			if evn.CommandID == commandID {
				answer = evn
			}
		}
	}

	require.Equal(t, model.CommandForceClose, answer.CommandType,
		"trading answers the command that was sent, under the name it was sent as")
	require.Equal(t, model.SourceRiskEngine, answer.Source,
		"the source is what records why the position was closed")
	require.NotEqual(t, uuid.Nil().String(), answer.AccountID,
		"an OK event names the account it moved")

	if answer.Status != model.StatusOK {
		t.Fatalf("trading refused with %s: %s", answer.Code(), answer.Error)
	}

	data, err := answer.CloseData()
	require.NoError(t, err)
	require.Equal(t, target.OrderID.String(), data.OrderID)
	require.Equal(t, target.Symbol, data.Symbol)
	require.True(t, data.CloseQuote.IsPositive(), "a close is priced, never at zero")

	change := data.BalanceChange
	if !change.IsZero() {
		require.True(t, change.Equal(decimal.RequireFromString(change.String())),
			"the delta survives as the exact decimal trading wrote")
	}

	// The book afterwards: the position is no longer open, and the account moved by
	// exactly the delta the event carried. A view that disagrees with trading here is
	// a view that would liquidate against a position that no longer exists.
	after, err := db.Snapshot(ctx)
	require.NoError(t, err)

	for _, row := range after.Orders {
		require.NotEqual(t, target.OrderID, row.OrderID,
			"the closed order is still reported OPEN — trading's view did not follow its own event")
	}

	got, ok := accountRow(after, target.AccountID)
	require.True(t, ok, "the account is still in the view after its position closed")
	was, ok := accountRow(before, target.AccountID)
	require.True(t, ok)
	require.Equal(t, was.Balance.Add(change).StringFixed(8), got.Balance.StringFixed(8),
		"balance_after is balance plus balance_change, which is what the engine credits from the event")

	if data.BalanceAfter != nil {
		require.Equal(t, data.BalanceAfter.StringFixed(8), got.Balance.StringFixed(8),
			"the post-state in the event agrees with the row afterwards")
	}
}

func accountRow(snap repo.Snapshot, id uuid.UUID) (repo.AccountRow, bool) {
	for _, a := range snap.Accounts {
		if a.AccountID == id {
			return a, true
		}
	}
	return repo.AccountRow{}, false
}
