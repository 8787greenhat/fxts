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
const (
	defaultTestDatabaseURL = "postgres://fxts_risk:fxts_risk@127.0.0.1:5433/fxts_trading?sslmode=disable"
	defaultTestBrokers     = "127.0.0.1:9092"
)

func requireStack(t *testing.T) (string, []string, string, string) {
	t.Helper()
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a live stack; this test closes a real position")
	}
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = defaultTestDatabaseURL
	}
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = defaultTestBrokers
	}
	trades := os.Getenv("TOPIC_TRADES")
	if trades == "" {
		trades = "fx.trades"
	}
	orders := os.Getenv("TOPIC_ORDERS")
	if orders == "" {
		orders = "fx.orders"
	}
	return url, splitBrokers(brokers), trades, orders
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
	url, brokers, tradesTopic, ordersTopic := requireStack(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	require.NoError(t, kafka.Gate(ctx, brokers, []string{ordersTopic, tradesTopic}))

	db, err := repo.Open(ctx, url, 4)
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
	// sent: a group starting at the end of the topic cannot see a reply that arrived
	// before it subscribed.
	answers := make(chan model.Event, 32)
	cons, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: brokers,
		// A throwaway group: this test is not the trade consumer, and committing
		// nothing keeps the service's own group untouched.
		Group:     "fxts-risk-e2e-" + uuid.NewV7().String(),
		Topics:    []string{tradesTopic},
		MaxPoll:   100,
		QueueSize: 8,
	})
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
			// Deliberately uncommitted: this group exists to read, once.
			return job.Commit()
		})
	}()

	// Give the group time to join and reach the end of the topic before producing.
	time.Sleep(2 * time.Second)

	commandID := uuid.NewV7()
	closeID := uuid.NewV7()
	value := model.ClosePayload{
		CommandID: commandID, AccountID: target.AccountID, CloseID: closeID, OrderID: target.OrderID,
	}.Marshal()

	prod, err := kafka.NewProducer(brokers)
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
			t.Fatalf("trading never answered command_id %s on %s within 30s. Is fxts_trading running, and is its %s group consuming?",
				commandID, tradesTopic, "fxts-trading-orders")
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
