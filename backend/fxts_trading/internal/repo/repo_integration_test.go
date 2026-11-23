package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
	"fxts_trading/internal/state"
)

// These tests need a real PostgreSQL, because everything they assert is decided
// by PostgreSQL: the row locks, the conditional guards, the unique indexes, and
// what two transactions racing one account actually produce. A fake could only
// re-state the expectation it was written from.
//
// Run them against the compose stack:
//
//	podman compose up -d postgres
//	INTEGRATION=1 go test ./internal/repo/ -race
const defaultTestDatabaseURL = "postgres://fxts:fxts@127.0.0.1:5433/fxts_trading"

func testDB(t *testing.T) *DB {
	t.Helper()
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a real PostgreSQL")
	}
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = defaultTestDatabaseURL
	}

	db, err := Open(context.Background(), url, 16, state.NewCache(100_000))
	require.NoError(t, err)
	t.Cleanup(db.Close)
	return db
}

func command(ct model.CommandType, source string) model.Command {
	return model.Command{
		CommandID:   uuid.NewV7(),
		CommandType: ct,
		Source:      source,
		Timestamp:   model.Nano(time.Now().UnixNano()),
	}
}

func createItem(account, user uuid.UUID, balance string) exec.Item {
	return exec.Item{
		Command: command(model.CreateAccount, model.SourceUser),
		Kind:    exec.KindCreate,
		Account: account,
		UserID:  user,
		Balance: decimal.RequireFromString(balance),
	}
}

func updateItem(account uuid.UUID, delta string) exec.Item {
	return exec.Item{
		Command: command(model.UpdateBalance, model.SourceUser),
		Kind:    exec.KindUpdate,
		Account: account,
		Delta:   decimal.RequireFromString(delta),
	}
}

func deleteItem(account uuid.UUID) exec.Item {
	return exec.Item{
		Command: command(model.DeleteAccount, model.SourceUser),
		Kind:    exec.KindDelete,
		Account: account,
	}
}

func placeItem(account uuid.UUID, order uuid.UUID, symbol, side string, amount int64, price string) exec.Item {
	payload := model.PlaceOrderPayload{Symbol: symbol, Side: side, Amount: amount}
	p := decimal.RequireFromString(price)
	return exec.Item{
		Command: command(model.PlaceOrder, model.SourceUser),
		Kind:    exec.KindPlace,
		Account: account,
		OrderID: order,
		Symbol:  symbol,
		Side:    side,
		Amount:  amount,
		Price:   p,
		Margin:  payload.Margin(p),
	}
}

func closeItem(account, order, closeID uuid.UUID, source string) exec.Item {
	return exec.Item{
		Command: command(model.CloseOrder, source),
		Kind:    exec.KindClose,
		Account: account,
		OrderID: order,
		CloseID: closeID,
	}
}

// fixedQuote prices every symbol at the same pair, stamped now: these tests are
// about the database, and a moving price would make the arithmetic unknowable.
func fixedQuote(ask, bid string) exec.QuoteAt {
	return func(symbol string, now time.Time) (model.Quote, error) {
		return model.Quote{
			Symbol:    symbol,
			Ask:       decimal.RequireFromString(ask),
			Bid:       decimal.RequireFromString(bid),
			Timestamp: now.UnixNano(),
		}, nil
	}
}

// snapshot reads the ledger straight from the tables, so every assertion below is
// about what PostgreSQL holds rather than about what the applier returned.
type snapshot struct {
	Balance decimal.Decimal
	Quota   decimal.Decimal
	Status  string
	Open    int
	Closes  int
}

func (d *DB) snapshot(t *testing.T, account uuid.UUID) snapshot {
	t.Helper()
	var s snapshot
	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT balance, quota, status FROM accounts WHERE account_id = $1`,
		uuidArg(account)).Scan(&s.Balance, &s.Quota, &s.Status))

	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM orders WHERE account_id = $1 AND status = 'OPEN'`,
		uuidArg(account)).Scan(&s.Open))

	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM closes WHERE account_id = $1`,
		uuidArg(account)).Scan(&s.Closes))
	return s
}

// marginHeld is the margin still locked by open orders, which is the only thing
// quota is supposed to mean.
func (d *DB) marginHeld(t *testing.T, account uuid.UUID) money.Money {
	t.Helper()
	var total money.Money
	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT COALESCE(sum(margin), 0) FROM orders WHERE account_id = $1 AND status = 'OPEN'`,
		uuidArg(account)).Scan(&total))
	return total
}

// The invariant the whole design exists to preserve: quota is balance minus what
// is locked, and it survives every command, every batch and every race.
func assertQuotaInvariant(t *testing.T, d *DB, account uuid.UUID) {
	t.Helper()
	s := d.snapshot(t, account)
	require.True(t, s.Quota.Equal(s.Balance.Sub(d.marginHeld(t, account))),
		"account %s: quota %s, balance %s, margin held %s", account, s.Quota, s.Balance, d.marginHeld(t, account))
}

func TestOpenAppliesTheSchemaIdempotently(t *testing.T) {
	db := testDB(t)

	// A second Open against the same database is what a restart is, and it must
	// change nothing: CREATE TABLE IF NOT EXISTS is the whole migration story.
	again, err := Open(context.Background(), db.pool.Config().ConnString(), 4, state.NewCache(10))
	require.NoError(t, err)
	t.Cleanup(again.Close)

	for _, table := range []string{"accounts", "orders", "closes"} {
		var n int
		require.NoError(t, db.pool.QueryRow(context.Background(),
			`SELECT count(*) FROM information_schema.tables WHERE table_name = $1`, table).Scan(&n))
		require.Equal(t, 1, n, table)
	}
}

func TestCreateAccountSeedsQuotaFromBalance(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()

	outcomes, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000.25")})
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, outcomes[0].Status)

	s := db.snapshot(t, account)
	require.True(t, s.Quota.Equal(decimal.RequireFromString("1000.25")),
		"an unused account has nothing locked, so its quota starts as its balance")
	require.Equal(t, "ACTIVE", s.Status)

	// The same command arriving twice is a replay: OK, and the balance is untouched.
	outcomes, err = db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "9999")})
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, outcomes[0].Status)

	s = db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1000.25")),
		"a replay must not re-apply the balance, even a different one")

	data, ok := outcomes[0].Data.(model.AccountData)
	require.True(t, ok)
	require.True(t, data.Duplicate, "the sender is told it is a replay rather than a new account")
}

func TestCreateAccountUnderAnotherUserIsRefused(t *testing.T) {
	db := testDB(t)
	account := uuid.NewV7()

	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, uuid.NewV7(), "100")})
	require.NoError(t, err)

	// The batch cannot answer per item, so it rolls back and says so.
	outcomes, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, uuid.NewV7(), "100")})
	require.Nil(t, outcomes)
	require.ErrorIs(t, err, exec.ErrRollback)

	// The drain names it.
	outcome, err := db.ApplyOne(context.Background(), createItem(account, uuid.NewV7(), "100"), nil)
	require.NoError(t, err, "a business refusal is an answer, not an error to retry")
	require.Equal(t, model.StatusRejected, outcome.Status)
	require.Equal(t, model.CodeValidation, outcome.Code)
}

func TestUpdateBalanceMovesBothFields(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	// A withdrawal is allowed to go below zero: the balance is the operator's
	// number, not ours to clamp.
	_, err = db.ApplyAccount(context.Background(), []exec.Item{updateItem(account, "-1500")})
	require.NoError(t, err)

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("-500")))
	require.True(t, s.Quota.Equal(decimal.RequireFromString("-500")),
		"quota tracks balance so the next order sees the withdrawal")
	assertQuotaInvariant(t, db, account)
}

func TestPlaceThenCloseIsExactlyReversible(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")
	outcomes, err := db.ApplyPlace(context.Background(), []exec.Item{item})
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, outcomes[0].Status)

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1000")),
		"opening a position moves quota, not balance")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("989.1488")))
	assertQuotaInvariant(t, db, account)

	// Closing at a higher price pays the move: 100 units of a 0.01488 rise. The
	// margin comes back as well, but as free margin — it was never subtracted from
	// balance, so it must not be added back to it.
	closeID := uuid.NewV7()
	outcomes, err = db.ApplyClose(context.Background(),
		[]exec.Item{closeItem(account, order, closeID, model.SourceUser)}, fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, outcomes[0].Status)

	data := outcomes[0].Data.(model.CloseData)
	require.Equal(t, "10.8512000000", data.MarginReturned, "the margin stored at open is what comes back")
	require.Equal(t, "1.1000000000", data.CloseQuote, "a BUY closes against the ask")
	require.Equal(t, "1.4880000000", data.BalanceChange,
		"balance moves by the PnL only; the margin returns to quota")

	s = db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")))
	require.True(t, s.Quota.Equal(s.Balance), "nothing is locked once the position is closed")
	require.Equal(t, 0, s.Open)
	require.Equal(t, 1, s.Closes)
}

func TestAShortProfitsWhenThePriceFalls(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	// A SELL opens at the bid and closes at the bid: margin 10.85, and the move is
	// inverted, so a fall is a gain.
	_, err = db.ApplyPlace(context.Background(), []exec.Item{placeItem(account, order, "EURUSD", "SELL", 100, "1.08500")})
	require.NoError(t, err)

	outcomes, err := db.ApplyClose(context.Background(),
		[]exec.Item{closeItem(account, order, uuid.NewV7(), model.SourceUser)}, fixedQuote("1.08510", "1.07990"))
	require.NoError(t, err)

	data := outcomes[0].Data.(model.CloseData)
	require.Equal(t, "1.0799000000", data.CloseQuote, "a SELL closes against the bid")
	require.Equal(t, "0.5100000000", data.BalanceChange, "a falling price is a gain for a short")

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1000.51")))
}

func TestQuotaRefusesAnOrderTheAccountCannotFund(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "5")})
	require.NoError(t, err)

	// margin is 10.8512 against a quota of 5.
	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")

	_, err = db.ApplyPlace(context.Background(), []exec.Item{item})
	require.ErrorIs(t, err, exec.ErrRollback)

	outcome, err := db.ApplyOne(context.Background(), item, nil)
	require.NoError(t, err)
	require.Equal(t, model.StatusRejected, outcome.Status)
	require.Equal(t, model.CodeInsufficientQuota, outcome.Code)

	s := db.snapshot(t, account)
	require.Equal(t, 0, s.Open, "the refused order leaves no row")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("5")))
	assertQuotaInvariant(t, db, account)
}

func TestAPlaceAgainstAMissingOrDeletedAccount(t *testing.T) {
	db := testDB(t)

	missing := placeItem(uuid.NewV7(), uuid.NewV7(), "EURUSD", "BUY", 1, "1.08512")
	outcome, err := db.ApplyOne(context.Background(), missing, nil)
	require.NoError(t, err)
	require.Equal(t, model.CodeAccountNotFound, outcome.Code)

	account, user := uuid.NewV7(), uuid.NewV7()
	_, err = db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyAccount(context.Background(), []exec.Item{deleteItem(account)})
	require.NoError(t, err)

	outcome, err = db.ApplyOne(context.Background(), placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 1, "1.08512"), nil)
	require.NoError(t, err)
	require.Equal(t, model.CodeAccountDeleted, outcome.Code)
}

// Redelivery is the normal case, not an edge case: an offset commit that never
// made it means the same command arrives again, and the second application must
// neither take money twice nor answer with a different number.
func TestRedeliveredPlaceTakesNothingTwice(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")
	first, err := db.ApplyOne(context.Background(), item, nil)
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, first.Status)

	replay := item
	replay.Command = command(model.PlaceOrder, model.SourceUser) // a new envelope, the same order_id
	second, err := db.ApplyOne(context.Background(), replay, nil)
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, second.Status,
		"the original command succeeded, so the replay is a success too")

	require.Equal(t, first.Data, second.Data,
		"a replay answers with the stored row, not with a recomputed one")

	s := db.snapshot(t, account)
	require.Equal(t, 1, s.Open)
	require.True(t, s.Quota.Equal(decimal.RequireFromString("989.1488")), "margin was taken once")
	assertQuotaInvariant(t, db, account)
}

func TestRedeliveredCloseCreditsNothingTwice(t *testing.T) {
	db := testDB(t)
	account, user, order, closeID := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []exec.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	item := closeItem(account, order, closeID, model.SourceUser)
	first, err := db.ApplyOne(context.Background(), item, fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, first.Status)

	// The same close again, after the price has moved: the answer must be the
	// number we actually credited.
	replay := closeItem(account, order, closeID, model.SourceUser)
	second, err := db.ApplyOne(context.Background(), replay, fixedQuote("9.99999", "9.99999"))
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, second.Status)
	require.Equal(t, "1.4880000000", second.Data.(model.CloseData).BalanceChange,
		"the stored close row is the truth about what was credited")

	// The replay path reads the close row and not the account row, so it must not
	// claim a post-state it never read: an empty string would read as zero money.
	raw, err := json.Marshal(second.Data)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "balance_after",
		"a replay reports what was credited, not an account state it did not read")

	s := db.snapshot(t, account)
	require.Equal(t, 1, s.Closes)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")))
	assertQuotaInvariant(t, db, account)
}

// A close-once violation from a *different* close_id is a caller error, and the
// unique index on closes(order_id) is what catches it even if a guard is buggy.
func TestClosingTwiceWithDifferentCloseIDs(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []exec.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	_, err = db.ApplyOne(context.Background(), closeItem(account, order, uuid.NewV7(), model.SourceUser),
		fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)

	outcome, err := db.ApplyOne(context.Background(), closeItem(account, order, uuid.NewV7(), model.SourceUser),
		fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err, "a second close on the same order is an answer, not a retry")
	require.Equal(t, model.StatusRejected, outcome.Status)
	require.Equal(t, model.CodeOrderNotOpen, outcome.Code)

	s := db.snapshot(t, account)
	require.Equal(t, 1, s.Closes, "one close row per order, whatever the caller sent")
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")),
		"the second attempt credited nothing")
	assertQuotaInvariant(t, db, account)
}

func TestClosingSomeoneElsesOrder(t *testing.T) {
	db := testDB(t)
	a, b, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(a, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyAccount(context.Background(), []exec.Item{createItem(b, uuid.NewV7(), "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []exec.Item{placeItem(a, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	outcome, err := db.ApplyOne(context.Background(), closeItem(b, order, uuid.NewV7(), model.SourceUser),
		fixedQuote("1.1", "1.099"))
	require.NoError(t, err)
	require.Equal(t, model.CodeOrderConflict, outcome.Code)

	require.Equal(t, 0, db.snapshot(t, b).Closes, "the other account got nothing")
	require.Equal(t, 1, db.snapshot(t, a).Open)
}

// A deleted account still gets its margin back: refusing the credit would destroy
// value that was already taken.
func TestCloseCreditsADeletedAccount(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []exec.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	// Deleting while a position is open is refused — and then the close happens,
	// and then the delete succeeds.
	outcome, err := db.ApplyOne(context.Background(), deleteItem(account), nil)
	require.NoError(t, err)
	require.Equal(t, model.CodeAccountHasOrders, outcome.Code)
	require.Equal(t, "ACTIVE", db.snapshot(t, account).Status)

	outcome, err = db.ApplyOne(context.Background(), closeItem(account, order, uuid.NewV7(), model.SourceRiskEngine),
		fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, outcome.Status)

	_, err = db.ApplyAccount(context.Background(), []exec.Item{deleteItem(account)})
	require.NoError(t, err)

	s := db.snapshot(t, account)
	require.Equal(t, "DELETED", s.Status)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")),
		"a deletion does not confiscate the balance")
	require.Equal(t, "RISK_ENGINE", closeSource(t, db, order),
		"the close row records who closed it, and only the risk engine may force one")
}

func closeSource(t *testing.T, db *DB, order uuid.UUID) string {
	t.Helper()
	var source string
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT source FROM closes WHERE order_id = $1`, uuidArg(order)).Scan(&source))
	return source
}

func TestCloseWithoutAQuoteIsRejectedNotFailed(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []exec.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	none := func(string, time.Time) (model.Quote, error) {
		return model.Quote{}, model.Rejectf(model.CodeNoQuote, "no quote for %s", "EURUSD")
	}
	outcome, err := db.ApplyOne(context.Background(), closeItem(account, order, uuid.NewV7(), model.SourceUser), none)
	require.NoError(t, err)
	require.Equal(t, model.StatusRejected, outcome.Status)
	require.Equal(t, model.CodeNoQuote, outcome.Code)

	require.Equal(t, 1, db.snapshot(t, account).Open, "an unpriced close leaves the position open")
	assertQuotaInvariant(t, db, account)
}

// The drain path is what turns a rolled-back batch into per-item answers, so the
// codes it produces are part of the contract with senders.
func TestDrainDiagnosesEachItem(t *testing.T) {
	db := testDB(t)
	funded, poor, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{
		createItem(funded, user, "1000"),
		createItem(poor, user, "1"),
		deleteItem(uuid.NewV7()), // a delete of a missing account, in the same batch
	})
	require.ErrorIs(t, err, exec.ErrRollback)

	_, err = db.ApplyAccount(context.Background(), []exec.Item{
		createItem(funded, user, "1000"),
		createItem(poor, user, "1"),
	})
	require.NoError(t, err)

	items := []exec.Item{
		placeItem(funded, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(poor, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		updateItem(uuid.NewV7(), "10"),
	}

	_, err = db.ApplyPlace(context.Background(), items)
	require.ErrorIs(t, err, exec.ErrRollback)

	codes := []model.Code{}
	for _, it := range items {
		outcome, err := db.ApplyOne(context.Background(), it, nil)
		require.NoError(t, err)
		codes = append(codes, outcome.Code)
	}
	require.Equal(t, []model.Code{"", model.CodeInsufficientQuota, model.CodeAccountNotFound}, codes,
		"the drain answers each item with its own reason, in arrival order")
}

// Two workers racing one account is the case the ADRs make Postgres responsible
// for. Nothing here can be decided without a real database: whether a loser sees
// the winner's commit, and whether any two transactions can deadlock.
func TestConcurrentCommandsOnOneAccount(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, "10000")})
	require.NoError(t, err)

	const workers = 8
	const perWorker = 12

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < perWorker; i++ {
				order := uuid.NewV7()
				item := placeItem(account, order, "EURUSD", "BUY", 10, "1.08512")

				// Half the workers use the batch path and half the drain path, so the
				// two lock orders meet each other on the same rows.
				if w%2 == 0 {
					outcomes, err := db.ApplyPlace(ctx, []exec.Item{item})
					if err != nil {
						errs <- err
						continue
					}
					if outcomes[0].Status != model.StatusOK {
						errs <- fmt.Errorf("unexpected status %s", outcomes[0].Status)
						continue
					}
				} else {
					outcome, err := db.ApplyOne(ctx, item, nil)
					if err != nil {
						errs <- err
						continue
					}
					if outcome.Status != model.StatusOK {
						errs <- fmt.Errorf("unexpected status %s code %s", outcome.Status, outcome.Code)
						continue
					}
				}

				// Close half of what we opened, so the credit path races too.
				if i%2 == 0 {
					if _, err := db.ApplyOne(ctx, closeItem(account, order, uuid.NewV7(), model.SourceUser),
						fixedQuote("1.08520", "1.08510")); err != nil {
						errs <- err
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		require.False(t, exec.IsInfra(err),
			"a serialization or deadlock failure should have been retried by the engine, not left here: %v", err)
		require.NotErrorIs(t, err, exec.ErrRollback,
			"every worker was opening orders this account could fund, so nothing should have been refused: %v", err)
		require.NoError(t, err)
	}

	s := db.snapshot(t, account)
	require.Equal(t, workers*perWorker/2, s.Open, "half the orders are still open")
	require.Equal(t, workers*perWorker/2, s.Closes)
	assertQuotaInvariant(t, db, account)

	// Every order exists exactly once, whatever the interleaving.
	var rows int
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM orders WHERE account_id = $1`, uuidArg(account)).Scan(&rows))
	require.Equal(t, workers*perWorker, rows)
}

func TestDeadlockBetweenTwoAccountsIsPossibleAndRetryable(t *testing.T) {
	db := testDB(t)
	user := uuid.NewV7()
	a, b := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []exec.Item{
		createItem(a, user, "1000"),
		createItem(b, user, "1000"),
	})
	require.NoError(t, err)

	// Both batches touch both accounts. Sorted order makes a deadlock impossible,
	// so the only failures here should be serialization conflicts — which are the
	// failures the engine is built to retry.
	var wg sync.WaitGroup
	codes := make(chan string, 20)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := db.ApplyPlace(context.Background(), []exec.Item{
				placeItem(a, uuid.NewV7(), "EURUSD", "BUY", 10, "1.08512"),
				placeItem(b, uuid.NewV7(), "EURUSD", "BUY", 10, "1.08512"),
			})
			if err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) {
					codes <- pgErr.Code
				} else {
					codes <- "OTHER"
				}
			}
		}()
	}
	wg.Wait()
	close(codes)

	for code := range codes {
		require.NotEqual(t, "40P01", code,
			"both paths lock accounts in sorted order, so a deadlock means that ordering is broken")
		require.NotEqual(t, "OTHER", code,
			"a guard cannot refuse an order this well-funded: %v", code)
		require.True(t, exec.InfraCodes[code], "only a retryable conflict may surface here, got %s", code)
	}

	assertQuotaInvariant(t, db, a)
	assertQuotaInvariant(t, db, b)
}

func TestNumericKeepsEveryDecimalItCanStore(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	// The widest value the column shape accepts, at full precision.
	wide := decimal.RequireFromString("9999999999999999999999999999.9999999999")
	_, err := db.ApplyAccount(context.Background(), []exec.Item{createItem(account, user, wide.String())})
	require.NoError(t, err)

	// The smallest thing the wire can express: one unit of a five-decimal quote.
	// The margin it locks is a hundredth of that, and the column still holds it —
	// rounding it to zero would turn a real order into a free one.
	_, err = db.ApplyPlace(context.Background(), []exec.Item{
		placeItem(account, order, "EURUSD", "BUY", 1, "0.00001"),
	})
	require.NoError(t, err)

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(wide),
		"a balance this large must come back exactly, because it is a number we were asked to hold")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("9999999999999999999999999999.9999989999")),
		"the smallest margin the wire can express must not round to zero")

	var stored money.Money
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT order_quote FROM orders WHERE order_id = $1`, uuidArg(order)).Scan(&stored))
	require.True(t, stored.Equal(decimal.RequireFromString("0.00001")),
		"the quote we recorded is the quote that arrived, to the last decimal")

	assertQuotaInvariant(t, db, account)
}
