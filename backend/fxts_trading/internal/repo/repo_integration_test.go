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

	db, err := Open(context.Background(), url, 16)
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

func createItem(account, user uuid.UUID, balance string) model.Item {
	return model.Item{
		Command: command(model.CreateAccount, model.SourceUser),
		Kind:    model.KindCreate,
		Account: account,
		UserID:  user,
		Balance: decimal.RequireFromString(balance),
	}
}

func updateItem(account uuid.UUID, delta string) model.Item {
	return model.Item{
		Command: command(model.UpdateBalance, model.SourceUser),
		Kind:    model.KindUpdate,
		Account: account,
		Delta:   decimal.RequireFromString(delta),
	}
}

func deleteItem(account uuid.UUID) model.Item {
	return model.Item{
		Command: command(model.DeleteAccount, model.SourceUser),
		Kind:    model.KindDelete,
		Account: account,
	}
}

func placeItem(account uuid.UUID, order uuid.UUID, symbol, side string, amount int64, price string) model.Item {
	payload := model.PlaceOrderPayload{Symbol: symbol, Side: side, Amount: amount}
	p := decimal.RequireFromString(price)
	return model.Item{
		Command: command(model.PlaceOrder, model.SourceUser),
		Kind:    model.KindPlace,
		Account: account,
		OrderID: order,
		Symbol:  symbol,
		Side:    side,
		Amount:  amount,
		Price:   p,
		Margin:  payload.Margin(p),
	}
}

func closeItem(account, order, closeID uuid.UUID, source string) model.Item {
	return model.Item{
		Command: command(model.CloseOrder, source),
		Kind:    model.KindClose,
		Account: account,
		OrderID: order,
		CloseID: closeID,
	}
}

// fixedQuote prices every symbol at the same pair, stamped now: these tests are
// about the database, and a moving price would make the arithmetic unknowable.
func fixedQuote(ask, bid string) model.QuoteAt {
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
	again, err := Open(context.Background(), db.pool.Config().ConnString(), 4)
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

	outcomes, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000.25")})
	require.NoError(t, err)
	require.Equal(t, model.StatusOK, outcomes[0].Status)

	s := db.snapshot(t, account)
	require.True(t, s.Quota.Equal(decimal.RequireFromString("1000.25")),
		"an unused account has nothing locked, so its quota starts as its balance")
	require.Equal(t, "ACTIVE", s.Status)

	// The same command arriving twice is a replay: OK, and the balance is untouched.
	outcomes, err = db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "9999")})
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

	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, uuid.NewV7(), "100")})
	require.NoError(t, err)

	// The batch cannot answer per item, so it rolls back and says so.
	outcomes, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, uuid.NewV7(), "100")})
	require.Nil(t, outcomes)
	require.ErrorIs(t, err, model.ErrRollback)

	// The drain names it.
	outcome, err := db.ApplyOne(context.Background(), createItem(account, uuid.NewV7(), "100"), nil)
	require.NoError(t, err, "a business refusal is an answer, not an error to retry")
	require.Equal(t, model.StatusRejected, outcome.Status)
	require.Equal(t, model.CodeValidation, outcome.Code)
}

func TestUpdateBalanceMovesBothFields(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	// A withdrawal is allowed to go below zero: the balance is the operator's
	// number, not ours to clamp.
	_, err = db.ApplyAccount(context.Background(), []model.Item{updateItem(account, "-1500")})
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
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")
	outcomes, err := db.ApplyPlace(context.Background(), []model.Item{item})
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
		[]model.Item{closeItem(account, order, closeID, model.SourceUser)}, fixedQuote("1.10000", "1.09990"))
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
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	// A SELL opens at the bid and closes at the bid: margin 10.85, and the move is
	// inverted, so a fall is a gain.
	_, err = db.ApplyPlace(context.Background(), []model.Item{placeItem(account, order, "EURUSD", "SELL", 100, "1.08500")})
	require.NoError(t, err)

	outcomes, err := db.ApplyClose(context.Background(),
		[]model.Item{closeItem(account, order, uuid.NewV7(), model.SourceUser)}, fixedQuote("1.08510", "1.07990"))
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
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "5")})
	require.NoError(t, err)

	// margin is 10.8512 against a quota of 5.
	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")

	outcomes, err := db.ApplyPlace(context.Background(), []model.Item{item})
	require.NoError(t, err, "a refused order is an answer, not a failed transaction")
	require.Equal(t, model.StatusRejected, outcomes[0].Status)
	require.Equal(t, model.CodeInsufficientQuota, outcomes[0].Code)

	// The one-at-a-time path reaches the same answer, because it is the same read of
	// the same row. Paths must not disagree about what the ledger says.
	outcome, err := db.ApplyOne(context.Background(), item, nil)
	require.NoError(t, err)
	require.Equal(t, model.StatusRejected, outcome.Status)
	require.Equal(t, model.CodeInsufficientQuota, outcome.Code)

	s := db.snapshot(t, account)
	require.Equal(t, 0, s.Open, "the refused order leaves no row")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("5")))
	assertQuotaInvariant(t, db, account)
}

// A batch is how commands travel, not what they mean. What else is in the same flush
// does not decide an order's answer — with one exception, stated in the second test
// below: an account is judged against the whole demand this flush makes of it.
func TestAPlaceBatchWritesWhatItCanAndAnswersTheRest(t *testing.T) {
	db := testDB(t)
	funded, poor, ghost, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(funded, user, "1000"),
		createItem(poor, user, "5"),
	})
	require.NoError(t, err)

	one, two := uuid.NewV7(), uuid.NewV7()
	items := []model.Item{
		placeItem(funded, one, "EURUSD", "BUY", 100, "1.08512"),
		placeItem(poor, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(ghost, uuid.NewV7(), "EURUSD", "BUY", 1, "1.08512"),
		placeItem(funded, two, "EURUSD", "SELL", 100, "1.08500"),
	}

	outcomes, err := db.ApplyPlace(context.Background(), items)
	require.NoError(t, err, "a refusal rolls back nothing")
	require.Equal(t, []model.Status{
		model.StatusOK, model.StatusRejected, model.StatusRejected, model.StatusOK,
	}, statuses(outcomes), "answers in arrival order, whatever else the batch held")
	require.Equal(t, []model.Code{
		"", model.CodeInsufficientQuota, model.CodeAccountNotFound, "",
	}, codes(outcomes))

	s := db.snapshot(t, funded)
	require.Equal(t, 2, s.Open, "both orders the account could fund were written")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("978.2988")),
		"one deduction of the two margins rather than one statement per order")
	require.Equal(t, 0, db.snapshot(t, poor).Open, "the refused order left no row")
	require.True(t, db.snapshot(t, poor).Quota.Equal(decimal.RequireFromString("5")))
	assertQuotaInvariant(t, db, funded)
	assertQuotaInvariant(t, db, poor)
}

func TestQuotaIsJudgedAgainstTheWholeDemandForOneAccount(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "15")})
	require.NoError(t, err)

	// Each margin is 10.8512: each would fit alone against a quota of 15, and none
	// of them can be accepted once the account is asked for three. Accepting the
	// ones that happen to come first would make the answer depend on the order the
	// commands were written in.
	items := []model.Item{
		placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
	}
	outcomes, err := db.ApplyPlace(context.Background(), items)
	require.NoError(t, err)
	require.Equal(t, []model.Code{
		model.CodeInsufficientQuota, model.CodeInsufficientQuota, model.CodeInsufficientQuota,
	}, codes(outcomes))

	s := db.snapshot(t, account)
	require.Equal(t, 0, s.Open)
	require.True(t, s.Quota.Equal(decimal.RequireFromString("15")),
		"a demand the account cannot meet takes nothing, not the part that happened to fit")
	assertQuotaInvariant(t, db, account)
}

// Redelivered commands can arrive together rather than one at a time, and two copies
// of one command inside one flush are the same case: one row, one answer each, no
// margin taken twice.
func TestAPlaceBatchOfRedeliveredOrdersWritesOneRow(t *testing.T) {
	db := testDB(t)
	account, fresh, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	other := uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(account, user, "1000"),
		createItem(fresh, other, "1000"),
	})
	require.NoError(t, err)

	order := uuid.NewV7()
	duplicated := uuid.NewV7()
	first, err := db.ApplyPlace(context.Background(),
		[]model.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	// The same order_id twice more, at a price that no longer exists in the feed:
	// the stored row answers, so the replay cannot report numbers the database never
	// used. The third copy differs only in side, which is an id collision. The last
	// two are one command that has not been written yet, arriving twice in one flush.
	items := []model.Item{
		placeItem(account, order, "EURUSD", "BUY", 100, "9.99999"),
		placeItem(account, order, "EURUSD", "BUY", 100, "9.99999"),
		placeItem(account, order, "EURUSD", "SELL", 100, "9.99999"),
		placeItem(fresh, duplicated, "EURUSD", "BUY", 100, "1.08512"),
		placeItem(fresh, duplicated, "EURUSD", "BUY", 100, "1.08512"),
	}

	outcomes, err := db.ApplyPlace(context.Background(), items)
	require.NoError(t, err)
	require.Equal(t, []model.Status{
		model.StatusOK, model.StatusOK, model.StatusRejected, model.StatusOK, model.StatusOK,
	}, statuses(outcomes))
	require.Equal(t, []model.Code{"", "", model.CodeOrderConflict, "", ""}, codes(outcomes))
	require.Equal(t, first[0].Data, outcomes[0].Data,
		"a replay answers with the stored row, not with the price it was re-priced at")

	require.Equal(t, 1, db.snapshot(t, account).Open, "the order row exists once")
	require.True(t, db.snapshot(t, account).Quota.Equal(decimal.RequireFromString("989.1488")),
		"the margin was taken once")
	require.Equal(t, 1, db.snapshot(t, fresh).Open)
	require.True(t, db.snapshot(t, fresh).Quota.Equal(decimal.RequireFromString("989.1488")))
	assertQuotaInvariant(t, db, account)
	assertQuotaInvariant(t, db, fresh)
}

// A close batch behaves the same way, and its refusals are the ones a sender can act
// on: an order that is not open, an order that belongs to someone else, a symbol
// nobody is quoting.
func TestACloseBatchClosesWhatItCanAndAnswersTheRest(t *testing.T) {
	db := testDB(t)
	a, b, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(a, user, "1000"),
		createItem(b, uuid.NewV7(), "1000"),
	})
	require.NoError(t, err)

	orderA, orderB, unquoted := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err = db.ApplyPlace(context.Background(), []model.Item{
		placeItem(a, orderA, "EURUSD", "BUY", 100, "1.08512"),
		placeItem(a, unquoted, "GBPUSD", "BUY", 10, "1.20000"),
		placeItem(b, orderB, "EURUSD", "SELL", 100, "1.08500"),
	})
	require.NoError(t, err)

	// b's position is already closed, by a close_id this batch carries again.
	committed := uuid.NewV7()
	_, err = db.ApplyClose(context.Background(),
		[]model.Item{closeItem(b, orderB, committed, model.SourceUser)}, quotesExcept("GBPUSD"))
	require.NoError(t, err)

	items := []model.Item{
		closeItem(a, orderA, uuid.NewV7(), model.SourceUser),
		closeItem(a, unquoted, uuid.NewV7(), model.SourceUser),
		closeItem(b, orderB, committed, model.SourceUser),
		closeItem(b, orderB, uuid.NewV7(), model.SourceUser),
		closeItem(a, orderB, uuid.NewV7(), model.SourceUser),
		closeItem(a, uuid.NewV7(), uuid.NewV7(), model.SourceUser),
	}
	outcomes, err := db.ApplyClose(context.Background(), items, quotesExcept("GBPUSD"))
	require.NoError(t, err)
	require.Equal(t, []model.Status{
		model.StatusOK, model.StatusRejected, model.StatusOK,
		model.StatusRejected, model.StatusRejected, model.StatusRejected,
	}, statuses(outcomes))
	require.Equal(t, []model.Code{
		"", model.CodeNoQuote, "",
		model.CodeOrderNotOpen, model.CodeOrderConflict, model.CodeOrderNotOpen,
	}, codes(outcomes))

	// The replay reports what was credited, and no post-state it did not read.
	data := outcomes[2].Data.(model.CloseData)
	require.Equal(t, "-1.4900000000", data.BalanceChange,
		"the stored close row is the truth about what was credited")
	require.Empty(t, data.BalanceAfter, "a replay reads the close row, not the account row")
	raw, err := json.Marshal(outcomes[2].Data)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "balance_after")

	s := db.snapshot(t, a)
	require.Equal(t, 1, s.Open, "an unpriced close leaves the position open, as a one-at-a-time close does")
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")))
	assertQuotaInvariant(t, db, a)

	s = db.snapshot(t, b)
	require.Equal(t, 1, s.Closes, "one close row for one order, whatever the batch carried")
	require.True(t, s.Balance.Equal(decimal.RequireFromString("998.51")))
	assertQuotaInvariant(t, db, b)
}

// Two copies of one close inside one flush credit the position once, and the second
// copy reports the numbers the first one actually wrote.
func TestACloseBatchOfTheSameCloseCreditsOnce(t *testing.T) {
	db := testDB(t)
	account, user, order, closeID := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(),
		[]model.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	items := []model.Item{
		closeItem(account, order, closeID, model.SourceUser),
		closeItem(account, order, closeID, model.SourceUser),
	}
	outcomes, err := db.ApplyClose(context.Background(), items, fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)
	require.Equal(t, []model.Status{model.StatusOK, model.StatusOK}, statuses(outcomes))

	first := outcomes[0].Data.(model.CloseData)
	second := outcomes[1].Data.(model.CloseData)
	require.Equal(t, "1.4880000000", first.BalanceChange)
	require.Equal(t, first.BalanceChange, second.BalanceChange)
	require.NotEmpty(t, first.BalanceAfter, "the copy that wrote the close reports the account's post-state")
	require.Empty(t, second.BalanceAfter, "the copy that wrote nothing cannot report one")

	s := db.snapshot(t, account)
	require.Equal(t, 1, s.Closes)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")), "credited once")
	assertQuotaInvariant(t, db, account)
}

// The account batch is the one that still answers as a whole: a conditional statement
// cannot say whether an account is missing, deleted, or holding positions, so the
// transaction rolls back and the drain names each command. Provisioning commands are
// not the hot path, and the drain costs nothing they do not need.
func TestAnAccountBatchRollsBackForTheDrainToDiagnose(t *testing.T) {
	db := testDB(t)
	funded, poor, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(funded, user, "1000"),
		createItem(poor, user, "1"),
	})
	require.NoError(t, err)

	// A create that replays, an update of an account that does not exist, and a
	// delete that would have succeeded: the guard cannot say which reason it refused
	// for, so the transaction rolls back and nothing this batch held is written.
	items := []model.Item{
		createItem(funded, user, "1000"),
		updateItem(uuid.NewV7(), "10"),
		deleteItem(poor),
	}
	_, err = db.ApplyAccount(context.Background(), items)
	require.ErrorIs(t, err, model.ErrRollback)
	require.True(t, db.snapshot(t, poor).Balance.Equal(decimal.RequireFromString("1")),
		"the batch committed nothing, including the commands that were valid")

	// The drain is what turns that into answers: the same items, one at a time, each
	// with its own reason, in arrival order.
	codes := []model.Code{}
	for _, it := range items {
		outcome, err := db.ApplyOne(context.Background(), it, nil)
		require.NoError(t, err)
		codes = append(codes, outcome.Code)
	}
	require.Equal(t, []model.Code{"", model.CodeAccountNotFound, ""}, codes)

	require.True(t, db.snapshot(t, funded).Balance.Equal(decimal.RequireFromString("1000")),
		"a replayed create changed nothing")
	require.Equal(t, "DELETED", db.snapshot(t, poor).Status,
		"the delete that was valid on its own is what the drain made it")
	assertQuotaInvariant(t, db, funded)
	assertQuotaInvariant(t, db, poor)
}

func statuses(outcomes []model.Outcome) []model.Status {
	out := make([]model.Status, 0, len(outcomes))
	for _, o := range outcomes {
		out = append(out, o.Status)
	}
	return out
}

func codes(outcomes []model.Outcome) []model.Code {
	out := make([]model.Code, 0, len(outcomes))
	for _, o := range outcomes {
		out = append(out, o.Code)
	}
	return out
}

// quotesExcept prices every symbol but the named one, which is how a batch with one
// unpriced position is built: a symbol nobody quotes is that order's answer, not the
// batch's.
func quotesExcept(unpriced string) model.QuoteAt {
	fixed := fixedQuote("1.10000", "1.09990")
	return func(symbol string, now time.Time) (model.Quote, error) {
		if symbol == unpriced {
			return model.Quote{}, model.Rejectf(model.CodeNoQuote, "no quote for %s", symbol)
		}
		return fixed(symbol, now)
	}
}

// Two workers racing one account is the case the ADRs make Postgres responsible
// for. Nothing here can be decided without a real database: whether a loser sees
// the winner's commit, and whether any two transactions can deadlock.
func TestConcurrentCommandsOnOneAccount(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "10000")})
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
					outcomes, err := db.ApplyPlace(ctx, []model.Item{item})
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
		require.NotErrorIs(t, err, model.ErrRollback,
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
	_, err := db.ApplyAccount(context.Background(), []model.Item{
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
			_, err := db.ApplyPlace(context.Background(), []model.Item{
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
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, wide.String())})
	require.NoError(t, err)

	// The smallest thing the wire can express: one unit of a five-decimal quote.
	// The margin it locks is a hundredth of that, and the column still holds it —
	// rounding it to zero would turn a real order into a free one.
	_, err = db.ApplyPlace(context.Background(), []model.Item{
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
