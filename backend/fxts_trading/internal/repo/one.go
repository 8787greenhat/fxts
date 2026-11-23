package repo

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
	"fxts_trading/internal/state"
)

// ApplyOne runs a single command in its own transaction and names the exact
// reason it failed. This is the drain path: a rolled-back batch has told us
// nothing about which item was at fault, so each item is replayed here.
//
// A business refusal comes back as an Outcome with a nil error — retrying cannot
// make it succeed. Only database trouble comes back as an error, which is what the
// engine retries.
func (d *DB) ApplyOne(ctx context.Context, it exec.Item, at exec.QuoteAt) (exec.Outcome, error) {
	inner := d.accountOne
	switch it.Kind {
	case exec.KindPlace:
		inner = func(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
			return d.placeOne(ctx, tx, it)
		}
	case exec.KindClose:
		inner = func(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
			return d.closeOne(ctx, tx, it, at)
		}
	}
	return d.oneTx(ctx, func(ctx context.Context, tx pgx.Tx) (exec.Outcome, error) {
		return inner(ctx, tx, it)
	})
}

// placeOne locks the account row first, so the quota it reads is the quota it
// writes: once the lock is held no conditional guard is needed, and a refusal comes
// back as a fact rather than as a missing row.
func (d *DB) placeOne(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
	var status string
	var balance, quota pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT status, balance, quota FROM accounts WHERE account_id = $1 FOR UPDATE`,
		uuidArg(it.Account)).Scan(&status, &balance, &quota)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, model.Rejectf(model.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return exec.Outcome{}, err
	}
	if status != "ACTIVE" {
		return rejected(it, model.Rejectf(model.CodeAccountDeleted, "account %s is deleted", it.Account)), nil
	}

	q, err := money.FromNumeric(quota)
	if err != nil {
		return exec.Outcome{}, err
	}
	if q.LessThan(it.Margin) {
		return rejected(it, model.Rejectf(model.CodeInsufficientQuota,
			"quota %s below margin %s", q, it.Margin)), nil
	}

	at := int64(it.Command.Timestamp)
	tag, err := tx.Exec(ctx, `
		INSERT INTO orders (order_id, account_id, symbol, side, amount,
			order_quote, margin, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'OPEN', $8, $8)
		ON CONFLICT (order_id) DO NOTHING`,
		uuidArg(it.OrderID), uuidArg(it.Account), it.Symbol, it.Side, it.Amount,
		money.ToNumeric(it.Price), money.ToNumeric(it.Margin), at)
	if err != nil {
		return exec.Outcome{}, err
	}
	if tag.RowsAffected() == 0 {
		return echoOrder(ctx, tx, it)
	}

	var afterBalance, afterQuota pgtype.Numeric
	if err := tx.QueryRow(ctx, `
		UPDATE accounts SET quota = quota - $1, updated_at = $2
		 WHERE account_id = $3 RETURNING balance, quota`,
		money.ToNumeric(it.Margin), time.Now().UnixNano(), uuidArg(it.Account)).
		Scan(&afterBalance, &afterQuota); err != nil {
		return exec.Outcome{}, err
	}
	if _, err := d.remember(it.Account, afterBalance, afterQuota); err != nil {
		return exec.Outcome{}, err
	}
	return exec.OK(it, model.NewPlaceOrderData(
		it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)), nil
}

// echoOrder answers a redelivered PLACE_ORDER. The row already exists, so the
// original command succeeded; if it matches field for field we report success
// again rather than pretending the retry is a new order. Anything else is a real id
// collision, which no amount of replaying resolves.
//
// A replay writes nothing, so the transaction is rolled back by oneTx either way:
// the answer comes from the row the first attempt committed.
func echoOrder(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
	var rawAccount pgtype.UUID
	var symbol, side string
	var amount int64
	var quote, margin pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT account_id, symbol, side, amount, order_quote, margin
		  FROM orders WHERE order_id = $1`, uuidArg(it.OrderID)).
		Scan(&rawAccount, &symbol, &side, &amount, &quote, &margin)
	if err != nil {
		return exec.Outcome{}, err
	}
	if uuidOf(rawAccount) != it.Account || symbol != it.Symbol ||
		side != it.Side || amount != it.Amount {
		return rejected(it, model.Rejectf(model.CodeOrderConflict,
			"order %s already exists with different fields", it.OrderID)), nil
	}
	price, err := money.FromNumeric(quote)
	if err != nil {
		return exec.Outcome{}, err
	}
	m, err := money.FromNumeric(margin)
	if err != nil {
		return exec.Outcome{}, err
	}
	return exec.OK(it, model.NewPlaceOrderData(it.OrderID, symbol, side, amount, price, m)), nil
}

// closeOne locks the account row and then the order row — the same order placeOne
// and the batch path take them in. Two paths acquiring the same two rows in
// opposite orders is exactly how a deadlock appears under load, and 40P01 costs a
// retry.
//
// A close credits a DELETED account too: the margin was already taken, so refusing
// the credit would destroy value. Hence no status guard on the account.
func (d *DB) closeOne(ctx context.Context, tx pgx.Tx, it exec.Item, at exec.QuoteAt) (exec.Outcome, error) {
	var balance, quota pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT balance, quota FROM accounts WHERE account_id = $1 FOR UPDATE`, uuidArg(it.Account)).
		Scan(&balance, &quota)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, model.Rejectf(model.CodeAccountNotFound,
			"account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return exec.Outcome{}, err
	}

	var rawAccount pgtype.UUID
	var symbol, side, status string
	var amount int64
	var margin, openQuote pgtype.Numeric
	err = tx.QueryRow(ctx, `
		SELECT account_id, symbol, side, amount, margin, order_quote, status
		  FROM orders WHERE order_id = $1 FOR UPDATE`, uuidArg(it.OrderID)).
		Scan(&rawAccount, &symbol, &side, &amount, &margin, &openQuote, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, model.Rejectf(model.CodeOrderNotOpen,
			"order %s does not exist", it.OrderID)), nil
	}
	if err != nil {
		return exec.Outcome{}, err
	}

	accountID := uuidOf(rawAccount)
	if accountID != it.Account {
		return rejected(it, model.Rejectf(model.CodeOrderConflict,
			"order %s belongs to account %s, not %s", it.OrderID, accountID, it.Account)), nil
	}

	r := orderRow{AccountID: accountID, Symbol: symbol, Side: side, Amount: amount}
	if r.Margin, err = money.FromNumeric(margin); err != nil {
		return exec.Outcome{}, err
	}
	if r.Quote, err = money.FromNumeric(openQuote); err != nil {
		return exec.Outcome{}, err
	}
	// The row, not the payload, decides the arithmetic from here on.
	it.Symbol, it.Side, it.Amount, it.Margin = symbol, side, amount, r.Margin

	if status != "OPEN" {
		return echoClose(ctx, tx, it)
	}

	now := time.Now()
	quote, err := at(symbol, now)
	if err != nil {
		return rejected(it, rejectFromErr(err)), nil
	}
	it.CloseQuote = closePrice(side, quote)
	it.BalanceChange = realizedPnl(r, it.CloseQuote)

	tag, err := tx.Exec(ctx, `
		INSERT INTO closes (close_id, order_id, account_id, symbol, amount,
			close_quote, balance_change, source, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (close_id) DO NOTHING`,
		uuidArg(it.CloseID), uuidArg(it.OrderID), uuidArg(it.Account), symbol, amount,
		money.ToNumeric(it.CloseQuote), money.ToNumeric(it.BalanceChange),
		it.Command.Source, int64(it.Command.Timestamp))
	if err != nil {
		// The other unique index, on order_id, can fire here: a different close_id
		// closing an order that is already closed. That is a business answer, not
		// something a retry fixes.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return rejected(it, model.Rejectf(model.CodeOrderNotOpen,
				"order %s was closed by a different close_id", it.OrderID)), nil
		}
		return exec.Outcome{}, err
	}
	if tag.RowsAffected() == 0 {
		return echoClose(ctx, tx, it)
	}

	// The order row is locked, so this cannot fail to find it.
	if _, err := tx.Exec(ctx, `
		UPDATE orders SET status = 'CLOSED', updated_at = $2 WHERE order_id = $1`,
		uuidArg(it.OrderID), now.UnixNano()); err != nil {
		return exec.Outcome{}, err
	}

	// Balance takes the PnL; quota takes the PnL plus the released margin. See the
	// same split in the batch path, and docs/MESSAGES.md for why they differ.
	var afterBalance, afterQuota pgtype.Numeric
	if err := tx.QueryRow(ctx, `
		UPDATE accounts SET balance = balance + $1, quota = quota + $2, updated_at = $3
		 WHERE account_id = $4 RETURNING balance, quota`,
		money.ToNumeric(it.BalanceChange),
		money.ToNumeric(it.BalanceChange.Add(it.Margin)),
		now.UnixNano(), uuidArg(it.Account)).
		Scan(&afterBalance, &afterQuota); err != nil {
		return exec.Outcome{}, err
	}
	a, err := d.remember(it.Account, afterBalance, afterQuota)
	if err != nil {
		return exec.Outcome{}, err
	}
	return exec.OK(it, model.CloseData{
		CloseID:        it.CloseID.String(),
		OrderID:        it.OrderID.String(),
		Symbol:         it.Symbol,
		CloseQuote:     money.Text(it.CloseQuote),
		BalanceChange:  money.Text(it.BalanceChange),
		MarginReturned: money.Text(it.Margin),
		BalanceAfter:   money.Text(a.Balance),
		QuotaAfter:     money.Text(a.Quota),
	}), nil
}

// echoClose is the replay answer for a close: the order is already CLOSED, so the
// only question left is whether this is the same close arriving twice.
func echoClose(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
	var rawClose pgtype.UUID
	var symbol string
	var amount int64
	var quote, change pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT close_id, symbol, amount, close_quote, balance_change
		  FROM closes WHERE order_id = $1`, uuidArg(it.OrderID)).
		Scan(&rawClose, &symbol, &amount, &quote, &change)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, model.Rejectf(model.CodeOrderNotOpen,
			"order %s is closed and has no close row", it.OrderID)), nil
	}
	if err != nil {
		return exec.Outcome{}, err
	}
	closeID := uuidOf(rawClose)
	if closeID != it.CloseID {
		return rejected(it, model.Rejectf(model.CodeOrderNotOpen,
			"order %s was closed by %s, not %s", it.OrderID, closeID, it.CloseID)), nil
	}
	q, err := money.FromNumeric(quote)
	if err != nil {
		return exec.Outcome{}, err
	}
	c, err := money.FromNumeric(change)
	if err != nil {
		return exec.Outcome{}, err
	}
	// The stored row is the truth about what was credited, so it is what we report:
	// a replay must not claim a different number than the first attempt.
	return exec.OK(it, model.CloseData{
		CloseID:        closeID.String(),
		OrderID:        it.OrderID.String(),
		Symbol:         symbol,
		CloseQuote:     money.Text(q),
		BalanceChange:  money.Text(c),
		MarginReturned: money.Text(it.Margin),
	}), nil
}

// accountOne runs CREATE_ACCOUNT, UPDATE_BALANCE or DELETE_ACCOUNT as a single
// conditional statement, each with its guard inside it so PostgreSQL re-checks the
// guard after it takes the row lock.
func (d *DB) accountOne(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
	now := time.Now().UnixNano()
	var balance, quota pgtype.Numeric
	var duplicate bool

	switch it.Kind {
	case exec.KindCreate:
		// ON CONFLICT DO UPDATE with a no-op assignment still returns the existing
		// row, so created_at tells us whether we wrote it — that is a replay
		// recognized without a second round trip.
		var rawUser pgtype.UUID
		var createdAt int64
		err := tx.QueryRow(ctx, `
			INSERT INTO accounts (account_id, user_id, balance, quota, status, created_at, updated_at)
			VALUES ($1, $2, $3, $3, 'ACTIVE', $4, $4)
			ON CONFLICT (account_id) DO UPDATE SET user_id = accounts.user_id
			RETURNING user_id, balance, quota, created_at`,
			uuidArg(it.Account), uuidArg(it.UserID),
			money.ToNumeric(it.Balance), int64(it.Command.Timestamp)).
			Scan(&rawUser, &balance, &quota, &createdAt)
		if err != nil {
			return exec.Outcome{}, err
		}
		userID := uuidOf(rawUser)
		if userID != it.UserID {
			return rejected(it, model.Rejectf(model.CodeValidation,
				"account %s already belongs to user %s", it.Account, userID)), nil
		}
		duplicate = createdAt != int64(it.Command.Timestamp)

	case exec.KindUpdate:
		err := tx.QueryRow(ctx, `
			UPDATE accounts SET balance = balance + $1, quota = quota + $1, updated_at = $2
			 WHERE account_id = $3 AND status = 'ACTIVE' RETURNING balance, quota`,
			money.ToNumeric(it.Delta), now, uuidArg(it.Account)).Scan(&balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			return d.diagnoseMissing(ctx, tx, it)
		}
		if err != nil {
			return exec.Outcome{}, err
		}

	case exec.KindDelete:
		// Only open orders block a deletion. Closes are history, and refusing them
		// would mean an account that ever traded could never be removed.
		err := tx.QueryRow(ctx, `
			UPDATE accounts SET status = 'DELETED', updated_at = $2
			 WHERE account_id = $1 AND status = 'ACTIVE'
			   AND NOT EXISTS (
			       SELECT 1 FROM orders
			        WHERE orders.account_id = accounts.account_id
			          AND orders.status = 'OPEN')
			 RETURNING balance, quota`,
			uuidArg(it.Account), now).Scan(&balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			return d.diagnoseDelete(ctx, tx, it)
		}
		if err != nil {
			return exec.Outcome{}, err
		}
	}

	a, err := d.remember(it.Account, balance, quota)
	if err != nil {
		return exec.Outcome{}, err
	}
	if it.Kind == exec.KindDelete {
		a.Deleted = true
		d.accounts.Put(it.Account, a)
	}
	return exec.OK(it, model.AccountData{
		AccountID:    it.Account.String(),
		BalanceAfter: money.Text(a.Balance),
		QuotaAfter:   money.Text(a.Quota),
		Delta:        deltaText(it),
		Duplicate:    duplicate,
	}), nil
}

// diagnoseMissing says which guard refused an account command. The single
// conditional statement cannot tell us, and "account not found" versus "account
// deleted" are different answers for the sender.
func (d *DB) diagnoseMissing(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM accounts WHERE account_id = $1`,
		uuidArg(it.Account)).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, model.Rejectf(model.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return exec.Outcome{}, err
	}
	return rejected(it, model.Rejectf(model.CodeAccountDeleted, "account %s is deleted", it.Account)), nil
}

// diagnoseDelete adds the third possibility a delete can have: the account is fine,
// but it still holds positions.
func (d *DB) diagnoseDelete(ctx context.Context, tx pgx.Tx, it exec.Item) (exec.Outcome, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM accounts WHERE account_id = $1`,
		uuidArg(it.Account)).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, model.Rejectf(model.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return exec.Outcome{}, err
	}
	if status != "ACTIVE" {
		return rejected(it, model.Rejectf(model.CodeAccountDeleted, "account %s is already deleted", it.Account)), nil
	}
	var open int64
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM orders WHERE account_id = $1 AND status = 'OPEN'`,
		uuidArg(it.Account)).Scan(&open); err != nil {
		return exec.Outcome{}, err
	}
	return rejected(it, model.Rejectf(model.CodeAccountHasOrders,
		"account %s has %d open order(s)", it.Account, open)), nil
}

// remember publishes the post-state the database just returned. It is a cache
// write, not a decision: the next command's guard is still evaluated in SQL.
func (d *DB) remember(id uuid.UUID, balance, quota pgtype.Numeric) (state.Account, error) {
	b, err := moneyFrom(balance)
	if err != nil {
		return state.Account{}, err
	}
	q, err := moneyFrom(quota)
	if err != nil {
		return state.Account{}, err
	}
	a := state.Account{Balance: b, Quota: q}
	d.accounts.Put(id, a)
	return a, nil
}

func rejected(it exec.Item, r model.Reject) exec.Outcome {
	return exec.Rejected(it, r)
}

// rejectFromErr turns a quote-lookup failure into the rejection it describes: the
// cache reports NO_QUOTE and QUOTE_STALE as typed rejections, and anything else is
// our bug, which is closest to VALIDATION.
func rejectFromErr(err error) model.Reject {
	var r model.Reject
	if errors.As(err, &r) {
		return r
	}
	return model.Reject{Code: model.CodeValidation, Message: err.Error()}
}
