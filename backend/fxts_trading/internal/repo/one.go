package repo

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_trading/internal/model"
)

// ApplyOne runs a single command in its own transaction and names the exact reason
// it failed. This is the drain path: a batch that could not resolve itself — a write
// that raced another worker, a statement that outlived its deadline, a database that
// went away — has told us nothing about which item is at fault, so each item is
// replayed here.
//
// A business refusal comes back as an Outcome with a nil error — retrying cannot
// make it succeed. Only database trouble comes back as an error, which is what the
// engine retries.
func (d *DB) ApplyOne(ctx context.Context, it model.Item, at model.QuoteAt) (model.Outcome, error) {
	inner := d.accountOne
	switch it.Kind {
	case model.KindPlace:
		inner = func(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
			return d.placeOne(ctx, tx, it)
		}
	case model.KindClose:
		inner = func(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
			return d.closeOne(ctx, tx, it, at)
		}
	}
	return d.oneTx(ctx, func(ctx context.Context, tx pgx.Tx) (model.Outcome, error) {
		return inner(ctx, tx, it)
	})
}

// placeOne locks the account row first, so the quota it reads is the quota it
// writes: once the lock is held no conditional guard is needed, and a refusal comes
// back as a fact rather than as a missing row.
func (d *DB) placeOne(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var status string
	var balance, quota pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT status, balance, quota FROM accounts WHERE account_id = $1 FOR UPDATE`,
		pguuid.To(it.Account)).Scan(&status, &balance, &quota)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}
	if status != "ACTIVE" {
		return rejected(it, wire.Rejectf(wire.CodeAccountDeleted, "account %s is deleted", it.Account)), nil
	}

	q, err := fromNumeric(quota)
	if err != nil {
		return model.Outcome{}, err
	}
	if q.LessThan(it.Margin) {
		return rejected(it, wire.Rejectf(wire.CodeInsufficientQuota,
			"quota %s below margin %s", q, it.Margin)), nil
	}

	at := int64(it.Command.Timestamp)
	tag, err := tx.Exec(ctx, `
		INSERT INTO orders (order_id, account_id, symbol, side, amount,
			order_quote, margin, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'OPEN', $8, $8)
		ON CONFLICT (order_id) DO NOTHING`,
		pguuid.To(it.OrderID), pguuid.To(it.Account), it.Symbol, it.Side, it.Amount,
		toNumeric(it.Price), toNumeric(it.Margin), at)
	if err != nil {
		return model.Outcome{}, err
	}
	if tag.RowsAffected() == 0 {
		return echoOrder(ctx, tx, it)
	}

	var afterBalance, afterQuota pgtype.Numeric
	if err := tx.QueryRow(ctx, `
		UPDATE accounts SET quota = quota - $1, updated_at = $2
		 WHERE account_id = $3 RETURNING balance, quota`,
		toNumeric(it.Margin), time.Now().UnixNano(), pguuid.To(it.Account)).
		Scan(&afterBalance, &afterQuota); err != nil {
		return model.Outcome{}, err
	}
	if _, err := moneyPairFrom(afterBalance, afterQuota); err != nil {
		return model.Outcome{}, err
	}
	return model.OK(it, placeData(it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)), nil
}

// echoOrder answers a redelivered PLACE_ORDER. The row already exists, so the
// original command succeeded; if it matches field for field we report success
// again rather than pretending the retry is a new order. Anything else is a real id
// collision, which no amount of replaying resolves.
//
// A replay writes nothing, so the transaction is rolled back by oneTx either way:
// the answer comes from the row the first attempt committed.
func echoOrder(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var rawAccount pgtype.UUID
	var symbol, side string
	var amount int64
	var quote, margin pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT account_id, symbol, side, amount, order_quote, margin
		  FROM orders WHERE order_id = $1`, pguuid.To(it.OrderID)).
		Scan(&rawAccount, &symbol, &side, &amount, &quote, &margin)
	if err != nil {
		return model.Outcome{}, err
	}
	if pguuid.MustFrom(rawAccount) != it.Account || symbol != it.Symbol ||
		side != it.Side || amount != it.Amount {
		return rejected(it, wire.Rejectf(wire.CodeOrderConflict,
			"order %s already exists with different fields", it.OrderID)), nil
	}
	price, err := fromNumeric(quote)
	if err != nil {
		return model.Outcome{}, err
	}
	m, err := fromNumeric(margin)
	if err != nil {
		return model.Outcome{}, err
	}
	return model.OK(it, placeData(it.OrderID, symbol, side, amount, price, m)), nil
}

// closeOne locks the account row and then the order row — the same order placeOne
// and the batch path take them in. Two paths acquiring the same two rows in
// opposite orders is exactly how a deadlock appears under load, and 40P01 costs a
// retry.
//
// A close credits a DELETED account too: the margin was already taken, so refusing
// the credit would destroy value. Hence no status guard on the account.
func (d *DB) closeOne(ctx context.Context, tx pgx.Tx, it model.Item, at model.QuoteAt) (model.Outcome, error) {
	var balance, quota pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT balance, quota FROM accounts WHERE account_id = $1 FOR UPDATE`, pguuid.To(it.Account)).
		Scan(&balance, &quota)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound,
			"account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}

	var rawAccount pgtype.UUID
	var symbol, side, status string
	var amount int64
	var margin, openQuote pgtype.Numeric
	err = tx.QueryRow(ctx, `
		SELECT account_id, symbol, side, amount, margin, order_quote, status
		  FROM orders WHERE order_id = $1 FOR UPDATE`, pguuid.To(it.OrderID)).
		Scan(&rawAccount, &symbol, &side, &amount, &margin, &openQuote, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
			"order %s does not exist", it.OrderID)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}

	accountID := pguuid.MustFrom(rawAccount)
	if accountID != it.Account {
		return rejected(it, wire.Rejectf(wire.CodeOrderConflict,
			"order %s belongs to account %s, not %s", it.OrderID, accountID, it.Account)), nil
	}

	r := orderRow{AccountID: accountID, Symbol: symbol, Side: side, Amount: amount}
	if r.Margin, err = fromNumeric(margin); err != nil {
		return model.Outcome{}, err
	}
	if r.Quote, err = fromNumeric(openQuote); err != nil {
		return model.Outcome{}, err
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
		pguuid.To(it.CloseID), pguuid.To(it.OrderID), pguuid.To(it.Account), symbol, amount,
		toNumeric(it.CloseQuote), toNumeric(it.BalanceChange),
		it.Command.Source, int64(it.Command.Timestamp))
	if err != nil {
		// The other unique index, on order_id, can fire here: a different close_id
		// closing an order that is already closed. That is a business answer, not
		// something a retry fixes.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
				"order %s was closed by a different close_id", it.OrderID)), nil
		}
		return model.Outcome{}, err
	}
	if tag.RowsAffected() == 0 {
		return echoClose(ctx, tx, it)
	}

	// The order row is locked, so this cannot fail to find it.
	if _, err := tx.Exec(ctx, `
		UPDATE orders SET status = 'CLOSED', updated_at = $2 WHERE order_id = $1`,
		pguuid.To(it.OrderID), now.UnixNano()); err != nil {
		return model.Outcome{}, err
	}

	// Balance takes the PnL; quota takes the PnL plus the released margin. See the
	// same split in the batch path, and docs/fxts_common/MESSAGES.md for why they differ.
	var afterBalance, afterQuota pgtype.Numeric
	if err := tx.QueryRow(ctx, `
		UPDATE accounts SET balance = balance + $1, quota = quota + $2, updated_at = $3
		 WHERE account_id = $4 RETURNING balance, quota`,
		toNumeric(it.BalanceChange),
		toNumeric(it.BalanceChange.Add(it.Margin)),
		now.UnixNano(), pguuid.To(it.Account)).
		Scan(&afterBalance, &afterQuota); err != nil {
		return model.Outcome{}, err
	}
	post, err := moneyPairFrom(afterBalance, afterQuota)
	if err != nil {
		return model.Outcome{}, err
	}
	return model.OK(it, closeData(it.CloseID, it.OrderID, it.Symbol,
		it.CloseQuote, it.BalanceChange, it.Margin, &post)), nil
}

// echoClose is the replay answer for a close: the order is already CLOSED, so the
// only question left is whether this is the same close arriving twice.
func echoClose(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var rawClose pgtype.UUID
	var symbol string
	var amount int64
	var quote, change pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT close_id, symbol, amount, close_quote, balance_change
		  FROM closes WHERE order_id = $1`, pguuid.To(it.OrderID)).
		Scan(&rawClose, &symbol, &amount, &quote, &change)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
			"order %s is closed and has no close row", it.OrderID)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}
	closeID := pguuid.MustFrom(rawClose)
	if closeID != it.CloseID {
		return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
			"order %s was closed by %s, not %s", it.OrderID, closeID, it.CloseID)), nil
	}
	q, err := fromNumeric(quote)
	if err != nil {
		return model.Outcome{}, err
	}
	c, err := fromNumeric(change)
	if err != nil {
		return model.Outcome{}, err
	}
	// The stored row is the truth about what was credited, so it is what we report:
	// a replay must not claim a different number than the first attempt.
	return model.OK(it, closeData(closeID, it.OrderID, symbol, q, c, it.Margin, nil)), nil
}

// accountOne runs CREATE_ACCOUNT, UPDATE_BALANCE or DELETE_ACCOUNT as a single
// conditional statement, each with its guard inside it so PostgreSQL re-checks the
// guard after it takes the row lock.
func (d *DB) accountOne(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	now := time.Now().UnixNano()
	var balance, quota pgtype.Numeric
	var duplicate bool

	switch it.Kind {
	case model.KindCreate:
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
			pguuid.To(it.Account), pguuid.To(it.UserID),
			toNumeric(it.Balance), int64(it.Command.Timestamp)).
			Scan(&rawUser, &balance, &quota, &createdAt)
		if err != nil {
			return model.Outcome{}, err
		}
		userID := pguuid.MustFrom(rawUser)
		if userID != it.UserID {
			return rejected(it, wire.Rejectf(wire.CodeValidation,
				"account %s already belongs to user %s", it.Account, userID)), nil
		}
		duplicate = createdAt != int64(it.Command.Timestamp)

	case model.KindUpdate:
		err := tx.QueryRow(ctx, `
			UPDATE accounts SET balance = balance + $1, quota = quota + $1, updated_at = $2
			 WHERE account_id = $3 AND status = 'ACTIVE' RETURNING balance, quota`,
			toNumeric(it.Delta), now, pguuid.To(it.Account)).Scan(&balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			return d.diagnoseMissing(ctx, tx, it)
		}
		if err != nil {
			return model.Outcome{}, err
		}

	case model.KindDelete:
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
			pguuid.To(it.Account), now).Scan(&balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			return d.diagnoseDelete(ctx, tx, it)
		}
		if err != nil {
			return model.Outcome{}, err
		}
	}

	post, err := moneyPairFrom(balance, quota)
	if err != nil {
		return model.Outcome{}, err
	}
	return model.OK(it, accountData(it.Account, post, it, duplicate)), nil
}

// diagnoseMissing says which guard refused an account command. The single
// conditional statement cannot tell us, and "account not found" versus "account
// deleted" are different answers for the sender.
func (d *DB) diagnoseMissing(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM accounts WHERE account_id = $1`,
		pguuid.To(it.Account)).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}
	return rejected(it, wire.Rejectf(wire.CodeAccountDeleted, "account %s is deleted", it.Account)), nil
}

// diagnoseDelete adds the third possibility a delete can have: the account is fine,
// but it still holds positions.
func (d *DB) diagnoseDelete(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM accounts WHERE account_id = $1`,
		pguuid.To(it.Account)).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}
	if status != "ACTIVE" {
		return rejected(it, wire.Rejectf(wire.CodeAccountDeleted, "account %s is already deleted", it.Account)), nil
	}
	var open int64
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM orders WHERE account_id = $1 AND status = 'OPEN'`,
		pguuid.To(it.Account)).Scan(&open); err != nil {
		return model.Outcome{}, err
	}
	return rejected(it, wire.Rejectf(wire.CodeAccountHasOrders,
		"account %s has %d open order(s)", it.Account, open)), nil
}

func rejected(it model.Item, r wire.Reject) model.Outcome {
	return model.Rejected(it, r)
}

// rejectFromErr turns a quote-lookup failure into the rejection it describes: the
// cache reports NO_QUOTE and QUOTE_STALE as typed rejections, and anything else is
// our bug, which is closest to VALIDATION.
func rejectFromErr(err error) wire.Reject {
	var r wire.Reject
	if errors.As(err, &r) {
		return r
	}
	return wire.Reject{Code: wire.CodeValidation, Message: err.Error()}
}
