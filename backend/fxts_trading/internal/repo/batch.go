package repo

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
	"fxts_trading/internal/state"
)

// ApplyPlace inserts every order and decrements each affected account's quota
// once, in one transaction.
//
// Accounts are locked in sorted order before any order row is written, which is
// what keeps two concurrent batches from taking the same rows in opposite orders
// — the deadlock we would otherwise see at thousands of requests per second. The
// same order (account, then order) is used on the one-at-a-time path.
func (d *DB) ApplyPlace(ctx context.Context, items []exec.Item) ([]exec.Outcome, error) {
	var outcomes []exec.Outcome
	err := d.withTx(ctx, func(tctx context.Context, tx pgx.Tx) error {
		var err error
		outcomes, err = d.placeTx(tctx, tx, items)
		return err
	})
	if err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (d *DB) placeTx(ctx context.Context, tx pgx.Tx, items []exec.Item) ([]exec.Outcome, error) {
	totals, ids := accountTotals(items)

	rows, err := tx.Query(ctx, `
		SELECT account_id, status, quota FROM accounts
		 WHERE account_id = ANY($1) ORDER BY account_id FOR UPDATE`, uuidArgs(ids))
	if err != nil {
		return nil, err
	}
	seen := make(map[uuid.UUID]bool, len(ids))
	for rows.Next() {
		var raw pgtype.UUID
		var status string
		var quota pgtype.Numeric
		if err := rows.Scan(&raw, &status, &quota); err != nil {
			rows.Close()
			return nil, err
		}
		id := uuidOf(raw)
		seen[id] = true

		q, err := money.FromNumeric(quota)
		if err != nil {
			rows.Close()
			return nil, err
		}
		// A guard failure here is a business answer about one account, but a batch
		// cannot report partial success, so it rolls back and the drain names the
		// reason per item.
		if status != "ACTIVE" {
			rows.Close()
			return nil, fmt.Errorf("%w: account %s is %s", exec.ErrRollback, id, status)
		}
		if q.LessThan(totals[id]) {
			rows.Close()
			return nil, fmt.Errorf("%w: account %s quota %s below margin %s",
				exec.ErrRollback, id, q, totals[id])
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(seen) != len(ids) {
		return nil, fmt.Errorf("%w: %d of %d accounts do not exist",
			exec.ErrRollback, len(ids)-len(seen), len(ids))
	}

	values := make([][]any, 0, len(items))
	for _, it := range items {
		at := int64(it.Command.Timestamp)
		values = append(values, []any{
			uuidArg(it.OrderID), uuidArg(it.Account), it.Symbol, it.Side, it.Amount,
			money.ToNumeric(it.Price), money.ToNumeric(it.Margin),
			"OPEN", at, at,
		})
	}
	cols := []string{
		"order_id", "account_id", "symbol", "side", "amount",
		"order_quote", "margin", "status", "created_at", "updated_at",
	}
	n, err := tx.CopyFrom(ctx, pgx.Identifier{"orders"}, cols, pgx.CopyFromRows(values))
	if err != nil {
		// A duplicate order_id surfaces here as a constraint violation. That is not
		// an infrastructure error, so the caller drains instead of retrying, and the
		// drain reports the real reason.
		return nil, err
	}
	if n != int64(len(items)) {
		return nil, fmt.Errorf("%w: copied %d of %d orders", exec.ErrRollback, n, len(items))
	}

	// The locks are held, so this needs no quota guard: it can only succeed.
	now := time.Now().UnixNano()
	var batch pgx.Batch
	for _, id := range ids {
		batch.Queue(`
			UPDATE accounts SET quota = quota - $1, updated_at = $2
			 WHERE account_id = $3 RETURNING balance, quota`,
			money.ToNumeric(totals[id]), now, uuidArg(id))
	}
	br := tx.SendBatch(ctx, &batch)
	defer br.Close()

	after := make(map[uuid.UUID]state.Account, len(ids))
	for _, id := range ids {
		var balance, quota pgtype.Numeric
		if err := br.QueryRow().Scan(&balance, &quota); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("%w: account %s vanished mid-batch", exec.ErrRollback, id)
			}
			return nil, err
		}
		b, err := moneyFrom(balance)
		if err != nil {
			return nil, err
		}
		q, err := moneyFrom(quota)
		if err != nil {
			return nil, err
		}
		after[id] = state.Account{Balance: b, Quota: q}
	}

	outcomes := make([]exec.Outcome, 0, len(items))
	for _, it := range items {
		outcomes = append(outcomes, exec.OK(it, model.NewPlaceOrderData(
			it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)))
	}
	for id, a := range after {
		d.accounts.Put(id, a)
	}
	return outcomes, nil
}

// ApplyClose closes orders and credits the accounts that owned them.
//
// The order rows are read because they, not the payload, decide the arithmetic:
// side, amount and the price the order opened at. Quotes are fetched after that
// read so a close cannot be priced from a snapshot the engine held when the
// message arrived.
func (d *DB) ApplyClose(ctx context.Context, items []exec.Item, at exec.QuoteAt) ([]exec.Outcome, error) {
	var outcomes []exec.Outcome
	err := d.withTx(ctx, func(tctx context.Context, tx pgx.Tx) error {
		var err error
		outcomes, err = d.closeTx(tctx, tx, items, at)
		return err
	})
	if err != nil {
		return nil, err
	}
	return outcomes, nil
}

type orderRow struct {
	AccountID uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
	Margin    money.Money
	Quote     money.Money
	Status    string
}

func (d *DB) closeTx(ctx context.Context, tx pgx.Tx, items []exec.Item, at exec.QuoteAt) ([]exec.Outcome, error) {
	orderIDs := make([]uuid.UUID, 0, len(items))
	for _, it := range items {
		orderIDs = append(orderIDs, it.OrderID)
	}

	// Account locks first, in sorted order — the same order the drain path takes
	// them in, and the reason a close in this batch cannot deadlock against a
	// one-at-a-time close in another worker.
	accountIDs := make([]uuid.UUID, 0, len(items))
	seenAccount := make(map[uuid.UUID]bool, len(items))
	for _, it := range items {
		if !seenAccount[it.Account] {
			seenAccount[it.Account] = true
			accountIDs = append(accountIDs, it.Account)
		}
	}
	sortIDs(accountIDs)

	accounts, err := tx.Query(ctx, `
		SELECT account_id FROM accounts WHERE account_id = ANY($1) ORDER BY account_id FOR UPDATE`,
		uuidArgs(accountIDs))
	if err != nil {
		return nil, err
	}
	found := 0
	for accounts.Next() {
		found++
	}
	accounts.Close()
	if err := accounts.Err(); err != nil {
		return nil, err
	}
	if found != len(accountIDs) {
		return nil, fmt.Errorf("%w: %d of %d accounts do not exist",
			exec.ErrRollback, len(accountIDs)-found, len(accountIDs))
	}

	rows := map[uuid.UUID]orderRow{}
	q, err := tx.Query(ctx, `
		SELECT order_id, account_id, symbol, side, amount, margin, order_quote, status
		  FROM orders WHERE order_id = ANY($1) FOR UPDATE`, uuidArgs(orderIDs))
	if err != nil {
		return nil, err
	}
	for q.Next() {
		var rawID, rawAccount pgtype.UUID
		var r orderRow
		var margin, quote pgtype.Numeric
		if err := q.Scan(&rawID, &rawAccount, &r.Symbol, &r.Side, &r.Amount, &margin, &quote, &r.Status); err != nil {
			q.Close()
			return nil, err
		}
		r.AccountID = uuidOf(rawAccount)
		if r.Margin, err = money.FromNumeric(margin); err != nil {
			q.Close()
			return nil, err
		}
		if r.Quote, err = money.FromNumeric(quote); err != nil {
			q.Close()
			return nil, err
		}
		rows[uuidOf(rawID)] = r
	}
	q.Close()
	if err := q.Err(); err != nil {
		return nil, err
	}

	now := time.Now()
	priced := make([]exec.Item, 0, len(items))
	for _, it := range items {
		r, ok := rows[it.OrderID]
		if !ok {
			return nil, fmt.Errorf("%w: order %s does not exist", exec.ErrRollback, it.OrderID)
		}
		if r.AccountID != it.Account {
			return nil, fmt.Errorf("%w: order %s belongs to another account", exec.ErrRollback, it.OrderID)
		}
		if r.Status != "OPEN" {
			return nil, fmt.Errorf("%w: order %s is already closed", exec.ErrRollback, it.OrderID)
		}
		quote, err := at(r.Symbol, now)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", exec.ErrRollback, err)
		}
		it.Symbol, it.Side, it.Amount, it.Margin = r.Symbol, r.Side, r.Amount, r.Margin
		it.CloseQuote = closePrice(r.Side, quote)
		it.BalanceChange = realizedPnl(r, it.CloseQuote)
		priced = append(priced, it)
	}

	// The close-once guard, in one statement: a row that is not OPEN cannot be
	// flipped, so a short count means something in this batch was already closed.
	tag, err := tx.Exec(ctx, `
		UPDATE orders SET status = 'CLOSED', updated_at = $2
		 WHERE order_id = ANY($1) AND status = 'OPEN'`, uuidArgs(orderIDs), now.UnixNano())
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != int64(len(items)) {
		return nil, fmt.Errorf("%w: flipped %d of %d orders",
			exec.ErrRollback, tag.RowsAffected(), len(items))
	}

	cols := []string{
		"close_id", "order_id", "account_id", "symbol", "amount",
		"close_quote", "balance_change", "source", "created_at",
	}
	closes := make([][]any, 0, len(priced))
	for _, it := range priced {
		closes = append(closes, []any{
			uuidArg(it.CloseID), uuidArg(it.OrderID), uuidArg(it.Account),
			it.Symbol, it.Amount,
			money.ToNumeric(it.CloseQuote), money.ToNumeric(it.BalanceChange),
			it.Command.Source, int64(it.Command.Timestamp),
		})
	}
	n, err := tx.CopyFrom(ctx, pgx.Identifier{"closes"}, cols, pgx.CopyFromRows(closes))
	if err != nil {
		// A duplicate close_id, or a second close on the same order, trips a unique
		// index. The drain distinguishes an idempotent replay from a real double
		// close.
		return nil, err
	}
	if n != int64(len(priced)) {
		return nil, fmt.Errorf("%w: copied %d of %d closes", exec.ErrRollback, n, len(priced))
	}

	// The account is credited whether or not it is still ACTIVE: the margin was
	// already taken, so refusing the PnL would destroy value.
	//
	// Balance moves by the PnL alone. Quota moves by the PnL plus the margin the
	// order had locked: a place took that margin from quota and left balance
	// untouched, so crediting it to balance too would pay the same money twice.
	credited := make(map[uuid.UUID]money.Money, len(accountIDs))
	released := make(map[uuid.UUID]money.Money, len(accountIDs))
	for _, it := range priced {
		credited[it.Account] = credited[it.Account].Add(it.BalanceChange)
		released[it.Account] = released[it.Account].Add(it.BalanceChange.Add(it.Margin))
	}
	var batch pgx.Batch
	for _, id := range accountIDs {
		batch.Queue(`
			UPDATE accounts
			   SET balance = balance + $1, quota = quota + $2, updated_at = $3
			 WHERE account_id = $4
			 RETURNING balance, quota`,
			money.ToNumeric(credited[id]), money.ToNumeric(released[id]),
			now.UnixNano(), uuidArg(id))
	}
	br := tx.SendBatch(ctx, &batch)
	defer br.Close()

	after := make(map[uuid.UUID]state.Account, len(accountIDs))
	for _, id := range accountIDs {
		var balance, quota pgtype.Numeric
		if err := br.QueryRow().Scan(&balance, &quota); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("%w: account %s vanished mid-close", exec.ErrRollback, id)
			}
			return nil, err
		}
		b, err := moneyFrom(balance)
		if err != nil {
			return nil, err
		}
		q2, err := moneyFrom(quota)
		if err != nil {
			return nil, err
		}
		after[id] = state.Account{Balance: b, Quota: q2}
	}

	outcomes := make([]exec.Outcome, 0, len(priced))
	for _, it := range priced {
		outcomes = append(outcomes, exec.OK(it, model.CloseData{
			CloseID:        it.CloseID.String(),
			OrderID:        it.OrderID.String(),
			Symbol:         it.Symbol,
			CloseQuote:     money.Text(it.CloseQuote),
			BalanceChange:  money.Text(it.BalanceChange),
			MarginReturned: money.Text(it.Margin),
			BalanceAfter:   money.Text(after[it.Account].Balance),
			QuotaAfter:     money.Text(after[it.Account].Quota),
		}))
	}
	for id, a := range after {
		d.accounts.Put(id, a)
	}
	return outcomes, nil
}

// closePrice is the price a position closes at: a long buys back at the ask, a
// short sells into the bid. Using the wrong side of the book would credit a price
// that never existed.
func closePrice(side string, q model.Quote) money.Money {
	if side == "SELL" {
		return q.Bid
	}
	return q.Ask
}

// realizedPnl is what the balance gains or loses when a position closes: the move
// between the price the order opened at and the price it closes at, times the
// amount, inverted for a short. The margin is deliberately not in here — it left
// quota, not balance, so it returns to quota.
func realizedPnl(r orderRow, closeQuote money.Money) money.Money {
	move := closeQuote.Sub(r.Quote)
	if r.Side == "SELL" {
		move = move.Neg()
	}
	return move.Mul(money.FromInt(r.Amount))
}

// ApplyAccount runs CREATE_ACCOUNT, UPDATE_BALANCE and DELETE_ACCOUNT as one
// pipelined transaction: no COPY needed, and the guard lives in each statement.
func (d *DB) ApplyAccount(ctx context.Context, items []exec.Item) ([]exec.Outcome, error) {
	var outcomes []exec.Outcome
	err := d.withTx(ctx, func(tctx context.Context, tx pgx.Tx) error {
		var err error
		outcomes, err = d.accountTx(tctx, tx, items)
		return err
	})
	if err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (d *DB) accountTx(ctx context.Context, tx pgx.Tx, items []exec.Item) ([]exec.Outcome, error) {
	now := time.Now().UnixNano()
	var batch pgx.Batch
	for _, it := range items {
		switch it.Kind {
		case exec.KindCreate:
			// ON CONFLICT DO UPDATE with a no-op assignment still returns the
			// existing row, which is how a replay is recognized without a second
			// round trip: the created_at we get back tells us whether we wrote it.
			batch.Queue(`
				INSERT INTO accounts (account_id, user_id, balance, quota, status, created_at, updated_at)
				VALUES ($1, $2, $3, $3, 'ACTIVE', $4, $4)
				ON CONFLICT (account_id) DO UPDATE SET user_id = accounts.user_id
				RETURNING user_id, balance, quota, created_at`,
				uuidArg(it.Account), uuidArg(it.UserID),
				money.ToNumeric(it.Balance), int64(it.Command.Timestamp))
		case exec.KindUpdate:
			batch.Queue(`
				UPDATE accounts
				   SET balance = balance + $1, quota = quota + $1, updated_at = $2
				 WHERE account_id = $3 AND status = 'ACTIVE'
				 RETURNING balance, quota`,
				money.ToNumeric(it.Delta), now, uuidArg(it.Account))
		case exec.KindDelete:
			// Only open orders block a deletion. Closes are history, and refusing
			// them would mean an account that ever traded could never be removed.
			batch.Queue(`
				UPDATE accounts
				   SET status = 'DELETED', updated_at = $2
				 WHERE account_id = $1 AND status = 'ACTIVE'
				   AND NOT EXISTS (
				       SELECT 1 FROM orders
				        WHERE orders.account_id = accounts.account_id
				          AND orders.status = 'OPEN')
				 RETURNING balance, quota`,
				uuidArg(it.Account), now)
		}
	}

	br := tx.SendBatch(ctx, &batch)
	defer br.Close()

	outcomes := make([]exec.Outcome, 0, len(items))
	for _, it := range items {
		var balance, quota pgtype.Numeric
		var duplicate bool

		if it.Kind == exec.KindCreate {
			var rawUser pgtype.UUID
			var createdAt int64
			if err := br.QueryRow().Scan(&rawUser, &balance, &quota, &createdAt); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return nil, fmt.Errorf("%w: create %s returned nothing", exec.ErrRollback, it.Account)
				}
				return nil, err
			}
			if uuidOf(rawUser) != it.UserID {
				return nil, fmt.Errorf("%w: account %s already belongs to another user",
					exec.ErrRollback, it.Account)
			}
			duplicate = createdAt != int64(it.Command.Timestamp)
		} else {
			if err := br.QueryRow().Scan(&balance, &quota); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					// Which guard failed is invisible from here, so the batch rolls
					// back and the drain diagnoses it exactly.
					return nil, fmt.Errorf("%w: guard refused %s on account %s",
						exec.ErrRollback, it.Command.CommandType, it.Account)
				}
				return nil, err
			}
		}

		b, err := moneyFrom(balance)
		if err != nil {
			return nil, err
		}
		q, err := moneyFrom(quota)
		if err != nil {
			return nil, err
		}
		d.accounts.Put(it.Account, state.Account{
			Balance: b, Quota: q, Deleted: it.Kind == exec.KindDelete,
		})
		outcomes = append(outcomes, exec.OK(it, model.AccountData{
			AccountID:    it.Account.String(),
			BalanceAfter: money.Text(b),
			QuotaAfter:   money.Text(q),
			Delta:        deltaText(it),
			Duplicate:    duplicate,
		}))
	}
	return outcomes, nil
}

func deltaText(it exec.Item) string {
	if it.Kind != exec.KindUpdate {
		return ""
	}
	return money.Text(it.Delta)
}

func sortIDs(ids []uuid.UUID) {
	sort.Slice(ids, func(i, j int) bool { return ids[i].Compare(ids[j]) < 0 })
}
