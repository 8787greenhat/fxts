package repo

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
)

// ApplyPlace resolves a batch of PLACE_ORDER in one transaction: it reads the rows
// it is about to write, commits the orders that can succeed, and answers each order
// it cannot write with the guard that refused it.
//
// Accounts are locked in sorted order before any order row is read or written, and
// the order rows are locked in sorted order after them — the same order the
// one-at-a-time path takes them in, which is what keeps two concurrent transactions
// from deadlocking on the same rows (docs/adr/0002).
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

// placeTx decides every item's answer before it writes anything, then writes the
// accepted subset. Refusing an order is that order's outcome, not the batch's: a
// batch is a transport artifact, so what else happened to be loaded into the same
// flush must not change an answer beyond the one rule below — one account is judged
// against the whole demand this flush makes of it.
func (d *DB) placeTx(ctx context.Context, tx pgx.Tx, items []exec.Item) ([]exec.Outcome, error) {
	now := time.Now().UnixNano()

	accIDs := accountIDs(items)
	accounts, err := lockAccounts(ctx, tx, accIDs)
	if err != nil {
		return nil, err
	}

	ordIDs := orderIDs(items)

	// The rows this batch would write, read under the same row locks it would write
	// them under. Reading first is what turns "a guard refused something" from a
	// rolled-back transaction into a per-item answer.
	existing, err := lockOrders(ctx, tx, ordIDs)
	if err != nil {
		return nil, err
	}

	verdicts := make([]placeVerdict, len(items))
	for i, it := range items {
		if r, seen := existing[it.OrderID]; seen {
			if r.AccountID != it.Account || r.Symbol != it.Symbol ||
				r.Side != it.Side || r.Amount != it.Amount {
				verdicts[i] = refusePlace(it, model.Rejectf(model.CodeOrderConflict,
					"order %s already exists with different fields", it.OrderID))
				continue
			}
			// A redelivered PLACE_ORDER: the row exists, so the first attempt
			// committed. Answer from that row and take no margin a second time.
			verdicts[i] = placeVerdict{state: vEcho, item: it,
				data: model.NewPlaceOrderData(it.OrderID, r.Symbol, r.Side, r.Amount, r.Quote, r.Margin)}
			continue
		}

		a, ok := accounts[it.Account]
		if !ok {
			verdicts[i] = refusePlace(it, model.Rejectf(model.CodeAccountNotFound,
				"account %s does not exist", it.Account))
			continue
		}
		if a.status != "ACTIVE" {
			verdicts[i] = refusePlace(it, model.Rejectf(model.CodeAccountDeleted,
				"account %s is deleted", it.Account))
			continue
		}
		verdicts[i] = placeVerdict{state: vWaiting, item: it}
	}

	// The order id is the primary key, so exactly one copy of it can be written.
	// Settling that before any money is judged matters: a copy that will not be
	// written must not be counted against the account it claims to trade for.
	// Same fields means the same command arriving twice; different fields is an id
	// collision, which replaying cannot resolve.
	winner := make(map[uuid.UUID]int, len(items))
	for i, it := range items {
		v := &verdicts[i]
		if v.state != vWaiting {
			continue
		}
		j, taken := winner[it.OrderID]
		if !taken {
			winner[it.OrderID] = i
			continue
		}
		other := items[j]
		if other.Account != it.Account || other.Symbol != it.Symbol ||
			other.Side != it.Side || other.Amount != it.Amount {
			v.state = vRefuse
			v.reject = model.Rejectf(model.CodeOrderConflict,
				"order %s already exists with different fields", it.OrderID)
			continue
		}
		// A follower, not an answer yet: what it reports is whatever the copy that
		// writes this order id ends up reporting, including a refusal.
		v.state = vFollow
		v.writer = j
	}

	// What each account is asked for, counted over the orders this batch will
	// actually write for it.
	need := make(map[uuid.UUID]money.Money, len(accIDs))
	for _, id := range ordIDs {
		i, ok := winner[id]
		if !ok {
			continue
		}
		it := items[i]
		need[it.Account] = need[it.Account].Add(it.Margin)
	}

	// One quota decision per account, against everything this flush demands from it.
	// Deciding order by order would make an order's answer depend on the accident of
	// batch composition: two orders that fit together must both be accepted, and two
	// that do not fit together must both be refused.
	short := make(map[uuid.UUID]bool, len(need))
	for id, total := range need {
		if accounts[id].quota.LessThan(total) {
			short[id] = true
		}
	}

	for _, id := range ordIDs {
		i, ok := winner[id]
		if !ok {
			continue
		}
		v := &verdicts[i]
		it := items[i]
		if short[it.Account] {
			v.state = vRefuse
			v.reject = model.Rejectf(model.CodeInsufficientQuota,
				"quota %s below the %s account %s needs for this batch",
				accounts[it.Account].quota, need[it.Account], it.Account)
			continue
		}
		v.state = vWrite
	}

	// Followers report what the copy that wrote their order id reported — the same
	// success, or the same refusal. Two copies of one command cannot answer twice
	// with different news.
	for i, it := range items {
		v := &verdicts[i]
		if v.state != vFollow {
			continue
		}
		if verdicts[v.writer].state == vRefuse {
			v.state = vRefuse
			v.reject = verdicts[v.writer].reject
			continue
		}
		v.state = vEcho
		v.data = model.NewPlaceOrderData(it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)
	}

	// Deduct first, with the guard inside the statement. PostgreSQL re-checks it
	// after the lock it already holds, so the row is still the authority even though
	// the comparison above ran: a disagreement here is an assertion about this
	// transaction, not a business answer, and the batch rolls back for the drain.
	var batch pgx.Batch
	deduct := make([]uuid.UUID, 0, len(need))
	for _, id := range accIDs {
		if short[id] || !need[id].IsPositive() {
			continue
		}
		batch.Queue(`
			UPDATE accounts SET quota = quota - $1, updated_at = $2
			 WHERE account_id = $3 AND quota >= $1`,
			money.ToNumeric(need[id]), now, uuidArg(id))
		deduct = append(deduct, id)
	}
	if len(deduct) > 0 {
		// The reader must be closed before the COPY below, which needs the same
		// connection: an open batch reader leaves the connection busy, and PostgreSQL
		// fails the next statement rather than queuing it.
		br := tx.SendBatch(ctx, &batch)
		err := readDeductions(br, deduct, need)
		if closeErr := br.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return nil, err
		}
	}

	writes := make([]exec.Item, 0, len(winner))
	for _, id := range ordIDs {
		i, ok := winner[id]
		if ok && verdicts[i].state == vWrite {
			writes = append(writes, items[i])
		}
	}
	if len(writes) > 0 {
		values := make([][]any, 0, len(writes))
		for _, it := range writes {
			values = append(values, []any{
				uuidArg(it.OrderID), uuidArg(it.Account), it.Symbol, it.Side, it.Amount,
				money.ToNumeric(it.Price), money.ToNumeric(it.Margin),
				"OPEN", int64(it.Command.Timestamp), now,
			})
		}
		cols := []string{
			"order_id", "account_id", "symbol", "side", "amount",
			"order_quote", "margin", "status", "created_at", "updated_at",
		}
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"orders"}, cols, pgx.CopyFromRows(values))
		if err != nil {
			// A duplicate order_id that the read above did not see is a race with
			// another worker, not a business answer. The drain re-runs every item
			// and names each one, so a replay answers from the committed row.
			return nil, err
		}
		if n != int64(len(writes)) {
			return nil, fmt.Errorf("%w: copied %d of %d orders", exec.ErrRollback, n, len(writes))
		}
	}

	outcomes := make([]exec.Outcome, 0, len(items))
	for i, it := range items {
		v := verdicts[i]
		switch v.state {
		case vWrite:
			outcomes = append(outcomes, exec.OK(v.item, model.NewPlaceOrderData(
				it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)))
		case vEcho:
			outcomes = append(outcomes, exec.OK(v.item, v.data))
		default:
			outcomes = append(outcomes, exec.Rejected(v.item, v.reject))
		}
	}
	return outcomes, nil
}

// readDeductions reads one result per guarded deduction. A statement that affected no
// row is the guard refusing what the locked read had already promised: that
// disagreement is an assertion about this transaction, not a business answer, so it
// rolls the batch back and the drain names each item on its own.
func readDeductions(br pgx.BatchResults, deduct []uuid.UUID, need map[uuid.UUID]money.Money) error {
	for _, id := range deduct {
		tag, err := br.Exec()
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: quota guard refused %s on account %s after the lock",
				exec.ErrRollback, need[id], id)
		}
	}
	return nil
}

// ApplyClose closes orders and credits the accounts that owned them, in one
// transaction, answering per item exactly as ApplyPlace does.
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

// orderRow is what a close needs from an order: the row is the only trustworthy
// source of the side, the amount and the price the order opened at.
type orderRow struct {
	AccountID uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
	Margin    money.Money
	Quote     money.Money
	Status    string
}

// closeRow is the history of a position that has already been closed. Its close_id
// is what tells a redelivered CLOSE_ORDER from a second close of the same order.
type closeRow struct {
	CloseID uuid.UUID
	Symbol  string
	Amount  int64
	Quote   money.Money
	Change  money.Money
}

func (d *DB) closeTx(ctx context.Context, tx pgx.Tx, items []exec.Item, at exec.QuoteAt) ([]exec.Outcome, error) {
	now := time.Now()

	// Account locks first, in sorted order, then order rows in sorted order, then
	// the close history. This is the same order closeOne takes the rows in, and the
	// reason a close in this batch cannot deadlock against a one-at-a-time close in
	// another worker.
	accIDs := accountIDs(items)
	accounts, err := lockAccounts(ctx, tx, accIDs)
	if err != nil {
		return nil, err
	}
	ordIDs := orderIDs(items)
	orders, err := lockOrders(ctx, tx, ordIDs)
	if err != nil {
		return nil, err
	}
	closed, err := closeHistories(ctx, tx, ordIDs)
	if err != nil {
		return nil, err
	}

	verdicts := make([]closeVerdict, len(items))
	for i, it := range items {
		if _, ok := accounts[it.Account]; !ok {
			verdicts[i] = refuseClose(it, model.Rejectf(model.CodeAccountNotFound,
				"account %s does not exist", it.Account))
			continue
		}
		r, ok := orders[it.OrderID]
		if !ok {
			verdicts[i] = refuseClose(it, model.Rejectf(model.CodeOrderNotOpen,
				"order %s does not exist", it.OrderID))
			continue
		}
		if r.AccountID != it.Account {
			verdicts[i] = refuseClose(it, model.Rejectf(model.CodeOrderConflict,
				"order %s belongs to account %s, not %s", it.OrderID, r.AccountID, it.Account))
			continue
		}
		// The row, not the payload, decides the arithmetic from here on.
		it.Symbol, it.Side, it.Amount, it.Margin = r.Symbol, r.Side, r.Amount, r.Margin

		if c, seen := closed[it.OrderID]; seen {
			if c.CloseID == it.CloseID {
				// The same close arriving twice. The stored row is the truth about
				// what was credited, so it is what we report: a replay must not
				// claim different numbers than the first attempt. It reads no
				// account row, so it reports no post-state either.
				verdicts[i] = closeVerdict{state: vEcho, item: it, data: model.CloseData{
					CloseID:        c.CloseID.String(),
					OrderID:        it.OrderID.String(),
					Symbol:         c.Symbol,
					CloseQuote:     money.Text(c.Quote),
					BalanceChange:  money.Text(c.Change),
					MarginReturned: money.Text(it.Margin),
				}}
				continue
			}
			verdicts[i] = refuseClose(it, model.Rejectf(model.CodeOrderNotOpen,
				"order %s was closed by %s, not %s", it.OrderID, c.CloseID, it.CloseID))
			continue
		}
		if r.Status != "OPEN" {
			verdicts[i] = refuseClose(it, model.Rejectf(model.CodeOrderNotOpen,
				"order %s is closed and has no close row", it.OrderID))
			continue
		}

		quote, err := at(r.Symbol, now)
		if err != nil {
			// NO_QUOTE and QUOTE_STALE are answers, not accidents: an order on a
			// symbol nobody is quoting does not become closable by trying again.
			verdicts[i] = refuseClose(it, rejectFromErr(err))
			continue
		}
		it.CloseQuote = closePrice(r.Side, quote)
		it.BalanceChange = realizedPnl(r, it.CloseQuote)
		verdicts[i] = closeVerdict{state: vWrite, item: it}
	}

	// One position closes exactly once, so at most one copy of an order earns a close
	// row. A second copy carrying the same close_id is that close arriving twice and
	// is answered from the copy that writes it; a different close_id is the close-once
	// violation, which the unique index on closes(order_id) would refuse anyway.
	winner := make(map[uuid.UUID]int, len(items))
	for i, it := range items {
		v := &verdicts[i]
		if v.state != vWrite {
			continue
		}
		j, taken := winner[it.OrderID]
		if !taken {
			winner[it.OrderID] = i
			continue
		}
		if items[j].CloseID == it.CloseID {
			v.state = vFollow
			v.writer = j
			continue
		}
		v.state = vRefuse
		v.reject = model.Rejectf(model.CodeOrderNotOpen,
			"order %s was closed by %s, not %s", it.OrderID, items[j].CloseID, it.CloseID)
	}

	// A follower reports the numbers the winner credited. Nothing here re-reads the
	// account row, so it reports no post-state — as a replay never does.
	for i, it := range items {
		v := &verdicts[i]
		if v.state != vFollow {
			continue
		}
		w := verdicts[v.writer]
		v.state = vEcho
		v.data = model.CloseData{
			CloseID:        it.CloseID.String(),
			OrderID:        it.OrderID.String(),
			Symbol:         it.Symbol,
			CloseQuote:     money.Text(w.item.CloseQuote),
			BalanceChange:  money.Text(w.item.BalanceChange),
			MarginReturned: money.Text(it.Margin),
		}
	}

	// The close-once guard, in one statement over the accepted subset. The rows are
	// locked, so a short count means another transaction closed one of them between
	// our read and our lock — a race the drain answers exactly.
	var flipped []uuid.UUID
	for _, id := range ordIDs {
		if _, ok := winner[id]; ok {
			flipped = append(flipped, id)
		}
	}
	if len(flipped) > 0 {
		rows, err := tx.Query(ctx, `
			UPDATE orders SET status = 'CLOSED', updated_at = $2
			 WHERE order_id = ANY($1) AND status = 'OPEN'
			 RETURNING order_id`, uuidArgs(flipped), now.UnixNano())
		if err != nil {
			return nil, err
		}
		count := 0
		for rows.Next() {
			count++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if count != len(flipped) {
			return nil, fmt.Errorf("%w: flipped %d of %d orders", exec.ErrRollback, count, len(flipped))
		}
	}

	if len(flipped) > 0 {
		cols := []string{
			"close_id", "order_id", "account_id", "symbol", "amount",
			"close_quote", "balance_change", "source", "created_at",
		}
		values := make([][]any, 0, len(flipped))
		for _, id := range flipped {
			v := verdicts[winner[id]]
			values = append(values, []any{
				uuidArg(v.item.CloseID), uuidArg(v.item.OrderID), uuidArg(v.item.Account),
				v.item.Symbol, v.item.Amount,
				money.ToNumeric(v.item.CloseQuote), money.ToNumeric(v.item.BalanceChange),
				v.item.Command.Source, int64(v.item.Command.Timestamp),
			})
		}
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"closes"}, cols, pgx.CopyFromRows(values))
		if err != nil {
			// A unique index on close_id or order_id firing here means another
			// worker wrote the close our read did not see. The drain tells a
			// redelivered close from a real double close.
			return nil, err
		}
		if n != int64(len(flipped)) {
			return nil, fmt.Errorf("%w: copied %d of %d closes", exec.ErrRollback, n, len(flipped))
		}
	}

	// The account is credited whether or not it is still ACTIVE: the margin was
	// already taken, so refusing the PnL would destroy value.
	//
	// Balance moves by the PnL alone. Quota moves by the PnL plus the margin the
	// order had locked: a place took that margin from quota and left balance
	// untouched, so crediting it to balance too would pay the same money twice.
	credited := make(map[uuid.UUID]money.Money, len(accIDs))
	released := make(map[uuid.UUID]money.Money, len(accIDs))
	for _, id := range flipped {
		it := verdicts[winner[id]].item
		credited[it.Account] = credited[it.Account].Add(it.BalanceChange)
		released[it.Account] = released[it.Account].Add(it.BalanceChange.Add(it.Margin))
	}

	var batch pgx.Batch
	paid := make([]uuid.UUID, 0, len(accIDs))
	for _, id := range accIDs {
		if _, ok := credited[id]; !ok {
			continue
		}
		batch.Queue(`
			UPDATE accounts
			   SET balance = balance + $1, quota = quota + $2, updated_at = $3
			 WHERE account_id = $4
			 RETURNING balance, quota`,
			money.ToNumeric(credited[id]), money.ToNumeric(released[id]),
			now.UnixNano(), uuidArg(id))
		paid = append(paid, id)
	}

	after := make(map[uuid.UUID]moneyPair, len(paid))
	if len(paid) > 0 {
		br := tx.SendBatch(ctx, &batch)
		defer br.Close()
		for _, id := range paid {
			var balance, quota pgtype.Numeric
			if err := br.QueryRow().Scan(&balance, &quota); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return nil, fmt.Errorf("%w: account %s vanished mid-close", exec.ErrRollback, id)
				}
				return nil, err
			}
			m, err := moneyPairFrom(balance, quota)
			if err != nil {
				return nil, err
			}
			after[id] = m
		}
	}

	outcomes := make([]exec.Outcome, 0, len(items))
	for i := range items {
		v := verdicts[i]
		switch v.state {
		case vWrite:
			post := after[v.item.Account]
			outcomes = append(outcomes, exec.OK(v.item, model.CloseData{
				CloseID:        v.item.CloseID.String(),
				OrderID:        v.item.OrderID.String(),
				Symbol:         v.item.Symbol,
				CloseQuote:     money.Text(v.item.CloseQuote),
				BalanceChange:  money.Text(v.item.BalanceChange),
				MarginReturned: money.Text(v.item.Margin),
				BalanceAfter:   money.Text(post.Balance),
				QuotaAfter:     money.Text(post.Quota),
			}))
		case vEcho:
			outcomes = append(outcomes, exec.OK(v.item, v.data))
		default:
			outcomes = append(outcomes, exec.Rejected(v.item, v.reject))
		}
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
//
// Unlike places and closes, this batch is all-or-nothing. Its guards refuse for
// reasons a read cannot pre-decide — an update against an account that is not
// ACTIVE says nothing about whether the account is missing or deleted — so a
// refused statement rolls the transaction back and the drain diagnoses each item
// exactly. Account commands are provisioning, not the hot path.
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

		m, err := moneyPairFrom(balance, quota)
		if err != nil {
			return nil, err
		}
		outcomes = append(outcomes, exec.OK(it, model.AccountData{
			AccountID:    it.Account.String(),
			BalanceAfter: money.Text(m.Balance),
			QuotaAfter:   money.Text(m.Quota),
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

// verdict is one item's answer inside a batch, decided before the batch writes.
type verdict int

const (
	// vWrite is accepted: the item is written and its account is touched.
	vWrite verdict = iota
	// vEcho answers OK from a row that already exists, or from the first copy of the
	// same command in this flush. It writes nothing and moves no money.
	vEcho
	// vRefuse answers REJECTED with the guard that refused it.
	vRefuse
	// vWaiting is a place whose account's total demand is not yet known.
	vWaiting
	// vFollow is a second copy of one command inside this flush. It reports whatever
	// the copy that writes the row reported, which is settled by the time it is read.
	vFollow
)

// placeVerdict is a place's answer plus the data its OK carries.
type placeVerdict struct {
	state  verdict
	writer int
	item   exec.Item
	data   model.PlaceOrderData
	reject model.Reject
}

// closeVerdict is a close's answer. It carries its own copy of the item because a
// close's symbol, side, amount and margin come from the order row, not the payload.
type closeVerdict struct {
	state  verdict
	writer int
	item   exec.Item
	data   model.CloseData
	reject model.Reject
}

func refusePlace(it exec.Item, r model.Reject) placeVerdict {
	return placeVerdict{state: vRefuse, item: it, reject: r}
}

func refuseClose(it exec.Item, r model.Reject) closeVerdict {
	return closeVerdict{state: vRefuse, item: it, reject: r}
}

// accountState is the part of an account row a batch needs to decide an answer.
type accountState struct {
	status string
	quota  money.Money
}

// lockAccounts locks every account the batch touches, in sorted order, and returns
// what each one can support. Sorted order is the deadlock rule (docs/adr/0002): a
// batch that locked rows in arrival order would deadlock against a drain that locks
// one account at a time.
func lockAccounts(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]accountState, error) {
	out := make(map[uuid.UUID]accountState, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT account_id, status, quota FROM accounts
		 WHERE account_id = ANY($1) ORDER BY account_id FOR UPDATE`, uuidArgs(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw pgtype.UUID
		var status string
		var quota pgtype.Numeric
		if err := rows.Scan(&raw, &status, &quota); err != nil {
			return nil, err
		}
		q, err := money.FromNumeric(quota)
		if err != nil {
			return nil, err
		}
		out[uuidOf(raw)] = accountState{status: status, quota: q}
	}
	return out, rows.Err()
}

// lockOrders locks the order rows a batch touches, in sorted order, and returns the
// ones that exist. Absent means "this order does not exist", which is an answer the
// batch can give without a rollback.
func lockOrders(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]orderRow, error) {
	out := make(map[uuid.UUID]orderRow, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT order_id, account_id, symbol, side, amount, margin, order_quote, status
		  FROM orders WHERE order_id = ANY($1) ORDER BY order_id FOR UPDATE`, uuidArgs(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rawID, rawAccount pgtype.UUID
		var r orderRow
		var margin, quote pgtype.Numeric
		if err := rows.Scan(&rawID, &rawAccount, &r.Symbol, &r.Side, &r.Amount,
			&margin, &quote, &r.Status); err != nil {
			return nil, err
		}
		r.AccountID = uuidOf(rawAccount)
		if r.Margin, err = money.FromNumeric(margin); err != nil {
			return nil, err
		}
		if r.Quote, err = money.FromNumeric(quote); err != nil {
			return nil, err
		}
		out[uuidOf(rawID)] = r
	}
	return out, rows.Err()
}

// closeHistories reads the close rows for these orders. No lock: the order row
// above already serializes anyone closing the same position, so this read only has
// to tell a redelivered close from a second close of an already-closed order.
func closeHistories(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]closeRow, error) {
	out := make(map[uuid.UUID]closeRow, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT order_id, close_id, symbol, amount, close_quote, balance_change
		  FROM closes WHERE order_id = ANY($1) ORDER BY order_id`, uuidArgs(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rawOrder, rawClose pgtype.UUID
		var c closeRow
		var quote, change pgtype.Numeric
		if err := rows.Scan(&rawOrder, &rawClose, &c.Symbol, &c.Amount, &quote, &change); err != nil {
			return nil, err
		}
		c.CloseID = uuidOf(rawClose)
		if c.Quote, err = money.FromNumeric(quote); err != nil {
			return nil, err
		}
		if c.Change, err = money.FromNumeric(change); err != nil {
			return nil, err
		}
		out[uuidOf(rawOrder)] = c
	}
	return out, rows.Err()
}
