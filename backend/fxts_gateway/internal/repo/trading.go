package repo

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// GatewayReader reads the three views fxts_trading publishes for this service.
// It is read-only by construction: the role behind the pool has SELECT on those
// views and nothing else, so a write here fails in the database rather than in a
// code review. See docs/adr/0002.
type GatewayReader struct {
	pool *pgxpool.Pool
}

func NewGatewayReader(db *TradingDB) *GatewayReader {
	return &GatewayReader{pool: db.Pool}
}

// TradingAccount is one gateway_accounts row. Money arrives as text with 10 fixed
// decimals, which is exactly how fxts_trading renders it in its own API: a numeric
// column cast to text keeps its declared scale, so no decimal arithmetic is needed
// here and no float ever enters the path.
type TradingAccount struct {
	AccountID uuid.UUID
	Balance   string
	Quota     string
	Status    string // 'ACTIVE' or 'DELETED', as trading stores it
	CreatedAt int64  // Unix nanoseconds: trading's timestamps are bigints
}

// OpenTotals is what an account currently has locked, summed from gateway_orders.
// The view publishes orders, not aggregates, so this is the arithmetic the
// published contract leaves to the reader.
type OpenTotals struct {
	OpenOrders int64
	UsedMargin string
}

// AccountStates reads the money state for a set of account ids. Ids the view has
// no row for are simply absent: an id this service bound before fxts_trading
// consumed its CREATE_ACCOUNT is not trading's problem to report, and the service
// renders it as unprovisioned.
//
// The ids are the caller's own bindings, so this is an ownership filter as much as
// a lookup: a stranger's account id is not in the set and cannot be read.
func (g *GatewayReader) AccountStates(ctx context.Context, accountIDs []uuid.UUID) (map[uuid.UUID]TradingAccount, error) {
	if len(accountIDs) == 0 {
		return map[uuid.UUID]TradingAccount{}, nil
	}
	ids := textIDs(accountIDs)

	rows, err := g.pool.Query(ctx,
		`SELECT account_id::text, balance::text, quota::text, status, created_at
		 FROM gateway_accounts
		 WHERE account_id = ANY($1::uuid[])`,
		ids)
	if err != nil {
		return nil, tradingErr(err)
	}
	defer rows.Close()

	out := make(map[uuid.UUID]TradingAccount, len(ids))
	for rows.Next() {
		var (
			account TradingAccount
			idText  string
		)
		if err := rows.Scan(&idText, &account.Balance, &account.Quota, &account.Status, &account.CreatedAt); err != nil {
			return nil, tradingErr(err)
		}
		if account.AccountID, err = parseID("gateway_accounts.account_id", idText); err != nil {
			return nil, err
		}
		out[account.AccountID] = account
	}
	if err := rows.Err(); err != nil {
		return nil, tradingErr(err)
	}
	return out, nil
}

// OpenTotalsByAccount reports how many orders are still open per account, and the
// margin those orders still hold. Accounts with nothing open are absent, which is
// the same answer as zero: the service renders zero either way.
func (g *GatewayReader) OpenTotalsByAccount(ctx context.Context, accountIDs []uuid.UUID) (map[uuid.UUID]OpenTotals, error) {
	if len(accountIDs) == 0 {
		return map[uuid.UUID]OpenTotals{}, nil
	}
	ids := textIDs(accountIDs)

	rows, err := g.pool.Query(ctx,
		`SELECT account_id::text, count(*)::bigint, coalesce(sum(margin), 0)::text
		 FROM gateway_orders
		 WHERE status = 'OPEN' AND account_id = ANY($1::uuid[])
		 GROUP BY account_id`,
		ids)
	if err != nil {
		return nil, tradingErr(err)
	}
	defer rows.Close()

	out := map[uuid.UUID]OpenTotals{}
	for rows.Next() {
		var (
			totals OpenTotals
			idText string
			margin string
		)
		if err := rows.Scan(&idText, &totals.OpenOrders, &margin); err != nil {
			return nil, tradingErr(err)
		}
		id, err := parseID("gateway_orders.account_id", idText)
		if err != nil {
			return nil, err
		}
		// sum() of an empty group is NULL, which coalesce turns into zero with the
		// same 10-decimal shape as every other money value here.
		totals.UsedMargin = margin
		out[id] = totals
	}
	if err := rows.Err(); err != nil {
		return nil, tradingErr(err)
	}
	return out, nil
}

// TradingClose is the close that ended an order, from gateway_closes.
// BalanceChange is the realized PnL, the only thing the close moved in balance.
type TradingClose struct {
	CloseID       uuid.UUID
	ClosePrice    string
	BalanceChange string
	Source        string
	CreatedAt     int64
}

// TradingOrder is one gateway_orders row, with its close when it has one. A close
// joined through a LEFT JOIN leaves Close nil for an open order.
type TradingOrder struct {
	OrderID   uuid.UUID
	AccountID uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
	OpenPrice string
	Margin    string
	Status    string // 'OPEN' or 'CLOSED'
	CreatedAt int64
	Close     *TradingClose
}

// OrdersQuery is a page of orders narrowed to the caller's own accounts. Statuses
// are fxts_trading's uppercase values; an empty set means "any".
//
// KeyNanos and KeyOrderID are the last row of the previous page. Orders are newest
// first, so a page continues strictly older than that pair; the zero value is the
// newest page. This is a keyset rather than an offset: trading keeps writing orders
// while a client pages, and an offset would either repeat or skip a row that moved
// underneath it.
type OrdersQuery struct {
	AccountIDs []uuid.UUID
	Symbol     string
	Statuses   []string
	KeyNanos   int64
	KeyOrderID uuid.UUID
	Limit      int
}

// Orders reads one page. It fetches nothing about users: gateway_orders has no
// identity column, because this service is the one that decides who owns what.
func (g *GatewayReader) Orders(ctx context.Context, q OrdersQuery) ([]TradingOrder, error) {
	if len(q.AccountIDs) == 0 {
		return nil, nil
	}

	rows, err := g.pool.Query(ctx, ordersSQL,
		textIDs(q.AccountIDs),
		q.Symbol,
		q.Statuses,
		q.KeyNanos,
		q.KeyOrderID.String(),
		q.Limit,
	)
	if err != nil {
		return nil, tradingErr(err)
	}
	defer rows.Close()

	var out []TradingOrder
	for rows.Next() {
		var (
			order      TradingOrder
			orderID    string
			accountID  string
			closeID    *string
			closePrice *string
			balance    *string
			source     *string
			closeNanos *int64
		)
		err := rows.Scan(
			&orderID, &accountID, &order.Symbol, &order.Side, &order.Amount,
			&order.OpenPrice, &order.Margin, &order.Status, &order.CreatedAt,
			&closeID, &closePrice, &balance, &source, &closeNanos,
		)
		if err != nil {
			return nil, tradingErr(err)
		}

		if order.OrderID, err = parseID("gateway_orders.order_id", orderID); err != nil {
			return nil, err
		}
		if order.AccountID, err = parseID("gateway_orders.account_id", accountID); err != nil {
			return nil, err
		}
		if closeID != nil {
			id, err := parseID("gateway_closes.close_id", *closeID)
			if err != nil {
				return nil, err
			}
			order.Close = &TradingClose{
				CloseID:       id,
				ClosePrice:    deref(closePrice),
				BalanceChange: deref(balance),
				Source:        deref(source),
				CreatedAt:     deref(closeNanos),
			}
		}
		out = append(out, order)
	}
	if err := rows.Err(); err != nil {
		return nil, tradingErr(err)
	}
	return out, nil
}

// OrderAccount answers which account an order belongs to. It is the only way this
// service can check an order id: gateway_orders has no identity column, so the
// answer is an account id and the caller's bindings decide whether it is theirs.
// Closing someone else's order gets the same ErrNoOrder as closing one that does
// not exist. See docs/adr/0002.
func (g *GatewayReader) OrderAccount(ctx context.Context, orderID uuid.UUID) (uuid.UUID, error) {
	var (
		accountID string
		err       error
	)
	err = g.pool.QueryRow(ctx,
		`SELECT account_id::text FROM gateway_orders WHERE order_id = $1`,
		orderID.String()).Scan(&accountID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.UUID{}, ErrNoOrder
		}
		return uuid.UUID{}, tradingErr(err)
	}
	return parseID("gateway_orders.account_id", accountID)
}

// ordersSQL is the whole read: the user's accounts, optionally narrowed, pageed by
// keyset. gateway_closes.order_id is unique, so the join adds at most one close.
const ordersSQL = `
	SELECT o.order_id::text, o.account_id::text, o.symbol, o.side, o.amount,
	       o.order_quote::text, o.margin::text, o.status, o.created_at,
	       c.close_id::text, c.close_quote::text, c.balance_change::text, c.source, c.created_at
	FROM gateway_orders o
	LEFT JOIN gateway_closes c ON c.order_id = o.order_id
	WHERE o.account_id = ANY($1::uuid[])
	  AND ($2::text = '' OR o.symbol = $2)
	  AND ($3::text[] IS NULL OR o.status = ANY($3))
	  AND ($4::bigint = 0 OR (o.created_at, o.order_id) < ($4, $5::uuid))
	ORDER BY o.created_at DESC, o.order_id DESC
	LIMIT $6`

// textIDs renders ids as text for the array parameter. pgx has no codec for
// uuid.UUID, but it does send []string as text[] and the cast to uuid[] is the
// database's job.
func textIDs(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

func deref[T any](v *T) T {
	var zero T
	if v != nil {
		zero = *v
	}
	return zero
}

// tradingErr wraps a read failure with what the reader was doing. A permission
// error here means the read-only role was not granted the views, which is a setup
// mistake rather than a request problem.
func tradingErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42501" {
		return fmt.Errorf("%w (the read-only role needs SELECT on the gateway_* views: run fxts_trading's scripts/readonly-role.sql)", err)
	}
	return err
}
