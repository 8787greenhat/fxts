// Package state is the in-memory account view: what this process believes about
// every account, between reconciles.
//
// One goroutine owns a View. Nothing in this package is safe for concurrent use,
// and nothing needs to be: the engine's owner goroutine is the only reader and the
// only writer, which is what keeps a decision from being made against a half
// applied batch. See docs/adr/0001.
//
// State arrives from three places and they are not equal. The snapshot from
// trading's database is truth. Events from fx.trades move it between reconciles.
// A pending close marker is neither — it is this process's own note that it asked
// for a close, and it survives a reconcile because the database does not know
// what the engine is waiting for.
package state

import (
	"sort"
	"time"
	"uuid"

	"fxts_risk/internal/model"
	"fxts_risk/internal/repo"
)

// Side names for the two order sides, mirroring trading's CHECK constraint on
// orders.side. They live here because a Position is what carries them.
const (
	SideBuy  = "BUY"
	SideSell = "SELL"
)

// Position is one open position as this process holds it. There are no partial
// closes in this family, so a row is a whole position and an order_id is the
// position's identity.
type Position struct {
	OrderID uuid.UUID
	Symbol  string
	Side    string
	Amount  int64
	Quote   model.Money
	Margin  model.Money
}

// Account is one account's money state plus what it holds.
//
// Known says whether the Balance here is a number this process was actually
// told. An account learned from a PLACE_ORDER event has positions and no Balance,
// and deciding a Stop-out against an assumed zero would close a freshly
// provisioned account on its first price. Absence of a number is not a number of
// zero — see GLOSSARY.md's Unknown account.
type Account struct {
	ID      uuid.UUID
	Known   bool
	Balance model.Money
	// Quota is what the database said at the last reconcile, or nil between
	// event-learned updates. It never decides anything — Margin Level is
	// Equity over Used Margin — it is what the invariant check compares against.
	Quota     model.Money
	Status    string
	Positions map[uuid.UUID]Position
}

// UsedMargin is the margin locked by everything this account holds. Zero means
// there is nothing to divide by, so there is no Margin Level and no Stop-out.
func (a *Account) UsedMargin() model.Money {
	total := model.Zero
	for _, p := range a.Positions {
		total = total.Add(p.Margin)
	}
	return total
}

// Drift is one account whose quota does not match the invariant
// quota = balance − Σ margin. It is reported, never repaired: this service has no
// write path, and a mismatch is trading's business to notice.
type Drift struct {
	Account  uuid.UUID
	Expected model.Money
	Actual   model.Money
}

// View is the account view plus the index and bookkeeping the engine needs.
type View struct {
	accounts map[uuid.UUID]*Account
	// bySymbol is why a quote batch only re-decides the accounts that could have
	// moved: prices arrive for symbols, and a full pass over the book on every
	// batch is work that changes nothing for everyone else.
	bySymbol map[string]map[uuid.UUID]bool

	// applied is every fx.trades command_id this process has acted on, with the
	// timestamp that won. At-least-once delivery means the same event arrives
	// more than once, and applying a close's balance delta twice would move an
	// account that nobody asked to move.
	applied map[uuid.UUID]int64

	// pending is this process's note that a close has been asked for: keyed by
	// order_id, because one order can only ever be closed once.
	pending map[uuid.UUID]*Pending
}

// Pending is the engine's claim on one position.
//
// CloseID is reused across retries of the same decision and replaced only when
// the attempts run out: trading records closes by close_id and answers a repeat of
// the same one as a replay. Attempts counts publishes this process has made for
// that close_id.
//
// Next is the earliest moment the claim may be acted on again. Publishing sets it
// one ClosePendingTTL out — that window is trading's answer arriving — and a
// retriable refusal clears it, so the next pass can retry promptly.
type Pending struct {
	AccountID uuid.UUID
	OrderID   uuid.UUID
	CloseID   uuid.UUID
	Attempts  int
	Since     time.Time
	Next      time.Time
	// Exhausted marks a close_id that used up CLOSE_MAX_ATTEMPTS. The next time
	// this claim is acted on it is released, so the position is asked for again
	// with a fresh close_id rather than a replay trading would answer with the
	// refusal it already gave.
	Exhausted bool
	// Refused is the code of the last refusal, so a retry is a decision rather
	// than a guess about whether trading will answer differently.
	Refused model.Code
}

func New() *View {
	return &View{
		accounts: make(map[uuid.UUID]*Account),
		bySymbol: make(map[string]map[uuid.UUID]bool),
		applied:  make(map[uuid.UUID]int64),
		pending:  make(map[uuid.UUID]*Pending),
	}
}

// Account returns the account this process holds for an id, reporting false when
// it has never been told about it.
func (v *View) Account(id uuid.UUID) (*Account, bool) {
	a, ok := v.accounts[id]
	return a, ok
}

// AccountOrNil is Account for callers that only need the pointer to note as
// touched. An event for an account this process has never heard of still exists in
// the view — ApplyEvents creates it — so nil here means the id vanished between
// applying and looking it up.
func (v *View) AccountOrNil(id uuid.UUID) *Account { return v.accounts[id] }

// Accounts is every account, sorted by id. Sorted so a tick's log and metrics
// read the same order run to run.
func (v *View) Accounts() []*Account {
	out := make([]*Account, 0, len(v.accounts))
	for _, a := range v.accounts {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Compare(out[j].ID) < 0 })
	return out
}

// Count reports how many accounts are held, which is the size of the book this
// process is watching.
func (v *View) Count() int { return len(v.accounts) }

// ForSymbols returns the accounts holding any of these symbols. An index, not a
// scan: a quote batch names a handful of symbols and the accounts that could have
// moved are only theirs.
func (v *View) ForSymbols(symbols []string) []*Account {
	seen := make(map[uuid.UUID]bool)
	out := make([]*Account, 0)
	for _, s := range symbols {
		for id := range v.bySymbol[s] {
			if !seen[id] {
				seen[id] = true
				if a, ok := v.accounts[id]; ok {
					out = append(out, a)
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Compare(out[j].ID) < 0 })
	return out
}

// Claim starts a close decision for an order, or reports the pending one that is
// already there. The caller decides what to do with an existing claim: a retriable
// refusal means retry, an unanswered one means wait for the TTL.
func (v *View) Claim(accountID, orderID uuid.UUID, at time.Time) *Pending {
	if p, ok := v.pending[orderID]; ok {
		return p
	}
	p := &Pending{AccountID: accountID, OrderID: orderID, CloseID: uuid.NewV7(), Since: at}
	v.pending[orderID] = p
	return p
}

// PendingFor returns the claim on an order.
func (v *View) PendingFor(orderID uuid.UUID) (*Pending, bool) {
	p, ok := v.pending[orderID]
	return p, ok
}

// Release drops a claim, so the position can be decided again with a fresh
// close_id on a later tick.
func (v *View) Release(orderID uuid.UUID) { delete(v.pending, orderID) }

// PendingCount reports how many closes are outstanding.
func (v *View) PendingCount() int { return len(v.pending) }

// Replace installs a snapshot as truth: every account and every open position
// this process should believe in, replacing whatever it held.
//
// Rows the database no longer has are dropped, which is what closes an account an
// operator deleted out of the watch set. Claims survive when their order is still
// open, because the database has no column for what the engine is waiting on —
// clearing them on every reconcile would re-ask for the same close forever.
func (v *View) Replace(snap repo.Snapshot) []Drift {
	accounts := make(map[uuid.UUID]*Account, len(snap.Accounts))
	for _, row := range snap.Accounts {
		accounts[row.AccountID] = &Account{
			ID: row.AccountID, Known: true, Balance: row.Balance, Quota: row.Quota,
			Status: row.Status, Positions: make(map[uuid.UUID]Position),
		}
	}

	bySymbol := make(map[string]map[uuid.UUID]bool, len(snap.Orders))
	open := make(map[uuid.UUID]bool, len(snap.Orders))
	for _, row := range snap.Orders {
		a, ok := accounts[row.AccountID]
		if !ok {
			// A position whose account is not in the snapshot cannot be decided:
			// there is no Balance to add its PnL to. It is dropped rather than
			// kept, because keeping it would hold a position nobody can price.
			continue
		}
		a.Positions[row.OrderID] = Position{
			OrderID: row.OrderID, Symbol: row.Symbol, Side: row.Side,
			Amount: row.Amount, Quote: row.Quote, Margin: row.Margin,
		}
		open[row.OrderID] = true
		if bySymbol[row.Symbol] == nil {
			bySymbol[row.Symbol] = make(map[uuid.UUID]bool)
		}
		bySymbol[row.Symbol][row.AccountID] = true
	}

	var drift []Drift
	for _, a := range accounts {
		used := a.UsedMargin()
		expected := a.Balance.Sub(used)
		if !expected.Equal(a.Quota) {
			drift = append(drift, Drift{Account: a.ID, Expected: expected, Actual: a.Quota})
		}
	}

	v.accounts = accounts
	v.bySymbol = bySymbol

	for orderID := range v.pending {
		if !open[orderID] {
			delete(v.pending, orderID)
		}
	}
	sort.Slice(drift, func(i, j int) bool { return drift[i].Account.Compare(drift[j].Account) < 0 })
	return drift
}

// Applied records an fx.trades command_id. It reports whether this is the first
// time this process has seen it, and for a repeat it keeps the newer timestamp —
// last event per command_id wins, so a redelivery that arrives with a later stamp
// still gets applied.
func (v *View) Applied(commandID uuid.UUID, at int64) bool {
	seen, ok := v.applied[commandID]
	if ok && seen >= at {
		return false
	}
	v.applied[commandID] = at
	return true
}

// AddAccount records an account from a CREATE_ACCOUNT or UPDATE_BALANCE event,
// supplying the absolute Balance the event carries. An account that arrived from
// a place first is upgraded here, which is what turns an Unknown account back
// into a decidable one.
func (v *View) AddAccount(id uuid.UUID, balance, quota model.Money, status string) {
	a, ok := v.accounts[id]
	if !ok {
		a = &Account{ID: id, Positions: make(map[uuid.UUID]Position)}
		v.accounts[id] = a
	}
	a.Known = true
	a.Balance = balance
	a.Quota = quota
	if status != "" {
		a.Status = status
	}
}

// AddPosition records a position from a PLACE_ORDER event.
//
// An account that has no Balance yet gets the position and stays Unknown: it is
// watched from the moment it holds something, and decided as soon as a Balance
// arrives — from its own account event or from the next reconcile.
func (v *View) AddPosition(accountID uuid.UUID, p Position) {
	a, ok := v.accounts[accountID]
	if !ok {
		a = &Account{ID: accountID, Positions: make(map[uuid.UUID]Position)}
		v.accounts[accountID] = a
	}
	if a.Positions == nil {
		a.Positions = make(map[uuid.UUID]Position)
	}
	a.Positions[p.OrderID] = p
	if v.bySymbol[p.Symbol] == nil {
		v.bySymbol[p.Symbol] = make(map[uuid.UUID]bool)
	}
	v.bySymbol[p.Symbol][accountID] = true
}

// ClosePosition removes a position and credits or debits the balance by the
// change the event carried.
//
// The change is a delta, not a post-state, and it is applied rather than
// assigned: trading omits balance_after on a replay, so an absolute read would be
// a value we did not read.
func (v *View) ClosePosition(accountID, orderID uuid.UUID, change model.Money) {
	a, ok := v.accounts[accountID]
	if !ok {
		return
	}
	p, ok := a.Positions[orderID]
	if !ok {
		return
	}
	delete(a.Positions, orderID)
	v.unindex(a, p.Symbol)
	v.Release(orderID)
	if a.Known {
		a.Balance = a.Balance.Add(change)
		a.Quota = model.Zero // the reconcile re-reads it; until then it is unknown
	}
}

// DropPosition forgets a position trading says cannot be closed — ORDER_NOT_OPEN
// or ORDER_CONFLICT. Trading's answer is truth about that order, so keeping it in
// the view would mean deciding a Stop-out against something that is already gone.
func (v *View) DropPosition(accountID, orderID uuid.UUID) {
	a, ok := v.accounts[accountID]
	if !ok {
		return
	}
	p, ok := a.Positions[orderID]
	if !ok {
		return
	}
	delete(a.Positions, orderID)
	v.unindex(a, p.Symbol)
	v.Release(orderID)
}

// unindex removes an account from a symbol's set, and only once it holds no other
// position of that symbol. An account that closes one of two EURUSD positions is
// still an account a EURUSD price moves, and dropping its index entry there would
// quietly stop deciding it until the next reconcile.
func (v *View) unindex(a *Account, symbol string) {
	set, ok := v.bySymbol[symbol]
	if !ok {
		return
	}
	for _, p := range a.Positions {
		if p.Symbol == symbol {
			return
		}
	}
	delete(set, a.ID)
	if len(set) == 0 {
		delete(v.bySymbol, symbol)
	}
}

// ForgetAccount drops an account entirely, which is what a DELETE_ACCOUNT OK
// event means: the positions went with it.
func (v *View) ForgetAccount(id uuid.UUID) {
	a, ok := v.accounts[id]
	if !ok {
		return
	}
	for orderID := range a.Positions {
		v.Release(orderID)
	}
	for symbol, set := range v.bySymbol {
		delete(set, id)
		if len(set) == 0 {
			delete(v.bySymbol, symbol)
		}
	}
	delete(v.accounts, id)
}

// Balance is the account's Balance, and whether this process knows it. Callers
// that decide must not use the returned zero when Known is false — that is the
// whole content of the Unknown account rule.
func (a *Account) BalanceOrZero() (model.Money, bool) {
	if !a.Known {
		return model.Zero, false
	}
	return a.Balance, true
}
