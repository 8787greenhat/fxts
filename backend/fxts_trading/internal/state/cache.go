// Package state caches account balance and quota for the optimistic pre-check.
//
// It is a pre-check only, never the authority: the conditional UPDATE in
// internal/repo decides what actually happens. A stale entry can therefore cause
// a spurious INSUFFICIENT_QUOTA rejection, but it can never authorize a write the
// database would refuse. See docs/adr/0005-memory-is-a-precheck-not-a-decision.md.
package state

import (
	"container/list"
	"sync"
	"uuid"

	"fxts_trading/internal/money"
)

// Account is what we remember about one account.
type Account struct {
	Balance money.Money
	Quota   money.Money
	Deleted bool
}

// Cache is a bounded LRU. Below ~100k accounts the bound never binds; it exists
// so a long-lived process cannot grow without limit if the account population is
// larger than assumed.
type Cache struct {
	mu    sync.Mutex
	max   int
	order *list.List
	byID  map[uuid.UUID]*list.Element
}

type entry struct {
	id      uuid.UUID
	account Account
}

func NewCache(max int) *Cache {
	return &Cache{max: max, order: list.New(), byID: make(map[uuid.UUID]*list.Element)}
}

// Get returns a cached account, if we have one. Absent means "ask the database",
// not "the account does not exist".
func (c *Cache) Get(id uuid.UUID) (Account, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[id]
	if !ok {
		return Account{}, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*entry).account, true
}

// Put records the post-state the database just returned.
func (c *Cache) Put(id uuid.UUID, a Account) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.byID[id]; ok {
		el.Value.(*entry).account = a
		c.order.MoveToFront(el)
		return
	}
	c.byID[id] = c.order.PushFront(&entry{id: id, account: a})
	if c.order.Len() > c.max {
		if oldest := c.order.Back(); oldest != nil {
			c.order.Remove(oldest)
			delete(c.byID, oldest.Value.(*entry).id)
		}
	}
}

// DropAll discards every entry. It is called when partitions are revoked: we may
// be about to lose ownership of those accounts, and a stale quota is worse than
// no cached quota at all.
func (c *Cache) DropAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order = list.New()
	c.byID = make(map[uuid.UUID]*list.Element)
}

// Len reports how many accounts are cached.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}
