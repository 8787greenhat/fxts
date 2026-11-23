package state

import (
	"sync"
	"testing"
	"uuid"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fxts_trading/internal/money"
)

func account(balance, quota string) Account {
	return Account{
		Balance: decimal.RequireFromString(balance),
		Quota:   decimal.RequireFromString(quota),
	}
}

// sameMoney compares the value rather than its printed form, because a decimal
// keeps the scale it was parsed with: "989.40" and "989.4" are one quota.
func sameMoney(t *testing.T, got money.Money, want string) {
	t.Helper()
	require.True(t, got.Equal(decimal.RequireFromString(want)), "want %s, got %s", want, got)
}

func TestAbsentMeansAskTheDatabase(t *testing.T) {
	c := NewCache(4)

	a, ok := c.Get(uuid.NewV7())
	require.False(t, ok)
	require.True(t, a.Balance.IsZero(),
		"a miss must not read as an account that exists with a zero balance: that would report a missing account as an empty one")
	require.Equal(t, 0, c.Len())
}

func TestPutRecordsWhatTheDatabaseReturned(t *testing.T) {
	c := NewCache(4)
	id := uuid.NewV7()

	c.Put(id, account("1000.25", "989.40"))
	a, ok := c.Get(id)
	require.True(t, ok)
	sameMoney(t, a.Balance, "1000.25")
	sameMoney(t, a.Quota, "989.40")
	require.False(t, a.Deleted)

	// The next command's post-state replaces the previous one rather than adding a
	// second entry for the same account.
	next := account("1000.25", "500")
	next.Deleted = true
	c.Put(id, next)

	require.Equal(t, 1, c.Len())
	a, ok = c.Get(id)
	require.True(t, ok)
	sameMoney(t, a.Quota, "500")
	require.True(t, a.Deleted, "a deletion we have already applied keeps being refused")
}

// The bound is the only thing that stops this cache growing with the account
// population, so the eviction order is the behaviour worth pinning.
func TestCacheEvictsTheLeastRecentlyUsed(t *testing.T) {
	const max = 3
	c := NewCache(max)

	a, b, d := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	c.Put(a, account("1", "1"))
	c.Put(b, account("2", "2"))
	c.Put(d, account("3", "3"))

	// Reading b makes it the most recently used, so a becomes the oldest.
	_, ok := c.Get(b)
	require.True(t, ok)

	e := uuid.NewV7()
	c.Put(e, account("4", "4"))
	require.Equal(t, max, c.Len(), "the cache never grows past its bound")

	_, ok = c.Get(a)
	require.False(t, ok, "the untouched account is the one that goes")

	for _, id := range []uuid.UUID{b, d, e} {
		_, ok := c.Get(id)
		require.True(t, ok, "the recently used accounts stay")
	}
}

func TestDropAllIsWhatAPartitionRevokeDoes(t *testing.T) {
	c := NewCache(4)
	ids := make([]uuid.UUID, 4)
	for i := range ids {
		ids[i] = uuid.NewV7()
		c.Put(ids[i], account("100", "100"))
	}
	require.Equal(t, 4, c.Len())

	c.DropAll()

	require.Equal(t, 0, c.Len())
	for _, id := range ids {
		_, ok := c.Get(id)
		require.False(t, ok,
			"we may be about to lose these partitions, and a stale quota is worse than no cached quota")
	}

	// Still usable afterwards: DropAll rebuilds the index rather than closing it.
	fresh := uuid.NewV7()
	c.Put(fresh, account("1", "1"))
	_, ok := c.Get(fresh)
	require.True(t, ok)
}

func TestConcurrentUse(t *testing.T) {
	c := NewCache(16)
	ids := make([]uuid.UUID, 32)
	for i := range ids {
		ids[i] = uuid.NewV7()
	}

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				id := ids[(w*7+i)%len(ids)]
				c.Put(id, account("1000", "1000"))
				if a, ok := c.Get(id); ok {
					assert.True(t, a.Quota.Equal(decimal.RequireFromString("1000")))
				}
				assert.LessOrEqual(t, c.Len(), 16)
			}
		}(w)
	}
	wg.Wait()

	require.LessOrEqual(t, c.Len(), 16)
}

func BenchmarkGet(b *testing.B) {
	c := NewCache(100_000)
	id := uuid.NewV7()
	c.Put(id, account("1000", "1000"))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.Get(id)
	}
}
