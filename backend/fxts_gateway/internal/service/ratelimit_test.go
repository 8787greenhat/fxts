package service

import (
	"sync"
	"testing"
	"time"
	"uuid"
)

// fakeClock is the limiter's clock, moved by hand: a rate limit is about elapsed
// time, and waiting for real seconds in a test is the slowest way to learn nothing.
type fakeClock struct {
	mu sync.Mutex
	at time.Time
}

func newFakeClock(at time.Time) *fakeClock { return &fakeClock{at: at} }

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

// mustAllow fails the test on a refusal: a rate limit test refused where it expects
// a token has misread the refill, which is worth saying plainly.
func mustAllow(t *testing.T, l *rateLimiter, id uuid.UUID) {
	t.Helper()
	if !l.allow(id) {
		t.Fatalf("rate limiter refused a command for %v that the test expects to be allowed", id)
	}
}

func TestRateLimiterBurstsThenRefuses(t *testing.T) {
	user := uuid.New()
	clock := newFakeClock(time.Unix(1700000000, 0))
	limiter := newRateLimiter(3, clock.now)

	for i := 0; i < 3; i++ {
		mustAllow(t, limiter, user)
	}
	if limiter.allow(user) {
		t.Error("a fourth command in the same instant was allowed, want refusal")
	}
}

// TestRateLimiterRefillsPerSecond: the bucket is a rate, not an allowance — a user
// who waits gets their next command rather than spending a fixed total.
func TestRateLimiterRefillsPerSecond(t *testing.T) {
	user := uuid.New()
	clock := newFakeClock(time.Unix(1700000000, 0))
	limiter := newRateLimiter(2, clock.now)

	mustAllow(t, limiter, user)
	mustAllow(t, limiter, user)
	if limiter.allow(user) {
		t.Fatal("third immediate command allowed, want refusal")
	}

	clock.advance(500 * time.Millisecond)
	mustAllow(t, limiter, user)
	if limiter.allow(user) {
		t.Error("a second command after the same half second was allowed, want one token only")
	}

	clock.advance(5 * time.Second)
	mustAllow(t, limiter, user)
}

// TestRateLimiterCapsTheBurst: waiting for a minute does not bank a minute of
// commands. A client that idles and then bursts is limited to the same rate as one
// that kept sending, which is the point of a ceiling rather than an accumulator.
func TestRateLimiterCapsTheBurst(t *testing.T) {
	user := uuid.New()
	clock := newFakeClock(time.Unix(1700000000, 0))
	limiter := newRateLimiter(5, clock.now)

	clock.advance(time.Minute)

	allowed := 0
	for i := 0; i < 20; i++ {
		if limiter.allow(user) {
			allowed++
		}
	}
	if allowed != 5 {
		t.Errorf("allowed %d commands after a minute idle, want the burst ceiling of 5", allowed)
	}
}

// TestRateLimiterIsPerUser: one runaway client cannot spend another user's ceiling.
func TestRateLimiterIsPerUser(t *testing.T) {
	clock := newFakeClock(time.Unix(1700000000, 0))
	limiter := newRateLimiter(2, clock.now)
	first, second := uuid.New(), uuid.New()

	mustAllow(t, limiter, first)
	mustAllow(t, limiter, first)
	if limiter.allow(first) {
		t.Fatal("the first user was allowed a third command")
	}
	for i := 0; i < 2; i++ {
		mustAllow(t, limiter, second)
	}
	if limiter.allow(second) {
		t.Error("the second user got a third command too, want their own ceiling of 2")
	}
}

// TestRateLimiterHoldsUnderConcurrency: the map is shared by every request, so the
// burst is what the whole process allows rather than what each goroutine allows.
// Run with -race to check the mutex as well.
func TestRateLimiterHoldsUnderConcurrency(t *testing.T) {
	limiter := newRateLimiter(10, newFakeClock(time.Unix(1700000000, 0)).now)
	user := uuid.New()

	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if limiter.allow(user) {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if allowed != 10 {
		t.Errorf("%d of 200 concurrent commands allowed, want exactly the burst of 10", allowed)
	}
}

// TestRateLimiterPrunesIdleUsers: the map cannot grow with the user table. A bucket
// idle past the window has already refilled to its ceiling, so dropping it costs
// nothing — the next request starts a fresh full bucket, which is what an idle user
// would have anyway.
func TestRateLimiterPrunesIdleUsers(t *testing.T) {
	clock := newFakeClock(time.Unix(1700000000, 0))
	limiter := newRateLimiter(1, clock.now)

	idle := make([]uuid.UUID, pruneAtUsers)
	for i := range idle {
		idle[i] = uuid.New()
		mustAllow(t, limiter, idle[i])
	}
	if len(limiter.buckets) != pruneAtUsers {
		t.Fatalf("buckets = %d, want %d", len(limiter.buckets), pruneAtUsers)
	}

	// Every bucket is now older than the idle window, so the next new user triggers
	// a prune instead of an unbounded insert.
	clock.advance(idleWindow + time.Minute)
	fresh := uuid.New()
	mustAllow(t, limiter, fresh)

	if len(limiter.buckets) != 1 {
		t.Errorf("buckets after the prune = %d, want only the one the new user needs", len(limiter.buckets))
	}
	if _, ok := limiter.buckets[fresh]; !ok {
		t.Error("the prune dropped the bucket that was just created")
	}
}
