package handler

import (
	"net/http"
	"sync"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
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
func mustAllow(t *testing.T, l *RateLimiter, id uuid.UUID) {
	t.Helper()
	if !l.allow(id) {
		t.Fatalf("rate limiter refused a command for %v that the test expects to be allowed", id)
	}
}

func TestRateLimiterBurstsThenRefuses(t *testing.T) {
	user := uuid.New()
	clock := newFakeClock(time.Unix(1700000000, 0))
	limiter := NewRateLimiter(3, clock.now)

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
	limiter := NewRateLimiter(2, clock.now)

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
	limiter := NewRateLimiter(5, clock.now)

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
	limiter := NewRateLimiter(2, clock.now)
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
	limiter := NewRateLimiter(10, newFakeClock(time.Unix(1700000000, 0)).now)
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
	limiter := NewRateLimiter(1, clock.now)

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

// placeBody is the shortest legal POST /orders body, so a test can send the same
// command twice without rebuilding it.
func placeBody(accountID uuid.UUID) string {
	return `{"action":"place","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"buy","amount":1}`
}

// TestOrderSubmitIsRateLimitedPerUser is the endpoint's half of the limit: the third
// command in the same instant answers 429 too_many_requests, and — the reason the
// limiter lives here rather than in internal/service — the service is never asked.
// A read is not what the ceiling bounds: the same user can still list their orders
// while their writes are refused, because nginx limits the reads (docs/fxts_gateway/TODO.md).
func TestOrderSubmitIsRateLimitedPerUser(t *testing.T) {
	accountID := uuid.New()
	orders := &stubOrders{result: model.OrderResult{Status: model.OrderPending}}

	api := newAPI(&stubAuth{userID: uuid.New()}, &stubUsers{})
	api.orders = orders
	api.limiter = NewRateLimiter(2, nil)

	body := placeBody(accountID)
	for i := 0; i < 2; i++ {
		if code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body); code != http.StatusAccepted {
			t.Fatalf("submit %d = %d %s, want 202", i, code, errCode)
		}
	}

	code, errCode, message := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body)
	if code != http.StatusTooManyRequests || errCode != "too_many_requests" {
		t.Errorf("third submit = %d %s, want 429 too_many_requests", code, errCode)
	}
	if message == "" {
		t.Error("429 answered with no message")
	}
	if orders.submitCalls != 2 {
		t.Errorf("the service was asked %d times, want 2: a refused command must never reach it", orders.submitCalls)
	}

	if code, _, _ := api.call(t, http.MethodGet, "/orders", "tok", "", ""); code != http.StatusOK {
		t.Errorf("GET /orders while writes are refused = %d, want 200: the ceiling is on commands only", code)
	}
}

// TestOrderSubmitRefusesBeforeDecodingTheBody: a refusal is decided before the body
// is read, so an over-limit client cannot make this service parse anything — nor
// spend a token on a request it would have rejected as malformed anyway.
func TestOrderSubmitRefusesBeforeDecodingTheBody(t *testing.T) {
	accountID := uuid.New()
	orders := &stubOrders{result: model.OrderResult{Status: model.OrderPending}}

	api := newAPI(&stubAuth{userID: uuid.New()}, &stubUsers{})
	api.orders = orders
	api.limiter = NewRateLimiter(1, nil)

	if code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, placeBody(accountID)); code != http.StatusAccepted {
		t.Fatalf("first submit = %d %s, want 202", code, errCode)
	}

	if code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, `not json`); code != http.StatusTooManyRequests || errCode != "too_many_requests" {
		t.Errorf("over-limit junk body = %d %s, want 429 too_many_requests rather than a body error", code, errCode)
	}
	if orders.submitCalls != 1 {
		t.Errorf("the service was asked %d times, want 1", orders.submitCalls)
	}
}

// TestOrderSubmitDoesNotSpendAnotherUsersCeiling: the bucket is keyed by the
// verified user id, so a client refused on its own limit says nothing about anybody
// else's. This is also why the check follows requireScope rather than preceding it:
// an anonymous request has no bucket to spend.
func TestOrderSubmitDoesNotSpendAnotherUsersCeiling(t *testing.T) {
	accountID := uuid.New()

	limiter := NewRateLimiter(1, nil)
	body := placeBody(accountID)

	first := &stubAuth{userID: uuid.New()}
	api := newAPI(first, &stubUsers{})
	api.limiter = limiter

	if code, _, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body); code != http.StatusAccepted {
		t.Fatalf("first user's submit = %d, want 202", code)
	}
	if code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body); code != http.StatusTooManyRequests {
		t.Fatalf("second submit from the same user = %d %s, want 429", code, errCode)
	}

	// The same limiter, a different token's user.
	api.auth = &stubAuth{userID: uuid.New()}
	if code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body); code != http.StatusAccepted {
		t.Errorf("another user's submit = %d %s, want 202 while the first is limited", code, errCode)
	}
}
