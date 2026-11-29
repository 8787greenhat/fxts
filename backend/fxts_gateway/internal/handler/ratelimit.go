package handler

import (
	"net/http"
	"sync"
	"time"
	"uuid"
)

// These bound the map. A bucket idle for longer than idleWindow has already
// refilled to its ceiling, so dropping it costs nothing; pruning only when the map
// is large keeps the common path a single mutex hold.
const (
	pruneAtUsers = 10_000
	idleWindow   = 15 * time.Minute
)

// RateLimiter is a token bucket per user on order commands. It lives in memory on
// purpose: this is a guard against one runaway client, not a quota the service has
// to enforce across instances. A second gateway instance doubles what one user can
// publish, and that is the honest trade — the alternative is a database write on
// every request, which turns a rate limiter into the thing that limits throughput.
// See docs/fxts_gateway/TODO.md for the shared-limiter option.
//
// It is the HTTP layer's, not internal/service's, because the refusal is only worth
// having where a request can be stopped before anything happens to it: an over-limit
// POST /orders answers here, so the body is never decoded, fxts_trading is never
// read, and above all no command is published. Checking it inside the service would
// mean the work it exists to prevent had already been done.
type RateLimiter struct {
	perSecond float64
	burst     int

	mu      sync.Mutex
	buckets map[uuid.UUID]*bucket
	now     func() time.Time
}

// bucket is one user's tokens and when they were last counted. Refills happen on
// touch rather than on a timer: there is no worker, and nothing to sweep when a
// user stops sending.
type bucket struct {
	tokens float64
	seen   time.Time
}

// NewRateLimiter sets the per-user ceiling to perSecond commands a second, with a
// burst of the same size: an idle user may fire off their rate at once, but no more.
// A rate of 0 refuses every command, which is how ORDER_RATE_PER_USER_PER_SEC=0
// reads — a deployment that means to stop order commands, not one that forgot to.
func NewRateLimiter(perSecond int, now func() time.Time) *RateLimiter {
	if now == nil {
		now = time.Now
	}
	return &RateLimiter{
		perSecond: float64(perSecond),
		burst:     perSecond,
		buckets:   map[uuid.UUID]*bucket{},
		now:       now,
	}
}

// allow takes one token. A caller that gets false must not hand the request to
// internal/service: the command would reach fxts_trading anyway, which is exactly
// what this limit exists to prevent.
//
// A refusal is not logged. A runaway client is the one moment this endpoint gets
// many requests per second, and logging each refusal would make the guard the thing
// that costs the CPU. docs/fxts_gateway/TODO.md parks the counter that would make it countable.
func (l *RateLimiter) allow(id uuid.UUID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	b := l.buckets[id]
	if b == nil {
		if len(l.buckets) >= pruneAtUsers {
			l.pruneLocked(now)
		}
		b = &bucket{tokens: float64(l.burst), seen: now}
		l.buckets[id] = b
	}

	b.tokens += now.Sub(b.seen).Seconds() * l.perSecond
	if b.tokens > float64(l.burst) {
		b.tokens = float64(l.burst)
	}
	b.seen = now

	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func (l *RateLimiter) pruneLocked(now time.Time) {
	for id, b := range l.buckets {
		if now.Sub(b.seen) > idleWindow {
			delete(l.buckets, id)
		}
	}
}

// respondTooManyRequests answers the one failure this package decides on its own.
// There is no service error to map through respondServiceErr because the request
// never reached internal/service; the code and message are the ones that endpoint
// has always answered with.
func respondTooManyRequests(w http.ResponseWriter) {
	respondError(w, http.StatusTooManyRequests, "too_many_requests", "too many order commands for this user")
}
