package service

import (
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

func newRateLimiter(perSecond int, now func() time.Time) *rateLimiter {
	if now == nil {
		now = time.Now
	}
	return &rateLimiter{
		perSecond: float64(perSecond),
		burst:     perSecond,
		buckets:   map[uuid.UUID]*bucket{},
		now:       now,
	}
}

// allow takes one token. A caller that gets false must not publish: the command
// would reach fxts_trading anyway, which is exactly what this limit exists to
// prevent.
func (l *rateLimiter) allow(id uuid.UUID) bool {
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

func (l *rateLimiter) pruneLocked(now time.Time) {
	for id, b := range l.buckets {
		if now.Sub(b.seen) > idleWindow {
			delete(l.buckets, id)
		}
	}
}
