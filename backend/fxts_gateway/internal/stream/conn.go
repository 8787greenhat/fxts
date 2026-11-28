package stream

import (
	"fxts_gateway/internal/model"
	"sync/atomic"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// Conn is one open stream: what it may be shown, the frames waiting to be written
// to it, and the channel that says this process is leaving.
//
// The queue is the whole contract between the fan-out and the socket. It is
// bounded and drop-oldest, which is what keeps the broker's reader goroutine from
// ever waiting on a client: a connection that stops reading loses frames and keeps
// its place, because the frames it loses are the oldest ones it would have read
// last anyway.
type Conn struct {
	userID uuid.UUID
	stream string
	// accounts is the ownership snapshot taken at the upgrade, for the trade
	// stream only; nil on a quote stream, where nothing is filtered.
	accounts map[string]struct{}

	queue   chan []byte
	closing chan struct{}

	drops     atomic.Int64
	firstDrop atomic.Bool
	removed   atomic.Bool
	closed    atomic.Bool
}

func newConn(userID uuid.UUID, stream string, accountIDs []string, queueMax int) *Conn {
	c := &Conn{
		userID:  userID,
		stream:  stream,
		queue:   make(chan []byte, queueMax),
		closing: make(chan struct{}),
	}
	if stream == model.StreamTrades {
		c.accounts = make(map[string]struct{}, len(accountIDs))
		for _, id := range accountIDs {
			c.accounts[id] = struct{}{}
		}
	}
	return c
}

// UserID is whose token opened this connection. The quote stream uses it for the
// log line at the connection's end and for nothing else: a quote belongs to nobody.
func (c *Conn) UserID() uuid.UUID { return c.userID }

// Stream is which endpoint this connection opened: "trades" or "quotes".
func (c *Conn) Stream() string { return c.stream }

// Queue is the encoded frames waiting to be written, oldest first.
func (c *Conn) Queue() <-chan []byte { return c.queue }

// Done is closed when the hub wants this connection ended — SIGTERM. The
// connection's loop is what turns that into a close frame.
func (c *Conn) Done() <-chan struct{} { return c.closing }

// Dropped counts the frames this connection lost, reported on its disconnect line
// so an operator can see a client that is too slow to keep up.
func (c *Conn) Dropped() int64 { return c.drops.Load() }

// enqueue puts one encoded frame in the queue, dropping the oldest frame when it is
// already full. It never blocks, and it never waits on a client: a connection that
// has stopped reading loses frames and keeps its place, because the frames it loses
// are the oldest ones it would have read last anyway.
//
// It reports how many frames were lost — this one, or the one that was waiting when
// this one could not fit — which is what the stream's drop counter counts. A client
// that cannot keep up is otherwise invisible: the topic keeps moving, the socket
// stays open, and the only thing that changed is what never arrived.
func (c *Conn) enqueue(data []byte) int64 {
	select {
	case c.queue <- data:
		return 0
	default:
	}

	lost := int64(0)
	select {
	case <-c.queue:
		lost++
	default:
	}
	select {
	case c.queue <- data:
	default:
		// Another message filled the gap that just opened, so this frame is the one
		// that goes rather than the oldest one waiting.
		lost++
	}
	if lost > 0 {
		c.drops.Add(lost)
		// Warned once per connection rather than once per frame: a client that has
		// stopped reading would otherwise turn a busy topic into a flood of identical
		// lines, and the total is reported when the connection ends anyway.
		if c.firstDrop.CompareAndSwap(false, true) {
			logger.L.Warn("stream: a connection is too slow, dropping its oldest frames",
				"stream", c.stream, "user_id", c.userID.String(), "queue_max", cap(c.queue))
		}
	}
	return lost
}

// closeOnce signals the connection to end, at most once, which is what lets
// Shutdown hand the same connection twice without panicking on a second close.
func (c *Conn) closeOnce() {
	if c.closed.CompareAndSwap(false, true) {
		close(c.closing)
	}
}
