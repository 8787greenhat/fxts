package main

import (
	"context"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"

	"fxts_gateway/internal/stream"
)

// The retry bounds for a stream whose consumer died. The first pause is short enough
// to survive a broker restart that happens during a deploy; the ceiling is low
// enough that an hour-long outage still means one reconnect every ten seconds rather
// than a stream that stopped answering an hour ago and never says so again.
//
// The loop is this service's own, and stays so: the shared module publishes no retry
// policy on purpose (fxts_common/docs/adr/0008). What a retry means here is not a
// resend — it is a socket that stays open and a caller that is told the stream paused
// and then told it resumed, which only the process holding the sockets can decide.
const (
	streamRetryFirst = 250 * time.Millisecond
	streamRetryMax   = 10 * time.Second
)

// runStream reads one topic for as long the process lives, going back to the broker
// when the consumer it was reading through stops.
//
// A dead consumer does not end the connections: they stay open and are told the
// stream paused, then told it resumed. Closing them would punish a caller for a
// broker outage it cannot do anything about, and the socket is the more expensive
// thing to rebuild — the caller would have to re-authenticate and re-choose its
// accounts for an outage that lasts one retry.
//
// `done` is closed when this stops for good, which is what keeps the process from
// exiting while a consumer is still reaching a broker it should have left.
func runStream(ctx context.Context, hub *stream.Hub, lag *streamLag, name string,
	handler broker.Handler, open func() (broker.Consumer, error), done chan<- struct{}) {
	defer close(done)

	backoff := streamRetryFirst
	for {
		if ctx.Err() != nil {
			return
		}

		consumer, err := open()
		if err != nil {
			logger.L.Warn("stream: cannot start reading", "stream", name, "error", err.Error())
			hub.Pause(name)
			if !sleepUntil(ctx, backoff) {
				return
			}
			backoff = nextStreamRetry(backoff)
			continue
		}

		lag.set(name, consumer)
		hub.Resume(name)
		logger.L.Info("stream: reading", "stream", name)
		err = consumer.Start(ctx, handler)
		consumer.Close()
		lag.clear(name)

		if ctx.Err() != nil {
			logger.L.Info("stream: stopped reading", "stream", name)
			return
		}
		logger.L.Warn("stream: stopped reading, going back to the broker",
			"stream", name, "error", streamErrText(err), "retry_in", backoff)
		hub.Pause(name)
		if !sleepUntil(ctx, backoff) {
			return
		}
		backoff = nextStreamRetry(backoff)
	}
}

// sleepUntil waits d unless the process is leaving. It reports whether it got the
// whole interval, so a SIGTERM during a backoff ends the stream immediately instead
// of after the pause it had already settled into.
func sleepUntil(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func nextStreamRetry(d time.Duration) time.Duration {
	next := d * 2
	if next > streamRetryMax {
		return streamRetryMax
	}
	return next
}

// streamErrText names a consumer's end for the log. A Kafka consumer that was closed
// returns nil, which reads as an accident unless it is said outright.
func streamErrText(err error) string {
	if err == nil {
		return "the consumer closed"
	}
	return err.Error()
}
