// Package broker is the transport seam. Both a Kafka and a Pulsar
// implementation are compiled in and the environment picks one at startup
// (MQ_KIND), so nothing above this package knows about offsets, partitions as
// objects, subscription types or acknowledgment models.
//
// The seam is deliberately batch-shaped and commit-oriented: a Consumer hands
// the service a Job of messages and the Job's Commit function is called only
// after the database transaction covering those messages has committed. That
// single rule is what makes at-least-once delivery the default on either
// broker. See docs/adr/0001-at-least-once-with-natural-key-idempotency.md.
package broker

import (
	"context"
	"time"
)

// Message is one transport message.
type Message struct {
	Topic       string
	Key         string
	Value       []byte
	Headers     map[string]string
	PublishTime time.Time
	// ID is the transport's own handle for this message (a Kafka record or a
	// Pulsar MessageID). The service never inspects it.
	ID any
}

// Job is a run of messages from one partition (Kafka) or one consumer
// subscription (Pulsar), delivered in arrival order.
type Job struct {
	Topic     string
	Partition int32
	Msgs      []Message
	// Commit acknowledges exactly these messages. Call it once, after the work
	// is durable. Returning an error means the broker will redeliver, which the
	// service tolerates because order_id, close_id and account_id are natural
	// idempotency keys.
	Commit func() error
}

// Handler processes a Job and owns its acknowledgment: it calls Job.Commit once
// the Job's work is durable, and does not commit work it could not finish.
//
// Blocking inside a Handler is how backpressure reaches the broker. On Kafka the
// partition stops being polled; on Pulsar the receiver queue fills and the broker
// holds the backlog. Lag growing is the intended failure mode — memory growing is
// not.
type Handler func(ctx context.Context, job Job) error

// Consumer delivers Jobs for its topics until ctx is cancelled.
type Consumer interface {
	Start(ctx context.Context, handler Handler) error
	Close() error
}

// Producer publishes messages. Implementations send once and report what the
// broker said: there is no internal retry, and callers treat a failure as a
// lost status message rather than a reason to stall a partition.
type Producer interface {
	Produce(ctx context.Context, msgs []Message) error
	Close() error
}
