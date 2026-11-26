// Package broker is the transport seam. Only Kafka is implemented here, so
// nothing above this package knows about offsets, partitions as objects,
// subscription types or acknowledgment models.
//
// The seam is deliberately batch-shaped and commit-oriented: a Consumer hands
// the service a Job of messages and the Job's Commit function is called only
// after the work those messages carried has been done. For this service "done"
// means applied to the account view *and* any FORCE_CLOSE it produced has been
// acknowledged by the broker — committing a quote whose closes were never sent
// would lose the decision, not just the message.
//
// The shape is copied from fxts_trading's internal/broker rather than imported:
// Go's internal/ packages cannot cross module boundaries, and a shared module
// would couple two services' releases. See
// docs/adr/0003-the-broker-seam-is-copied-and-kafka-is-the-only-adapter.md.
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
	// ID is the transport's own handle for this message. The service never
	// inspects it.
	ID any
}

// Job is a run of messages from one partition, delivered in arrival order.
type Job struct {
	Topic     string
	Partition int32
	Msgs      []Message
	// Commit acknowledges exactly these messages. Call it once, after the work
	// is finished. Returning an error means the broker will redeliver, which this
	// service tolerates: applying the same event twice changes nothing, and a
	// re-sent FORCE_CLOSE carries the close_id trading deduplicates on.
	Commit func() error
}

// Handler processes a Job and owns its acknowledgment: it calls Job.Commit once
// the Job's work is finished, and does not commit work it could not finish.
//
// Blocking inside a Handler is how backpressure reaches the broker. The partition
// stops being polled and lag grows rather than memory. Lag growing is the
// intended failure mode — it is also what fxts_risk_consumer_lag exists to show.
type Handler func(ctx context.Context, job Job) error

// Consumer delivers Jobs for its topics until ctx is cancelled.
type Consumer interface {
	Start(ctx context.Context, handler Handler) error
	Close() error
	// Lag reports records behind the high watermark, summed per topic. A dead or
	// stalled consumer shows here before it shows anywhere else, because the
	// account view goes stale quietly.
	Lag() map[string]int64
}

// Producer publishes messages. Implementations send once and report what the
// broker said: there is no internal retry, and a failed publish means the
// decision it carried is retried on the next evaluation pass.
type Producer interface {
	Produce(ctx context.Context, msgs []Message) error
	Close() error
}
