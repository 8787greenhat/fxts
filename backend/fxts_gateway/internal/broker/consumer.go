package broker

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Inbound is one message arriving from a topic. Key is the producer's partition
// key — an account id on fx.trades, nothing on fx.quotes — and Headers is what
// the producer attached for a human reading the topic. The stream edge parses
// Value and ignores both.
type Inbound struct {
	Topic       string
	Key         string
	Value       []byte
	Headers     map[string]string
	PublishTime time.Time
}

// Job is a run of messages delivered together: one partition poll on Kafka, one
// message on Pulsar.
type Job struct {
	Topic     string
	Partition int32
	Msgs      []Inbound
	// Commit says these messages have been handed to everything that wanted them
	// and will not be looked at again. On Pulsar that is an acknowledgment; on
	// Kafka it stores nothing, because the streams keep no position — the group
	// name belongs to one instance alone (docs/adr/0007) and nothing is replayed
	// (docs/adr/0008).
	Commit func() error
}

// Handler processes a Job and acknowledges it. The gateway's handler is a fan-out
// into bounded per-connection queues, so it never blocks: backpressure on this
// path is a dropped frame to one slow client, not lag on a topic another service
// owns.
type Handler func(ctx context.Context, job Job) error

// Consumer delivers Jobs for its topic until ctx is cancelled. Returning from
// Start means the topic is no longer being read: the caller decides whether that
// is a shutdown or a broker to go back to.
type Consumer interface {
	Start(ctx context.Context, handler Handler) error
	Close() error
}

// ConsumerOptions configures one consumer on one topic.
type ConsumerOptions struct {
	KafkaBrokers []string
	PulsarURL    string
	Topic        string
	// Group is the consumer group on Kafka and the subscription name on Pulsar.
	// It names this instance, which is what makes every instance receive every
	// message instead of a share of them (docs/adr/0007).
	Group string
	// Every consumer starts at the topic's tail, and there is no option to ask
	// otherwise. A live stream can promise only what happens from the moment it
	// opens (docs/adr/0008), and a replay would put weeks of old quotes in front of
	// a connection that is about to be told the current price.
}

// NewConsumer builds the driver named by kind.
func NewConsumer(kind Kind, opts ConsumerOptions) (Consumer, error) {
	if opts.Topic == "" {
		return nil, errors.New("broker: a consumer needs a topic")
	}
	if opts.Group == "" {
		return nil, errors.New("broker: a consumer needs a group or subscription name")
	}
	switch kind {
	case KindKafka:
		return newKafkaConsumer(opts)
	case KindPulsar:
		return newPulsarConsumer(opts)
	default:
		return nil, fmt.Errorf("broker: MQ_KIND must be kafka or pulsar, got %q", kind)
	}
}
