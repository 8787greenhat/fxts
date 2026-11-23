// Package pulsar implements broker.Consumer and broker.Producer on Pulsar.
//
// Command topics use a Key_Shared subscription keyed by account_id, which is what
// routes one account's commands to one consumer. Key_Shared ordering is
// best-effort across a rebalance, so correctness comes from the database guard,
// not from the broker. See docs/adr/0002-postgres-is-the-serialization-point.md.
//
// The quote topic needs every instance to see every price update. The Go client
// has no Broadcast subscription type, so the same effect is achieved the way
// Kafka does it here: a subscription name that includes the instance id, which
// gives each instance its own cursor over the whole topic.
package pulsar

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	"fxts_trading/internal/broker"
	"fxts_trading/internal/logger"
)

// ConsumerOptions configures one subscription on one topic.
type ConsumerOptions struct {
	URL          string
	Topic        string
	Subscription string
	// KeyShared routes by message key, one account's commands to one consumer.
	// Quote subscriptions leave it false: one consumer, whole topic.
	KeyShared bool
	// FromEarliest replays the topic on first subscribe. Quotes want that (a
	// replay is harmless because last-wins); command topics want the tail.
	FromEarliest bool
	// ReceiverSize is the transport-side bound: Pulsar stops dispatching to this
	// consumer while the handler blocks, so the backlog stays on the broker.
	ReceiverSize int
}

// Consumer is one Pulsar subscription. It delivers one Job per message; the
// batching window lives above the transport, in the partition worker.
type Consumer struct {
	client   pulsar.Client
	consumer pulsar.Consumer
	topic    string
}

func NewConsumer(o ConsumerOptions) (*Consumer, error) {
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:                     o.URL,
		ConnectionTimeout:       10 * time.Second,
		OperationTimeout:        10 * time.Second,
		KeepAliveInterval:       30 * time.Second,
		MaxConnectionsPerBroker: 4,
	})
	if err != nil {
		return nil, fmt.Errorf("pulsar: client: %w", err)
	}
	opts := pulsar.ConsumerOptions{
		Topic:                       o.Topic,
		SubscriptionName:            o.Subscription,
		Type:                        pulsar.Shared,
		ReceiverQueueSize:           o.ReceiverSize,
		NackRedeliveryDelay:         10 * time.Second,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionLatest,
	}
	if o.KeyShared {
		opts.Type = pulsar.KeyShared
		// Auto-split keeps one key's messages in publish order on one consumer.
		// Ordering is still best-effort across a rebalance, which is why the
		// database guard, not the subscription, decides what a close means.
		opts.KeySharedPolicy = &pulsar.KeySharedPolicy{
			Mode: pulsar.KeySharedPolicyModeAutoSplit,
		}
	}
	if o.FromEarliest {
		opts.SubscriptionInitialPosition = pulsar.SubscriptionPositionEarliest
	}
	consumer, err := client.Subscribe(opts)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("pulsar: subscribe %s as %s: %w", o.Topic, o.Subscription, err)
	}
	return &Consumer{client: client, consumer: consumer, topic: o.Topic}, nil
}

// Start receives messages until ctx is cancelled, handing each to handler in
// arrival order. A blocked handler shows up as broker-side backlog, not memory.
func (c *Consumer) Start(ctx context.Context, handler broker.Handler) error {
	for {
		msg, err := c.consumer.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Receive failures are transient — broker lookup, connection — and the
			// client reconnects on its own. Pause briefly so a down broker does not
			// spin here.
			logger.L.Warn("pulsar receive failed", "topic", c.topic, "err", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		id := msg.ID()
		job := broker.Job{
			Topic:     msg.Topic(),
			Partition: -1,
			Msgs: []broker.Message{{
				Topic:       msg.Topic(),
				Key:         msg.Key(),
				Value:       msg.Payload(),
				Headers:     msg.Properties(),
				PublishTime: msg.PublishTime(),
				ID:          id,
			}},
			// Acking after the transaction committed is what makes a crash between
			// commit and ack a replay rather than a loss.
			Commit: func() error { return c.consumer.AckID(id) },
		}
		if err := handler(ctx, job); err != nil {
			return err
		}
	}
}

func (c *Consumer) Close() error {
	c.consumer.Close()
	c.client.Close()
	return nil
}

// Producer publishes with broker-acknowledged sends, batched lightly so a burst
// of status events becomes a few requests rather than hundreds.
type Producer struct {
	client   pulsar.Client
	producer pulsar.Producer
}

func NewProducer(url string) (*Producer, error) {
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:                     url,
		ConnectionTimeout:       10 * time.Second,
		OperationTimeout:        10 * time.Second,
		KeepAliveInterval:       30 * time.Second,
		MaxConnectionsPerBroker: 4,
	})
	if err != nil {
		return nil, fmt.Errorf("pulsar: client: %w", err)
	}
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		SendTimeout:             5 * time.Second,
		MaxPendingMessages:      1000,
		BatchingMaxPublishDelay: time.Millisecond,
		BatchingMaxMessages:     100,
		// Block instead of erroring when the pending queue fills: the caller is a
		// database transaction that has already committed, so waiting is better
		// than dropping a status event the client is waiting for.
		DisableBlockIfQueueFull: false,
	})
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("pulsar: producer: %w", err)
	}
	return &Producer{client: client, producer: producer}, nil
}

// Produce sends every message once and returns the first send error. The caller
// logs and counts it rather than retrying: the database row already records what
// happened, so a lost status message is recoverable by reading Postgres.
func (p *Producer) Produce(ctx context.Context, msgs []broker.Message) error {
	var firstErr error
	for _, m := range msgs {
		_, err := p.producer.Send(ctx, &pulsar.ProducerMessage{
			Key:        m.Key,
			Payload:    m.Value,
			Properties: m.Headers,
		})
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *Producer) Close() error {
	p.producer.Close()
	p.client.Close()
	return nil
}
