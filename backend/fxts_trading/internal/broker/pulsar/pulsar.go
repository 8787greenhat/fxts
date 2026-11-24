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
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pulsarlog "github.com/apache/pulsar-client-go/pulsar/log"

	"fxts_trading/internal/broker"
	"fxts_trading/internal/logger"
)

// clientOptions is what every Pulsar client in this process uses. The Logger
// matters: without it the client writes through its own logrus logger, in a
// different format and at a level `LOG_LEVEL` does not control, which on a
// busy deploy means a second, unthrottled stream of connection lines.
func clientOptions(url string) pulsar.ClientOptions {
	return pulsar.ClientOptions{
		URL:                     url,
		Logger:                  pulsarlog.NewLoggerWithSlog(logger.L),
		ConnectionTimeout:       10 * time.Second,
		OperationTimeout:        10 * time.Second,
		KeepAliveInterval:       30 * time.Second,
		MaxConnectionsPerBroker: 4,
	}
}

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
	client, err := pulsar.NewClient(clientOptions(o.URL))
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
		// The client reports the partition topic (`…-partition-3`), while the
		// service keys its dead-letter names, metric labels and routing on the
		// topic it was configured with. Report that one; which partition a
		// message came from is the client's business under Shared and
		// Key_Shared subscriptions, so Partition stays -1.
		job := broker.Job{
			Topic:     c.topic,
			Partition: -1,
			Msgs: []broker.Message{{
				Topic:       c.topic,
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
//
// This client binds a producer to exactly one topic, and the service writes to
// several: `fx.trades` for answers and one `<topic>.dlq` per input topic. So a
// producer is created the first time a message names a topic and reused after
// that. Creating it here rather than at startup keeps a dead-letter topic nobody
// has needed yet from being a startup dependency; its failure is an ordinary
// produce failure, which the caller already reports and counts.
type Producer struct {
	client  pulsar.Client
	mu      sync.Mutex
	byTopic map[string]pulsar.Producer
}

func NewProducer(url string) (*Producer, error) {
	client, err := pulsar.NewClient(clientOptions(url))
	if err != nil {
		return nil, fmt.Errorf("pulsar: client: %w", err)
	}
	return &Producer{client: client, byTopic: map[string]pulsar.Producer{}}, nil
}

func producerOptions(topic string) pulsar.ProducerOptions {
	return pulsar.ProducerOptions{
		Topic:                   topic,
		SendTimeout:             5 * time.Second,
		MaxPendingMessages:      1000,
		BatchingMaxPublishDelay: time.Millisecond,
		BatchingMaxMessages:     100,
		// Block instead of erroring when the pending queue fills: the caller is a
		// database transaction that has already committed, so waiting is better
		// than dropping a status event the client is waiting for.
		DisableBlockIfQueueFull: false,
	}
}

// producerFor returns the producer bound to topic, creating it on first use.
//
// A producer the client closed on its own is dropped and rebuilt. When the
// broker reports the topic is gone, the client stops reconnecting and closes
// the producer (producer_partition.go:512-516), and every send after that
// returns ErrProducerClosed — so a cached producer would keep failing even
// once the topic exists again, and a topic that appears later could never be
// used. A transiently fenced topic is the opposite case: the client retries
// those itself, so nothing is dropped here.
func (p *Producer) producerFor(topic string) (pulsar.Producer, error) {
	if topic == "" {
		return nil, errors.New("pulsar: message carries no topic")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client == nil {
		return nil, errors.New("pulsar: producer closed")
	}
	if pr, ok := p.byTopic[topic]; ok {
		return pr, nil
	}
	pr, err := p.client.CreateProducer(producerOptions(topic))
	if err != nil {
		return nil, fmt.Errorf("pulsar: producer for %s: %w", topic, err)
	}
	p.byTopic[topic] = pr
	return pr, nil
}

// forget drops topic's cached producer so the next send creates a fresh one.
func (p *Producer) forget(topic string) {
	p.mu.Lock()
	delete(p.byTopic, topic)
	p.mu.Unlock()
}

// producerGone reports the errors that mean there is no producer left to keep
// using: the client closed it because the topic was not found, or it is closed.
// Anything else — fencing, connection loss, a full queue — the client works
// through without us replacing the producer.
func producerGone(err error) bool {
	return errors.Is(err, pulsar.ErrTopicNotfound) || errors.Is(err, pulsar.ErrProducerClosed)
}

// Produce sends every message once, on the topic the message names, and returns
// the first send error. The caller logs and counts it rather than retrying: the
// database row already records what happened, so a lost status message is
// recoverable by reading Postgres.
func (p *Producer) Produce(ctx context.Context, msgs []broker.Message) error {
	var firstErr error
	for _, m := range msgs {
		pr, err := p.producerFor(m.Topic)
		if err == nil {
			_, err = pr.Send(ctx, &pulsar.ProducerMessage{
				Key:        m.Key,
				Payload:    m.Value,
				Properties: m.Headers,
			})
			if err != nil && producerGone(err) {
				p.forget(m.Topic)
			}
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for topic, pr := range p.byTopic {
		pr.Close()
		delete(p.byTopic, topic)
	}
	p.client.Close()
	return nil
}
