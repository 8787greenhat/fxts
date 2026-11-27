package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pulsarlog "github.com/apache/pulsar-client-go/pulsar/log"

	"fxts_gateway/internal/logger"
)

// pulsarProduceTimeout bounds one synchronous Send. It is shorter than the client's
// own operation timeout on purpose: a request must not sit on a broker that stopped
// answering while the HTTP handler waits.
const pulsarProduceTimeout = 5 * time.Second

// pulsar is the Pulsar producer. Producers are safe for concurrent use and batch on
// their own, so one per topic is kept for the life of the process instead of making
// a new one per command.
type pulsarProducer struct {
	client pulsar.Client

	mu        sync.Mutex
	producers map[string]pulsar.Producer
}

// clientOptions matches fxts_trading's client: the same timeouts, and the same slog
// adapter, so the Pulsar client's connection lines are in the format and at the
// level this process already controls.
func pulsarClientOptions(url string) pulsar.ClientOptions {
	return pulsar.ClientOptions{
		URL:                     url,
		Logger:                  pulsarlog.NewLoggerWithSlog(logger.L),
		ConnectionTimeout:       10 * time.Second,
		OperationTimeout:        10 * time.Second,
		KeepAliveInterval:       30 * time.Second,
		MaxConnectionsPerBroker: 4,
	}
}

func newPulsar(url string) (Producer, error) {
	client, err := pulsar.NewClient(pulsarClientOptions(url))
	if err != nil {
		return nil, fmt.Errorf("broker: pulsar client: %w", err)
	}
	return &pulsarProducer{client: client, producers: map[string]pulsar.Producer{}}, nil
}

// producerOptions matches fxts_trading's producer: the same batching and queue
// settings, and no producer name — a fixed name would make the broker refuse the
// second gateway instance, and a restart of the first.
func producerOptions(topic string) pulsar.ProducerOptions {
	return pulsar.ProducerOptions{
		Topic:                   topic,
		SendTimeout:             pulsarProduceTimeout,
		MaxPendingMessages:      1000,
		BatchingMaxPublishDelay: time.Millisecond,
		BatchingMaxMessages:     100,
		// Block rather than error when the queue fills: the caller is an HTTP
		// request that has not answered yet, and waiting is better than losing a
		// command the client is waiting on.
		DisableBlockIfQueueFull: false,
	}
}

// producer returns the cached producer for a topic, creating it on first use.
// Creating it is also the only way to learn a topic is missing — see TopicExists.
func (p *pulsarProducer) producer(topic string) (pulsar.Producer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pr, ok := p.producers[topic]; ok {
		return pr, nil
	}
	pr, err := p.client.CreateProducer(producerOptions(topic))
	if err != nil {
		return nil, err
	}
	p.producers[topic] = pr
	return pr, nil
}

func (p *pulsarProducer) Publish(ctx context.Context, topic string, msg Message) error {
	pr, err := p.producer(topic)
	if err != nil {
		return fmt.Errorf("broker: pulsar producer for %s: %w", topic, err)
	}

	if _, err := pr.Send(ctx, &pulsar.ProducerMessage{
		Key:        string(msg.Key),
		Payload:    msg.Value,
		Properties: msg.Headers,
	}); err != nil {
		if producerGone(err) {
			p.forget(topic)
		}
		return fmt.Errorf("broker: publish to %s: %w", topic, err)
	}
	return nil
}

// producerGone reports the errors that mean there is no producer left to keep
// using: the client closed it because the topic was not found, or it is closed.
// Anything else — fencing, connection loss, a full queue — the client works
// through without us replacing the producer. Same rule fxts_trading follows.
func producerGone(err error) bool {
	return errors.Is(err, pulsar.ErrTopicNotfound) || errors.Is(err, pulsar.ErrProducerClosed)
}

// forget drops a producer the client has already closed, so the next publish
// creates a fresh one instead of failing forever on a cached handle.
func (p *pulsarProducer) forget(topic string) {
	p.mu.Lock()
	delete(p.producers, topic)
	p.mu.Unlock()
}

// TopicExists has no direct question to ask: the Go client exposes no TopicExists.
// Opening a producer is the probe, and a broker that auto-creates on first publish
// answers "exists" for anything — which is why this deployment turns auto-creation
// off, as it does on Redpanda. docs/adr/0003.
func (p *pulsarProducer) TopicExists(ctx context.Context, topic string) (bool, error) {
	p.mu.Lock()
	_, cached := p.producers[topic]
	p.mu.Unlock()
	if cached {
		return true, nil
	}

	pr, err := p.client.CreateProducer(producerOptions(topic))
	if err == nil {
		pr.Close()
		return true, nil
	}
	if errors.Is(err, pulsar.ErrTopicNotfound) {
		return false, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	return false, fmt.Errorf("broker: pulsar probe for %s: %w", topic, err)
}

func (p *pulsarProducer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	for topic, pr := range p.producers {
		pr.Close()
		delete(p.producers, topic)
	}
	p.client.Close()
	return nil
}

// pulsarReceiverSize is the transport-side bound: Pulsar stops dispatching to
// this consumer while the handler is busy, so a backlog stays on the broker
// instead of becoming memory here.
const pulsarReceiverSize = 1000

// pulsarConsumer is one subscription on one topic, named after this instance so
// it receives every message rather than a share of them (docs/adr/0007). The Go
// client has no broadcast subscription, which is why "every instance sees
// everything" is a subscription name rather than a subscription type.
type pulsarConsumer struct {
	client   pulsar.Client
	consumer pulsar.Consumer
	topic    string
}

func newPulsarConsumer(o ConsumerOptions) (Consumer, error) {
	if o.PulsarURL == "" {
		return nil, errors.New("broker: a pulsar consumer needs PULSAR_URL")
	}
	client, err := pulsar.NewClient(pulsarClientOptions(o.PulsarURL))
	if err != nil {
		return nil, fmt.Errorf("broker: pulsar client: %w", err)
	}

	opts := pulsar.ConsumerOptions{
		Topic:            o.Topic,
		SubscriptionName: o.Group,
		// Shared rather than Exclusive: two processes that were deployed with the
		// same INSTANCE_ID share a subscription name, and an exclusive one would
		// make the second fail to start rather than split the topic between them.
		Type:                pulsar.Shared,
		ReceiverQueueSize:   pulsarReceiverSize,
		NackRedeliveryDelay: 10 * time.Second,
		// The tail, as on Kafka: a live stream promises what happens from the
		// moment it opens, not the topic's history (docs/adr/0008).
		SubscriptionInitialPosition: pulsar.SubscriptionPositionLatest,
	}

	consumer, err := client.Subscribe(opts)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("broker: pulsar subscribe %s as %s: %w", o.Topic, o.Group, err)
	}
	return &pulsarConsumer{client: client, consumer: consumer, topic: o.Topic}, nil
}

// Start receives until ctx is cancelled, one Job per message.
//
// A Receive failure is transient — a broker lookup, a connection — and the client
// reconnects on its own, so this pauses rather than returning: a broker that is
// briefly gone must not end a stream that has connections waiting on it.
func (c *pulsarConsumer) Start(ctx context.Context, handler Handler) error {
	for {
		msg, err := c.consumer.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			logger.L.Warn("broker: pulsar receive failed", "topic", c.topic, "error", err.Error())
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}

		id := msg.ID()
		job := Job{
			Topic:     c.topic,
			Partition: -1,
			Msgs: []Inbound{{
				Topic:       c.topic,
				Key:         msg.Key(),
				Value:       msg.Payload(),
				Headers:     msg.Properties(),
				PublishTime: msg.PublishTime(),
			}},
			Commit: func() error { return c.consumer.AckID(id) },
		}
		if err := handler(ctx, job); err != nil {
			// Left unacked on purpose: the broker redelivers, and a message the
			// fan-out could not finish is worth seeing again.
			logger.L.Warn("broker: stream handler failed, message left unacked",
				"topic", c.topic, "error", err.Error())
		}
	}
}

func (c *pulsarConsumer) Close() error {
	c.consumer.Close()
	c.client.Close()
	return nil
}
