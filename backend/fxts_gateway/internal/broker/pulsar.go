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
