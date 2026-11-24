package pulsar

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	"fxts_trading/internal/broker"
)

// producerGone is the whole recovery decision, so it is worth pinning: the
// client closes a producer it cannot recover (topic gone, already closed) and
// reports nothing else that way. Rebuilding on a retryable error would throw
// away the client's own reconnect and its pending queue.
func TestProducerGoneOnlyMatchesClosedProducers(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"closed producer", pulsar.ErrProducerClosed, true},
		{"topic gone", errors.Join(pulsar.ErrTopicNotfound, errors.New("TopicNotFound: Topic not found")), true},
		// Our own wrapping is what the caller sees, so Is has to see through it.
		{"wrapped by produce", fmt.Errorf("pulsar: produce fx.trades: %w", pulsar.ErrProducerClosed), true},
		{"fenced, client retries", fmt.Errorf("pulsar: produce fx.trades: %w",
			errors.New("server error: ServiceNotReady: TopicFencedException: Topic is temporarily unavailable")), false},
		{"send timeout", context.DeadlineExceeded, false},
		{"no topic configured", errors.New("pulsar: message carries no topic"), false},
	}
	for _, c := range cases {
		if got := producerGone(c.err); got != c.want {
			t.Errorf("%s: producerGone(%v) = %v, want %v", c.name, c.err, got, c.want)
		}
	}
}

// testTopic names a topic this test owns. It is a fresh name rather than a
// deployment topic so the run cannot disturb anyone's cursors, and it needs
// auto-creation to be allowed in the namespace it lands in.
func testTopic(kind string) string {
	return "persistent://public/default/fxts-itest-" + kind
}

// A message's topic is what decides where it goes. Before producers were keyed
// by topic the client rejected every producer it built — `fx.trades` and the
// dead-letter topics were unreachable — so this covers both of them in one pass.
func TestProduceHonoursEachMessagesTopic(t *testing.T) {
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a real Pulsar")
	}
	url := os.Getenv("PULSAR_URL")
	if url == "" {
		t.Skip("set PULSAR_URL as well, e.g. pulsar://localhost:6650")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	mainTopic, dlqTopic := testTopic("main"), testTopic("dlq")
	p, err := NewProducer(url)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer p.Close()

	if err := p.Produce(ctx, []broker.Message{
		{Topic: mainTopic, Key: "acct-1", Value: []byte("order-1"), Headers: map[string]string{"kind": "trade"}},
		{Topic: dlqTopic, Key: "acct-1", Value: []byte("poison"), Headers: map[string]string{"error_code": "VALIDATION"}},
	}); err != nil {
		t.Fatalf("produce: %v", err)
	}

	got := map[string]string{}
	for _, topic := range []string{mainTopic, dlqTopic} {
		c, err := NewConsumer(ConsumerOptions{
			URL: url, Topic: topic, Subscription: "fxts-itest-" + t.Name(),
			FromEarliest: true,
			ReceiverSize: 10,
		})
		if err != nil {
			t.Fatalf("subscribe %s: %v", topic, err)
		}
		msg, err := c.consumer.Receive(ctx)
		c.Close()
		if err != nil {
			t.Fatalf("receive from %s: %v", topic, err)
		}
		got[topic] = string(msg.Payload())
	}

	if got[mainTopic] != "order-1" {
		t.Errorf("%s carried %q, want order-1", mainTopic, got[mainTopic])
	}
	if got[dlqTopic] != "poison" {
		t.Errorf("%s carried %q, want poison", dlqTopic, got[dlqTopic])
	}
}
