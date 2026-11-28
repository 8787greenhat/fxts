package pulsar

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/require"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
)

// fakeID is a broker-assigned message id. Ids are compared by value, so each
// message gets a distinct one and a test can say which message an ack moved.
type fakeID struct{ ledger, entry int64 }

func (f fakeID) Serialize() []byte   { return []byte(fmt.Sprintf("%d:%d", f.ledger, f.entry)) }
func (f fakeID) LedgerID() int64     { return f.ledger }
func (f fakeID) EntryID() int64      { return f.entry }
func (f fakeID) BatchIdx() int32     { return 0 }
func (f fakeID) PartitionIdx() int32 { return -1 }
func (f fakeID) BatchSize() int32    { return 0 }
func (f fakeID) String() string      { return fmt.Sprintf("%d:%d:-1", f.ledger, f.entry) }

// fakeMessage is a delivered message. The client's Message interface also carries
// schema, replication and entry-metadata accessors, which this adapter never reads;
// they answer with nothing here rather than pretending to mean something.
type fakeMessage struct {
	id        pulsar.MessageID
	key       string
	payload   []byte
	props     map[string]string
	published time.Time
}

// partitionedTopic is what the client names a message read from a partitioned
// topic. A Job carries the name the service was configured with instead, because
// nothing above the transport reasons about partitions.
const partitionedTopic = "persistent://public/default/fx.trades-partition-3"

func (m fakeMessage) Topic() string                                   { return partitionedTopic }
func (m fakeMessage) ProducerName() string                            { return "trading-1" }
func (m fakeMessage) Properties() map[string]string                   { return m.props }
func (m fakeMessage) Payload() []byte                                 { return m.payload }
func (m fakeMessage) IsNullValue() bool                               { return false }
func (m fakeMessage) ID() pulsar.MessageID                            { return m.id }
func (m fakeMessage) PublishTime() time.Time                          { return m.published }
func (m fakeMessage) EventTime() time.Time                            { return time.Time{} }
func (m fakeMessage) Key() string                                     { return m.key }
func (m fakeMessage) OrderingKey() string                             { return "" }
func (m fakeMessage) RedeliveryCount() uint32                         { return 0 }
func (m fakeMessage) IsReplicated() bool                              { return false }
func (m fakeMessage) GetReplicatedFrom() string                       { return "" }
func (m fakeMessage) GetSchemaValue(_ any) error                      { return nil }
func (m fakeMessage) SchemaVersion() []byte                           { return nil }
func (m fakeMessage) GetEncryptionContext() *pulsar.EncryptionContext { return nil }
func (m fakeMessage) Index() *uint64                                  { return nil }
func (m fakeMessage) BrokerPublishTime() *time.Time                   { return nil }

// fakeConsumer hands the receive loop a fixed set of messages and then blocks the
// way a real consumer with nothing to deliver does. Acked and nacked ids are
// recorded because the acknowledgment rule is the whole contract of this adapter:
// nothing is acknowledged until the handler has finished.
type fakeConsumer struct {
	mu      sync.Mutex
	pending []pulsar.Message
	// failOnce stands in for a transient Receive failure — a broker lookup or a
	// connection the client is reconnecting — and is cleared when used.
	failOnce error
	acked    []pulsar.MessageID
	nacked   []pulsar.Message
	closes   int
	closed   bool
	// blocked is closed by Close so a Receive waiting for a message wakes up, which
	// is what a real consumer does when it is closed underneath it.
	blocked chan struct{}
}

func newFakeConsumer(err error, msgs ...pulsar.Message) *fakeConsumer {
	return &fakeConsumer{pending: msgs, failOnce: err, blocked: make(chan struct{})}
}

func (f *fakeConsumer) Receive(ctx context.Context) (pulsar.Message, error) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil, errors.New("pulsar: consumer closed")
	}
	if f.failOnce != nil {
		err := f.failOnce
		f.failOnce = nil
		f.mu.Unlock()
		return nil, err
	}
	if len(f.pending) > 0 {
		msg := f.pending[0]
		f.pending = f.pending[1:]
		f.mu.Unlock()
		return msg, nil
	}
	f.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-f.blocked:
		return nil, errors.New("pulsar: consumer closed")
	}
}

func (f *fakeConsumer) AckID(id pulsar.MessageID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acked = append(f.acked, id)
	return nil
}

func (f *fakeConsumer) Nack(msg pulsar.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nacked = append(f.nacked, msg)
}

func (f *fakeConsumer) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	if !f.closed {
		f.closed = true
		close(f.blocked)
	}
}

func (f *fakeConsumer) ackedIDs() []pulsar.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pulsar.MessageID(nil), f.acked...)
}

func (f *fakeConsumer) nackedMessages() []pulsar.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pulsar.Message(nil), f.nacked...)
}

// testConsumer wires a Consumer to a fake consumer. It is built by hand rather than
// through NewConsumer because subscribing needs a broker, and every decision worth
// pinning here — what a Job carries, and when anything is acknowledged — happens in
// the loop, not in the subscribe.
func testConsumer(t *testing.T, handle consumerHandle) *Consumer {
	t.Helper()
	name, err := ParseTopic("fx.trades")
	require.NoError(t, err)

	return &Consumer{
		consumer:     handle,
		admin:        newAdmin(plainTopicAdmin(t, `{"subscriptions":{"fxts-common-trades":{"msgBacklog":0}}}`).URL),
		topic:        "fx.trades",
		name:         name,
		subscription: "fxts-common-trades",
		lagInterval:  time.Hour,
		lag:          make(map[string]int64),
	}
}

// runStart starts the loop and returns the jobs it delivered and a function that
// stops it and reports what Start returned.
func runStart(t *testing.T, c *Consumer) (jobs chan broker.Job, stop func() error) {
	t.Helper()
	jobs = make(chan broker.Job, 8)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- c.Start(ctx, func(_ context.Context, job broker.Job) error {
			jobs <- job
			return nil
		})
	}()

	return jobs, func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("Start did not return after its context was cancelled")
		}
		return nil // t.Fatal ends the test's goroutine; this is only for the compiler
	}
}

// A delivered message becomes one Job carrying the name the service was
// configured with rather than the client's partition name, and it is acknowledged
// only when Commit is called — which the engine calls after the closes that message
// produced were published.
func TestOneJobPerMessageIsAcknowledgedOnlyByCommit(t *testing.T) {
	first := fakeMessage{id: fakeID{1, 0}, key: "019e0000-0000-7000-8000-000000000001",
		payload: []byte(`{"quotes":[{"symbol":"EURUSD","bid":1.0864,"ask":1.0866,"timestamp":1700000000000000000}]}`)}
	second := fakeMessage{id: fakeID{1, 1}, key: "019e0000-0000-7000-8000-000000000002",
		payload: []byte(`{"quotes":[{"symbol":"USDJPY","bid":149.99,"ask":150.01,"timestamp":1700000000000000000}]}`)}
	handle := newFakeConsumer(nil, first, second)
	c := testConsumer(t, handle)
	jobs, stop := runStart(t, c)

	job := <-jobs
	require.Equal(t, "fx.trades", job.Topic, "the configured name, not fx.trades-partition-3")
	require.Equal(t, int32(-1), job.Partition,
		"a Shared or Key_Shared subscription decides where a key routes, and the service does not reason about it")
	require.Equal(t, []broker.Message{message("fx.trades", first)}, job.Msgs)

	<-jobs
	require.Empty(t, handle.ackedIDs(),
		"a message the handler finished with is still unacknowledged: a crash between the decision and the commit has to be a redelivery")

	require.NoError(t, job.Commit())
	require.Equal(t, []pulsar.MessageID{fakeID{1, 0}}, handle.ackedIDs(),
		"Commit acknowledges the message it came from, and only that one")

	require.ErrorIs(t, stop(), context.Canceled)
}

// A handler that could not finish leaves the message unacknowledged and asks the
// broker to send it again — the Pulsar shape of leaving Kafka's offsets uncommitted,
// which is how a publish failure re-runs the same decision.
func TestAHandlerThatFailedNacksItsMessage(t *testing.T) {
	msg := fakeMessage{id: fakeID{7, 3}, payload: []byte(`{"quotes":[]}`)}
	handle := newFakeConsumer(nil, msg)
	c := testConsumer(t, handle)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- c.Start(ctx, func(context.Context, broker.Job) error {
			return errors.New("shutting down, closes not published")
		})
	}()

	require.Eventually(t, func() bool { return len(handle.nackedMessages()) == 1 },
		time.Second, 10*time.Millisecond)
	require.Empty(t, handle.ackedIDs(), "an uncommitted decision is not acknowledged")

	cancel()
	require.ErrorIs(t, <-done, context.Canceled,
		"the loop keeps receiving after a failed handler; the next message is work to do")
}

// A Receive that fails is a broker the client is reconnecting to, not a consumer
// that stopped. Whatever it could not deliver during the gap is reconciled now,
// because a balance the process never heard about is a book that is wrong until
// SYNC_INTERVAL says otherwise.
func TestATransientReceiveFailureReconcilesAndKeepsReceiving(t *testing.T) {
	handle := newFakeConsumer(errors.New("pulsar: lookup 127.0.0.1:8080: connection refused"),
		fakeMessage{id: fakeID{2, 0}, payload: []byte(`{"quotes":[]}`)})

	reconciles := 0
	c := testConsumer(t, handle)
	c.onDisconnected = func() { reconciles++ }
	jobs, stop := runStart(t, c)

	select {
	case job := <-jobs:
		require.Len(t, job.Msgs, 1, "the loop is still delivering after the failure")
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not deliver the message after a failed receive")
	}
	require.Equal(t, 1, reconciles, "one gap in what this instance heard is one reconcile")

	require.ErrorIs(t, stop(), context.Canceled)
}

// Closing is a shutdown, not a broker failure: the loop ends without asking for a
// reconcile, and the consumer is closed exactly once.
func TestCloseEndsTheLoopWithoutReconciling(t *testing.T) {
	handle := newFakeConsumer(nil)
	reconciles := 0
	c := testConsumer(t, handle)
	c.onDisconnected = func() { reconciles++ }

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- c.Start(ctx, func(context.Context, broker.Job) error { return nil })
	}()

	require.NoError(t, c.Close())
	require.NoError(t, <-done)
	require.Zero(t, reconciles, "a shutdown is not a gap in what the instance heard")
	require.Equal(t, 1, handle.closes)

	// Close is safe to call again: main.go defers it and an errgroup may already
	// have ended the loop. The handle is closed once, which is what makes the
	// second call a no-op rather than a second close of a connection the broker has
	// already been told about.
	require.NoError(t, c.Close())
	require.Equal(t, 1, handle.closes)
}

// The two subscriptions differ in two settings. Quotes need one cursor over the
// whole topic from its start, so a process starts with prices rather than a book
// full of Unpriced accounts. Events need Key_Shared so one account's deltas arrive
// in the order trading wrote them, and Latest because a replay of close deltas would
// credit a balance the snapshot already contains.
func TestQuoteAndTradeSubscriptionsDifferOnlyInRoutingAndStart(t *testing.T) {
	quotes := consumerOptions(ConsumerOptions{
		Topic: "fx.quotes", Subscription: "fxts-common-quotes-a", FromEarliest: true,
	})
	require.Equal(t, pulsar.Shared, quotes.Type,
		"one cursor, whole topic: the Go client has no Broadcast type, so broadcast is a subscription name nobody else uses")
	require.Equal(t, pulsar.SubscriptionPositionEarliest, quotes.SubscriptionInitialPosition)
	require.Nil(t, quotes.KeySharedPolicy, "quotes are not routed by key")
	require.Equal(t, defaultReceiverSize, quotes.ReceiverQueueSize, "an unnamed bound is the client's own default")

	trades := consumerOptions(ConsumerOptions{
		Topic: "fx.trades", Subscription: "fxts-common-trades", KeyShared: true, ReceiverSize: 256,
	})
	require.Equal(t, pulsar.KeyShared, trades.Type)
	require.NotNil(t, trades.KeySharedPolicy)
	require.Equal(t, pulsar.KeySharedPolicyModeAutoSplit, trades.KeySharedPolicy.Mode,
		"one key's messages stay in publish order on one consumer")
	require.Equal(t, pulsar.SubscriptionPositionLatest, trades.SubscriptionInitialPosition)
	require.Equal(t, 256, trades.ReceiverQueueSize,
		"the bound is the engine's queue bound, so backpressure lands on the broker")

	for _, opts := range []pulsar.ConsumerOptions{quotes, trades} {
		require.Equal(t, nackRedeliveryDelay, opts.NackRedeliveryDelay)
		require.True(t, opts.AckWithResponse,
			"an ack the broker refused has to reach Job.Commit rather than be swallowed")
	}
}

// Without the admin URL there is no Pulsar number for the consumer lag metric, and a
// stalled fx.trades consumer is the quiet failure that metric exists to catch. A
// missing one is refused before any connection is made.
func TestNewConsumerRefusesWhatItCannotReport(t *testing.T) {
	_, err := NewConsumer(ConsumerOptions{URL: "pulsar://127.0.0.1:6650", Topic: "fx.trades", Subscription: "g"})
	require.ErrorContains(t, err, "admin URL is required")
	require.ErrorContains(t, err, "fx.trades")

	_, err = NewConsumer(ConsumerOptions{
		URL: "pulsar://127.0.0.1:6650", AdminURL: "http://127.0.0.1:8082", Topic: "", Subscription: "g",
	})
	require.ErrorContains(t, err, "topic name is empty")
}

// Subscribing to a name nobody created is the other way the process could make a
// topic: Pulsar answers a subscribe to a missing topic by creating it, with the
// namespace's policy deciding its type. The refusal is before any connection, so a
// misconfiguration is reported as itself rather than as a broker error.
func TestNewConsumerRefusesATopicItDidNotVerify(t *testing.T) {
	_, err := NewConsumer(ConsumerOptions{
		URL:          "pulsar://127.0.0.1:6650",
		AdminURL:     "http://127.0.0.1:8082",
		Topic:        "fx.trades",
		Verified:     broker.NewTopics("fx.orders"),
		Subscription: "fxts-common-trades",
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)
	require.ErrorContains(t, err, "persistent://public/default/fx.trades")
}

// The wire's metadata is what the engine reasons with: the key is the account an
// event belongs to when the payload omits it, and the publish time is what staleness
// is measured against.
func TestMessageKeepsTheWireMetadata(t *testing.T) {
	published := time.Unix(1700000000, 0)
	msg := fakeMessage{
		id:        fakeID{9, 4},
		key:       "019e0000-0000-7000-8000-00000000c0ff",
		payload:   []byte(`{"kind":"MARK","account_id":"019e0000-0000-7000-8000-00000000c0ff"}`),
		props:     map[string]string{"schema": "event-v1", "producer": "trading-1"},
		published: published,
	}

	out := message("fx.trades", msg)
	require.Equal(t, "fx.trades", out.Topic)
	require.Equal(t, msg.key, out.Key)
	require.Equal(t, msg.payload, out.Value)
	require.Equal(t, msg.props, out.Headers)
	require.Equal(t, published, out.PublishTime)
	require.Equal(t, fakeID{9, 4}, out.ID)
}

func TestLagStartsEmpty(t *testing.T) {
	c := testConsumer(t, newFakeConsumer(nil))
	require.Empty(t, c.Lag(), "a consumer that has not been polled has no number, which is not zero lag")

	// The map handed back is a copy: the metrics scrape reads it while the poller
	// writes it.
	observed := c.Lag()
	observed["fx.trades"] = 99
	require.Empty(t, c.Lag())
}

// The backlog the admin API reports under the configured topic name is what
// the consumer lag metric means on Pulsar.
func TestLagIsTheSubscriptionsBacklog(t *testing.T) {
	c := testConsumer(t, newFakeConsumer(nil))
	c.admin = newAdmin(plainTopicAdmin(t, `{"subscriptions":{"fxts-common-trades":{"msgBacklog":12}}}`).URL)

	c.observeLag(context.Background())
	require.Equal(t, map[string]int64{"fx.trades": 12}, c.Lag())
}

// A broker that cannot answer the stats call is not a consumer that caught up: the
// last number is kept rather than replaced by zero.
func TestAPollThatCannotAnswerKeepsTheLastNumber(t *testing.T) {
	answers := 0
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		answers++
		if answers <= 2 {
			// A backlog read is two requests: the partition count, then the stats.
			if strings.HasSuffix(r.URL.Path, "/partitions") {
				_, _ = w.Write([]byte(`{"partitions":0,"deleted":false}`))
				return
			}
			_, _ = w.Write([]byte(`{"subscriptions":{"fxts-common-trades":{"msgBacklog":4}}}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("Topic monitoring is not enabled"))
	}))
	defer srv.Close()

	c := testConsumer(t, newFakeConsumer(nil))
	c.admin = newAdmin(srv.URL)

	c.observeLag(context.Background())
	require.Equal(t, map[string]int64{"fx.trades": 4}, c.Lag())

	c.observeLag(context.Background())
	require.Equal(t, map[string]int64{"fx.trades": 4}, c.Lag(),
		"a stats call that failed is not evidence that the backlog went to zero")
}

// producerGone is the whole recovery decision, so it is worth pinning: the client
// closes a producer it cannot recover (topic gone, already closed) and reports
// nothing else that way. Rebuilding on a retryable error would throw away the
// client's own reconnect and its pending queue.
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
		{"queue full, caller retries the pass", errors.New("pulsar: send queue is full"), false},
		{"no topic configured", errors.New("pulsar: message carries no topic"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, producerGone(tc.err))
		})
	}
}

// fakeProducer records what was sent and answers Send with a fixed error. It stands
// in for the client's producer, which needs a broker to create.
type fakeProducer struct {
	mu     sync.Mutex
	sent   []*pulsar.ProducerMessage
	err    error
	closes int
}

func (f *fakeProducer) Send(_ context.Context, msg *pulsar.ProducerMessage) (pulsar.MessageID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	f.sent = append(f.sent, msg)
	return fakeID{ledger: int64(len(f.sent))}, nil
}

func (f *fakeProducer) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
}

func (f *fakeProducer) sentMessages() []*pulsar.ProducerMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*pulsar.ProducerMessage(nil), f.sent...)
}

// producerFactory counts the producers created per topic and hands out the fake
// producers, which is how "one producer per topic, and only the ones the client gave
// up on are rebuilt" becomes a checkable claim.
type producerFactory struct {
	mu      sync.Mutex
	created map[string]int
	byTopic map[string]*fakeProducer
	err     error
}

func newProducerFactory(byTopicErr map[string]error) *producerFactory {
	f := &producerFactory{created: map[string]int{}, byTopic: map[string]*fakeProducer{}}
	for topic, err := range byTopicErr {
		f.byTopic[topic] = &fakeProducer{err: err}
	}
	return f
}

func (f *producerFactory) create(o pulsar.ProducerOptions) (producerHandle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	f.created[o.Topic]++
	pr, ok := f.byTopic[o.Topic]
	if !ok {
		pr = &fakeProducer{}
		f.byTopic[o.Topic] = pr
	}
	return pr, nil
}

func (f *producerFactory) counts() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int, len(f.created))
	for topic, n := range f.created {
		out[topic] = n
	}
	return out
}

func (f *producerFactory) producer(topic string) *fakeProducer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.byTopic[topic]
}

// testProducer builds a Producer that creates fakes instead of contacting a broker.
// The topics it verifies are the ones these tests send to.
func testProducer(factory *producerFactory) *Producer {
	return &Producer{
		verified: broker.NewTopics("fx.orders", "fx.quotes"),
		create:   factory.create,
		byTopic:  map[string]producerHandle{},
	}
}

// closeOn is a one-message burst. Every producer test needs a message that names a
// topic, and what the payload says is irrelevant to what the transport does with it.
func closeOn(topic string) []broker.Message {
	return []broker.Message{{Topic: topic, Value: []byte(`{"kind":"FORCE_CLOSE"}`)}}
}

// One producer per topic is the client's own rule — a producer is bound to exactly
// one topic, while broker.Message carries its own — and creating it on first use
// keeps a topic nobody has needed yet from being a startup dependency.
func TestProducerKeepsOneProducerPerTopic(t *testing.T) {
	factory := newProducerFactory(nil)
	p := testProducer(factory)

	require.NoError(t, p.Produce(context.Background(), []broker.Message{
		{Topic: "fx.orders", Key: "019e0000-0000-7000-8000-00000000c0ff", Value: []byte(`{"kind":"FORCE_CLOSE"}`),
			Headers: map[string]string{"schema": "order-command-v1"}},
		{Topic: "fx.orders", Key: "019e0000-0000-7000-8000-0000000000a7", Value: []byte(`{"kind":"FORCE_CLOSE"}`)},
		{Topic: "fx.quotes", Key: "EURUSD", Value: []byte(`{"quotes":[]}`)},
	}))

	require.Equal(t, map[string]int{"fx.orders": 1, "fx.quotes": 1}, factory.counts(),
		"the second close of the same burst reuses the producer")

	sent := factory.producer("fx.orders").sentMessages()
	require.Len(t, sent, 2)
	require.Equal(t, "019e0000-0000-7000-8000-00000000c0ff", sent[0].Key,
		"the key is what routes the command to the partition trading reads in order")
	require.Equal(t, map[string]string{"schema": "order-command-v1"}, sent[0].Properties)
	require.Equal(t, []byte(`{"kind":"FORCE_CLOSE"}`), sent[0].Payload)
}

// A broker creates a topic the moment a producer asks for one nobody created, and
// pulsar-client-go offers no way to decline the offer, so the refusal has to be
// here: a topic outside the set the gate verified never reaches the broker.
func TestProducerRefusesATopicItDidNotVerify(t *testing.T) {
	factory := newProducerFactory(nil)
	p := testProducer(factory)

	err := p.Produce(context.Background(), []broker.Message{
		{Topic: "fx.orders", Value: []byte("close")},
		{Topic: "fx.unknown", Value: []byte("close")},
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)
	require.ErrorContains(t, err, "fx.unknown")
	require.Nil(t, factory.producer("fx.unknown"),
		"no producer was created for it, so the broker was never offered a topic to make")
	require.Empty(t, factory.counts(),
		"the whole burst is refused rather than the unverified message inside it: the other "+
			"message is the same account's close, and sending it now means sending it again "+
			"when the unacked records are re-decided")
}

// Building a producer without the gate's set is a wiring mistake, and it is
// reported at construction rather than as a producer that refuses everything it is
// later asked to send.
func TestNewProducerNeedsTheVerifiedTopics(t *testing.T) {
	_, err := NewProducer("pulsar://127.0.0.1:6650", nil)
	require.ErrorContains(t, err, "needs the topics Gate verified")
}

// A burst stops out an account by closing every position in it. A send that stopped
// at the first error would close half an account, so every message is still sent and
// the caller learns about the failure once.
func TestProduceSendsEveryMessageAfterAFailure(t *testing.T) {
	factory := newProducerFactory(map[string]error{
		"fx.orders": errors.New("pulsar: send queue is full"),
	})
	p := testProducer(factory)

	err := p.Produce(context.Background(), []broker.Message{
		{Topic: "fx.orders", Value: []byte("first")},
		{Topic: "fx.quotes", Value: []byte("quote batch")},
	})
	require.ErrorContains(t, err, "queue is full")
	require.Empty(t, factory.producer("fx.orders").sentMessages())
	require.Len(t, factory.producer("fx.quotes").sentMessages(), 1,
		"the rest of the burst is sent regardless of the earlier failure")
}

// A topic that appears later can be used: a producer the client closed because the
// broker reported the topic gone is dropped, so the next send reaches a fresh one.
// A momentarily fenced topic is the opposite case — the client works through it, and
// replacing the producer would discard its reconnect and its queued sends.
func TestProducerRebuildsOnlyTheProducerTheClientGaveUpOn(t *testing.T) {
	gone := newProducerFactory(map[string]error{
		"fx.orders": fmt.Errorf("pulsar: produce fx.orders: %w", pulsar.ErrProducerClosed),
	})
	p := testProducer(gone)

	require.Error(t, p.Produce(context.Background(), closeOn("fx.orders")))
	require.Equal(t, map[string]int{"fx.orders": 1}, gone.counts())

	require.Error(t, p.Produce(context.Background(), closeOn("fx.orders")))
	require.Equal(t, map[string]int{"fx.orders": 2}, gone.counts(),
		"the closed producer is not kept: it would fail forever after the topic came back")

	fenced := newProducerFactory(map[string]error{
		"fx.orders": fmt.Errorf("pulsar: produce fx.orders: %w",
			errors.New("server error: ServiceNotReady: TopicFencedException")),
	})
	p = testProducer(fenced)

	require.Error(t, p.Produce(context.Background(), closeOn("fx.orders")))
	require.Error(t, p.Produce(context.Background(), closeOn("fx.orders")))
	require.Equal(t, map[string]int{"fx.orders": 1}, fenced.counts(),
		"a fenced topic is the client's problem, not a reason to rebuild")
}

// A message with no topic is a bug above the transport: the seam says which topic a
// message belongs to, and guessing one would send a close somewhere nobody reads.
func TestProduceRefusesAMessageWithNoTopic(t *testing.T) {
	factory := newProducerFactory(nil)
	p := testProducer(factory)

	require.ErrorContains(t, p.Produce(context.Background(), []broker.Message{{Value: []byte("close")}}),
		"message carries no topic")
	require.Empty(t, factory.counts(), "nothing was created for a message that named no topic")
}

// A producer created for a topic the broker refuses is an ordinary produce failure,
// which the caller reports and retries on the next pass — not a startup dependency.
func TestACreateFailureIsAProduceFailure(t *testing.T) {
	factory := newProducerFactory(nil)
	factory.err = errors.New("Topic does not exist")
	p := testProducer(factory)

	err := p.Produce(context.Background(), closeOn("fx.orders"))
	require.ErrorContains(t, err, "fx.orders")
	require.ErrorContains(t, err, "Topic does not exist")
}

// Closing closes every topic's producer and refuses to send afterwards, so a pass
// racing a shutdown reports a failure instead of reaching a torn-down client.
func TestClosedProducerRefusesToSend(t *testing.T) {
	factory := newProducerFactory(nil)
	p := testProducer(factory)
	require.NoError(t, p.Produce(context.Background(), closeOn("fx.orders")))

	require.NoError(t, p.Close())
	require.Equal(t, 1, factory.producer("fx.orders").closes)
	require.ErrorContains(t, p.Produce(context.Background(), closeOn("fx.orders")), "producer closed")
	require.Len(t, factory.producer("fx.orders").sentMessages(), 1, "nothing is sent after closing")
	require.NoError(t, p.Close(), "closing twice is not a panic; main.go defers it")
}
