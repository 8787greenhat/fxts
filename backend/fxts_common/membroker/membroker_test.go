package membroker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/stretchr/testify/require"
)

const (
	orders   = "fx.orders"
	accounts = "fx.accounts"
	trades   = "fx.trades"
)

// entry is one message as a Handler saw it, with the partition that carried it.
type entry struct {
	value []byte
	key   string
	part  int32
}

// collector records what a Handler was handed. A Handler runs on the consumer's
// goroutine, so everything crosses a lock.
type collector struct {
	mu      sync.Mutex
	entries []entry
	jobs    int
	commits []func() error
}

func (c *collector) add(job broker.Job) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.jobs++
	c.commits = append(c.commits, job.Commit)
	for _, m := range job.Msgs {
		c.entries = append(c.entries, entry{value: m.Value, key: m.Key, part: job.Partition})
	}
}

// record is a Handler that keeps every Job it is handed and acknowledges nothing:
// committing is the test's decision, made with the Commit function the Job carried.
// That is what the seam promises — acknowledgment belongs to the Handler — so a test
// has to be able to withhold it.
func (c *collector) record() broker.Handler {
	return func(ctx context.Context, job broker.Job) error {
		c.add(job)
		return nil
	}
}

// ack is a Handler that commits each Job straight away, which is what a service whose
// whole task finishes inside the Handler does.
func (c *collector) ack() broker.Handler {
	return func(ctx context.Context, job broker.Job) error {
		if err := job.Commit(); err != nil {
			return err
		}
		c.add(job)
		return nil
	}
}

// held is a Handler that records a Job and stays inside it until the test lets it go:
// a Handler mid-work, which is the state a commit decision is made in and the state
// backpressure is about.
func (c *collector) held(release <-chan struct{}) broker.Handler {
	return func(ctx context.Context, job broker.Job) error {
		c.add(job)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *collector) jobCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.jobs
}

func (c *collector) got() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.entries))
	for i, e := range c.entries {
		out[i] = e.value
	}
	return out
}

func (c *collector) messages() []entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]entry{}, c.entries...)
}

// has answers whether a value has been handed to the Handler at all. A Handler that
// does not commit is handed the same work again, so a test that asserts a message
// arrived cannot count arrivals.
func (c *collector) has(want string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.entries {
		if string(e.value) == want {
			return true
		}
	}
	return false
}

// lastCommit is the Commit function of the most recent Job, for a test that wants to
// acknowledge work it has inspected rather than work the Handler decided to accept.
func (c *collector) lastCommit(t *testing.T) func() error {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.commits, "a Job has to arrive before it can be committed")
	return c.commits[len(c.commits)-1]
}

// waitFor waits for delivery to happen. A consumer looks for work on an interval, so
// an assertion about what arrived waits for the interval rather than sleeping a fixed
// time and hoping.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// settle waits past several poll intervals. What did not arrive is the slower thing to
// establish, and a Handler that never commits is a claim about absence.
func settle(t *testing.T) {
	t.Helper()
	time.Sleep(80 * time.Millisecond)
}

// start runs a consumer until the test ends, so the goroutine does not outlive it.
func start(t *testing.T, c *Consumer, handler broker.Handler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = c.Start(ctx, handler) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, c.Close())
	})
}

func consumer(t *testing.T, h *Hub, topic, group string) *Consumer {
	t.Helper()
	c, err := NewConsumer(h, ConsumerOptions{Topic: topic, Group: group, Verified: h.Topics()})
	require.NoError(t, err)
	return c
}

// earliestConsumer is one that asks for the backlog, which is what a test that
// publishes before it starts needs.
func earliestConsumer(t *testing.T, h *Hub, topic, group string) *Consumer {
	t.Helper()
	c, err := NewConsumer(h, ConsumerOptions{
		Topic: topic, Group: group, Verified: h.Topics(), FromEarliest: true,
	})
	require.NoError(t, err)
	return c
}

// A Producer is gated on the set Gate confirmed. Asking the broker instead is how
// topics get created by accident, which this family forbids: fxts_trading's compose
// owns topic creation (fxts_common/docs/adr/0003).
func TestProduceRefusesWhatGateDidNotConfirm(t *testing.T) {
	h := NewHub(orders)
	p := NewProducer(h, h.Topics())

	require.NoError(t, p.Produce(context.Background(), []broker.Message{
		{Topic: orders, Key: "acct-1", Value: []byte("first")},
	}))
	require.Equal(t, [][]byte{[]byte("first")}, h.Values(orders))

	// The whole call fails, including the message on a topic that is fine: a
	// producer that published half a batch and reported success leaves its caller
	// unable to tell what landed.
	err := p.Produce(context.Background(), []broker.Message{
		{Topic: orders, Value: []byte("second")},
		{Topic: accounts, Value: []byte("third")},
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)
	require.Len(t, h.Values(orders), 1, "nothing of the batch landed")

	// A producer given no set is gated on everything the hub has, not on nothing: the
	// set is what a running process gets back from Gate, and here the hub is the
	// broker that knows the names.
	fallback := NewProducer(h, nil)
	require.NoError(t, fallback.Produce(context.Background(), []broker.Message{{Topic: orders}}))
	require.ErrorIs(t, fallback.Produce(context.Background(), []broker.Message{{Topic: accounts}}),
		broker.ErrTopicNotVerified)
}

func TestProduceRespectsACancelledContext(t *testing.T) {
	h := NewHub(orders)
	p := NewProducer(h, h.Topics())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, p.Produce(ctx, []broker.Message{{Topic: orders, Value: []byte("x")}}),
		context.Canceled)
	require.Empty(t, h.Values(orders), "a cancelled publish writes nothing")
	require.NoError(t, p.Close())
}

func TestPublishRefusesATopicThatDoesNotExist(t *testing.T) {
	h := NewHub(orders)
	require.NoError(t, h.Publish(orders, broker.Message{Value: []byte("ok")}))

	require.ErrorIs(t, h.Publish(accounts, broker.Message{Value: []byte("x")}),
		broker.ErrTopicNotVerified)
	require.ErrorIs(t, h.PublishTo(accounts, 0, broker.Message{Value: []byte("x")}),
		broker.ErrTopicNotVerified)
	require.Empty(t, h.Messages(accounts), "a refused publish leaves nothing behind")

	// Naming a partition is not part of the seam — no adapter lets a caller choose
	// one — so PublishTo exists for the test that wants to know which member receives
	// what, and it refuses a partition the topic does not have rather than quietly
	// writing somewhere else.
	require.Error(t, h.PublishTo(orders, 1, broker.Message{Value: []byte("x")}))
	require.Len(t, h.Values(orders), 1)
}

// A key's messages belong to one partition: that is the whole reason a service can
// assert one account's events arrive in order, and the reason the Pulsar adapter
// subscribes Key_Shared.
func TestKeyRoutingKeepsOneKeyOnOnePartition(t *testing.T) {
	h := NewHub()
	h.CreateTopic(orders, 4)

	for i := 0; i < 40; i++ {
		require.NoError(t, h.Publish(orders, broker.Message{Key: "account-7", Value: []byte("event")}))
	}
	require.NoError(t, h.Publish(orders, broker.Message{Value: []byte("keyless")}))

	c := earliestConsumer(t, h, orders, "svc")
	require.Equal(t, []int32{0, 1, 2, 3}, c.Owned(), "a sole member holds every partition")

	var got collector
	start(t, c, got.ack())
	waitFor(t, "every message", func() bool { return len(got.got()) == 41 })

	// One key is one partition, whichever one it turned out to be.
	var seen []int32
	for _, e := range got.messages() {
		if e.key == "account-7" {
			seen = append(seen, e.part)
		}
	}
	require.Len(t, seen, 40)
	require.Equal(t, []int32{seen[0]}, uniqueParts(seen),
		"a key's messages never land on two members, or their order is not the order they were written")

	// A message with no key has nothing to route on, so it goes to partition 0.
	for _, e := range got.messages() {
		if e.key == "" {
			require.Equal(t, int32(0), e.part)
		}
	}

	// Distinct keys spread across partitions, which is what makes a shared group of
	// several members worth having at all.
	require.Greater(t, len(uniqueParts(func() []int32 {
		out := []int32{}
		for _, e := range got.messages() {
			out = append(out, e.part)
		}
		return out
	}())), 1,
		"a hash that put every key on one partition would make every test of a shared group vacuous")
}

func uniqueParts(parts []int32) []int32 {
	seen := map[int32]bool{}
	var out []int32
	for _, p := range parts {
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}

// The commit-before-acknowledgment rule is the reason a quote batch whose closes were
// never sent cannot be lost: nothing is acknowledged until the Handler says the work
// is finished.
func TestNothingIsAcknowledgedBeforeTheHandlerCommits(t *testing.T) {
	h := NewHub(orders)
	require.NoError(t, h.PublishBytes(orders, []byte("one")))
	require.NoError(t, h.PublishBytes(orders, []byte("two")))

	c := earliestConsumer(t, h, orders, "svc")

	var got collector
	start(t, c, got.record())
	waitFor(t, "the backlog", func() bool { return len(got.got()) == 2 })

	at, seen := h.Committed(orders, "svc", 0)
	require.False(t, seen, "a Handler that has not committed has acknowledged nothing")
	require.Zero(t, at)
	require.Equal(t, int64(2), c.Lag()[orders], "the messages are still unread, which is what lag means")

	// Uncommitted work is redelivered: a service that dies mid-Job does not lose the
	// decision the message carried.
	settle(t)
	require.Greater(t, got.jobCount(), 1, "the same Job comes back until it is committed")
	require.Equal(t, [][]byte{[]byte("one"), []byte("two")}, got.got()[:2],
		"and a redelivery is the same messages in the same order")

	require.NoError(t, got.lastCommit(t)())
	at, seen = h.Committed(orders, "svc", 0)
	require.True(t, seen)
	require.Equal(t, 2, at)
	require.Zero(t, c.Lag()[orders])

	settle(t)
	before := got.jobCount()
	settle(t)
	require.Equal(t, before, got.jobCount(), "committed work is not delivered again")
}

// Commit belongs to the Job: it acknowledges what that Job carried, and not whatever
// the partition happened to hold by the time the Handler got round to committing.
func TestCommitAcknowledgesOnlyWhatTheJobCarried(t *testing.T) {
	h := NewHub(orders)
	require.NoError(t, h.PublishBytes(orders, []byte("one")))
	require.NoError(t, h.PublishBytes(orders, []byte("two")))

	c := earliestConsumer(t, h, orders, "svc")

	release := make(chan struct{})
	var got collector
	start(t, c, got.held(release))
	waitFor(t, "the first Job", func() bool { return len(got.got()) == 2 })

	// More work arrives while the Handler is still inside the first Job.
	require.NoError(t, h.PublishBytes(orders, []byte("three")))

	require.NoError(t, got.lastCommit(t)())
	at, seen := h.Committed(orders, "svc", 0)
	require.True(t, seen)
	require.Equal(t, 2, at, "the offset is where the Job was read, not where the partition is now")
	require.Equal(t, int64(1), c.Lag()[orders],
		"a message that arrived after this Job was read is still unread: committing a Job commits that Job")

	close(release)
	waitFor(t, "the message that arrived mid-work", func() bool { return got.has("three") })
	require.Equal(t, []byte("three"), got.got()[2],
		"it arrives on its own Job, after the one that was still open")

	// The message that arrived mid-work arrives on its own Job, and committing that one
	// is what acknowledges it.
	require.NoError(t, got.lastCommit(t)())
	at, _ = h.Committed(orders, "svc", 0)
	require.Equal(t, 3, at)
	require.Zero(t, c.Lag()[orders])
}

// Commit advances one partition, so a Handler that finishes one partition's work and
// fails another acknowledges only what it finished.
func TestCommitIsPerPartition(t *testing.T) {
	h := NewHub()
	h.CreateTopic(orders, 2)
	require.NoError(t, h.PublishTo(orders, 0, broker.Message{Value: []byte("p0-a")}))
	require.NoError(t, h.PublishTo(orders, 0, broker.Message{Value: []byte("p0-b")}))
	require.NoError(t, h.PublishTo(orders, 1, broker.Message{Value: []byte("p1-a")}))

	c := earliestConsumer(t, h, orders, "svc")

	var got collector
	handler := func(ctx context.Context, job broker.Job) error {
		if job.Partition == 0 {
			require.NoError(t, job.Commit())
		}
		got.add(job)
		return nil
	}
	start(t, c, handler)
	waitFor(t, "partition 0 to be acknowledged", func() bool {
		_, committed := h.Committed(orders, "svc", 0)
		return committed && len(got.got()) >= 3
	})

	at, seen := h.Committed(orders, "svc", 0)
	require.True(t, seen)
	require.Equal(t, 2, at)
	_, seen = h.Committed(orders, "svc", 1)
	require.False(t, seen, "the partition whose work was not finished is still unacknowledged")
	require.Equal(t, int64(1), h.Lag(orders, "svc"))
}

// A Handler that blocks is how backpressure reaches the broker: the partition is not
// asked for again, so lag grows instead of memory.
func TestABlockingHandlerHoldsThePartitionOpen(t *testing.T) {
	h := NewHub(orders)
	require.NoError(t, h.PublishBytes(orders, []byte("slow")))

	c := earliestConsumer(t, h, orders, "svc")

	release := make(chan struct{})
	var got collector
	start(t, c, got.held(release))
	waitFor(t, "the Handler to be inside the Job", func() bool { return len(got.got()) == 1 })

	require.NoError(t, h.PublishBytes(orders, []byte("more")))
	settle(t)
	require.Equal(t, 1, got.jobCount(), "a blocked Handler is handed nothing else on that partition")
	require.Equal(t, int64(2), c.Lag()[orders],
		"so the backlog grows, which is what the consumer lag metric exists to show")

	close(release)
	waitFor(t, "the message that queued behind the blocked Handler", func() bool { return got.has("more") })
}

// A shared group divides a topic's partitions among its members, so N instances of a
// service process a topic once between them rather than N times.
func TestASharedGroupSplitsPartitions(t *testing.T) {
	h := NewHub()
	h.CreateTopic(orders, 3)

	first := earliestConsumer(t, h, orders, "trading")
	second := earliestConsumer(t, h, orders, "trading")
	third := earliestConsumer(t, h, orders, "trading")

	require.Equal(t, []int32{0}, first.Owned())
	require.Equal(t, []int32{1}, second.Owned())
	require.Equal(t, []int32{2}, third.Owned(), "each member holds a different third")

	var a, b, c collector
	start(t, first, a.ack())
	start(t, second, b.ack())
	start(t, third, c.ack())

	require.NoError(t, h.PublishTo(orders, 2, broker.Message{Value: []byte("for-the-third")}))
	waitFor(t, "the member that owns partition 2", func() bool { return len(c.got()) == 1 })

	settle(t)
	require.Empty(t, a.got())
	require.Empty(t, b.got())
	require.Equal(t, [][]byte{[]byte("for-the-third")}, c.got(),
		"a message is processed by one member of the group, not by all of them")
}

// Losing a partition is the moment a service has to reconcile from the database: it
// cannot claim it saw everything. Gaining one is not such a moment.
func TestLosingAPartitionRunsOnRevoked(t *testing.T) {
	h := NewHub()
	h.CreateTopic(orders, 2)

	var mu sync.Mutex
	var revoked []int32
	onRevoked := func(topic string, partition int32) {
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, orders, topic)
		revoked = append(revoked, partition)
	}

	first, err := NewConsumer(h, ConsumerOptions{
		Topic: orders, Group: "risk", Verified: h.Topics(), OnRevoked: onRevoked,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close()) })

	require.Equal(t, []int32{0, 1}, first.Owned())
	mu.Lock()
	require.Empty(t, revoked, "holding every partition is not losing one")
	mu.Unlock()

	second, err := NewConsumer(h, ConsumerOptions{
		Topic: orders, Group: "risk", Verified: h.Topics(),
		OnRevoked: func(string, int32) { t.Error("a member that gained a partition did not lose one") },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })

	mu.Lock()
	require.Equal(t, []int32{1}, revoked, "the partition handed to the new member is the one this member lost")
	mu.Unlock()
	require.Equal(t, []int32{0}, first.Owned())
	require.Equal(t, []int32{1}, second.Owned())

	// Closing hands what was held to whoever remains, and a gain is not a revocation.
	mu.Lock()
	revoked = nil
	mu.Unlock()
	require.NoError(t, second.Close())

	mu.Lock()
	require.Empty(t, revoked)
	mu.Unlock()
	require.Equal(t, []int32{0, 1}, first.Owned(), "the survivor takes the whole topic back")
}

// A per-instance subscription name is the other shape every service here uses: each
// instance sees every message, which is what the quote feed and the trade stream need
// before either can answer a caller.
func TestAPerInstanceGroupSeesEveryMessage(t *testing.T) {
	h := NewHub(orders)
	require.NoError(t, h.PublishBytes(orders, []byte("one")))
	require.NoError(t, h.PublishBytes(orders, []byte("two")))

	var a, b collector
	first := earliestConsumer(t, h, orders, "gateway-instance-1")
	second := earliestConsumer(t, h, orders, "gateway-instance-2")

	start(t, first, a.ack())
	start(t, second, b.ack())

	waitFor(t, "both instances", func() bool { return len(a.got()) == 2 && len(b.got()) == 2 })
	require.Equal(t, a.got(), b.got(), "a per-instance subscription is not a shared one")

	// Offsets belong to the subscription name, so one instance committing does not
	// acknowledge another's work.
	require.Zero(t, h.Lag(orders, "gateway-instance-1"))
	require.Zero(t, h.Lag(orders, "gateway-instance-2"))

	third := consumer(t, h, orders, "gateway-instance-3")
	require.Equal(t, map[string]int64{orders: 2}, third.Lag(),
		"a name that has committed nothing owes the whole topic")
	require.NoError(t, third.Close())
}

// A brand-new group starts at the end of the log unless it asks for the start: a
// service that starts mid-market is not meant to replay history it has no use for.
func TestANewGroupStartsAtTheEndUnlessAskedForTheStart(t *testing.T) {
	h := NewHub(orders)
	for _, v := range []string{"old-1", "old-2"} {
		require.NoError(t, h.PublishBytes(orders, []byte(v)))
	}

	var latest, earliest collector
	later := consumer(t, h, orders, "latest")
	fromStart := earliestConsumer(t, h, orders, "earliest")

	start(t, later, latest.ack())
	start(t, fromStart, earliest.ack())

	waitFor(t, "the earliest group to read the backlog", func() bool { return len(earliest.got()) == 2 })
	settle(t)
	require.Empty(t, latest.got(), "a latest group is not asked to replay what already happened")
	require.Equal(t, int64(0), later.Lag()[orders],
		"and a group positioned at the end has no backlog, which is what a new Kafka group reports")

	require.NoError(t, h.PublishBytes(orders, []byte("new-1")))
	waitFor(t, "the message produced after both started", func() bool {
		return len(latest.got()) == 1 && len(earliest.got()) == 3
	})
	require.Equal(t, []byte("new-1"), latest.got()[0],
		"a latest group sees what arrives from the moment it positions itself")
}

// Lag is reported per partition a consumer owns, so an instance that holds a third of
// a topic shows a third of the backlog rather than all of it.
func TestLagIsWhatTheGroupOwesOnThePartitionsItOwns(t *testing.T) {
	h := NewHub()
	h.CreateTopic(orders, 3)
	for p := int32(0); p < 3; p++ {
		require.NoError(t, h.PublishTo(orders, p, broker.Message{Value: []byte("x")}))
	}

	first := consumer(t, h, orders, "svc")
	second := consumer(t, h, orders, "svc")

	require.Equal(t, []int32{0, 2}, first.Owned())
	require.Equal(t, []int32{1}, second.Owned())

	require.Equal(t, map[string]int64{orders: 2}, first.Lag())
	require.Equal(t, map[string]int64{orders: 1}, second.Lag(),
		"the topic is keyed, not the partition: one number per topic is what a gauge needs")
	require.Equal(t, int64(3), h.Lag(orders, "svc"), "and the whole group owes the whole topic")

	require.NoError(t, h.PublishBytes(orders, []byte("keyless")))
	require.Equal(t, map[string]int64{orders: 3}, first.Lag(),
		"an unkeyed message goes to partition 0, which is the member that already had more")
}

func TestAConsumerIsGatedTheSameWayAProducerIs(t *testing.T) {
	h := NewHub(orders)

	_, err := NewConsumer(h, ConsumerOptions{Topic: accounts, Group: "svc", Verified: h.Topics()})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)

	_, err = NewConsumer(h, ConsumerOptions{Topic: orders, Verified: h.Topics()})
	require.Error(t, err, "a subscription needs a name, or two instances cannot be told apart")

	_, err = NewConsumer(h, ConsumerOptions{Topic: orders, Group: "svc"})
	require.Error(t, err, "a consumer with no verified set knows no topic exists")

	// hub.Topics() is the set Gate would have handed back, so a test that builds a hub
	// is a test with a broker whose topic list has been confirmed.
	c, err := NewConsumer(h, ConsumerOptions{Topic: orders, Group: "svc", Verified: h.Topics()})
	require.NoError(t, err)
	require.True(t, h.Topics().Has(orders))
	require.False(t, h.Topics().Has(accounts))
	require.NoError(t, c.Close())
}

func TestStartReturnsWhatTheHandlerSaid(t *testing.T) {
	h := NewHub(orders)
	require.NoError(t, h.PublishBytes(orders, []byte("x")))

	c := earliestConsumer(t, h, orders, "svc")
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	wanted := errors.New("the database is gone")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	require.ErrorIs(t, c.Start(ctx, func(ctx context.Context, job broker.Job) error {
		return wanted
	}), wanted, "a Handler that cannot finish its work ends the consumer, and the messages stay unread")

	_, seen := h.Committed(orders, "svc", 0)
	require.False(t, seen)
	require.Equal(t, int64(1), h.Lag(orders, "svc"))
}

func TestStartEndsWithTheContext(t *testing.T) {
	h := NewHub(orders)
	c := consumer(t, h, orders, "svc")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, c.Start(ctx, func(ctx context.Context, job broker.Job) error {
		t.Error("nothing is delivered once the context is cancelled")
		return nil
	}), context.Canceled)

	require.NoError(t, c.Close())
	require.NoError(t, c.Close(), "closing twice is not an error, because shutdown races itself")
}

// Closing stops delivery and hands the partitions on: a service that is shutting down
// stops being handed work rather than finishing a Job nobody will acknowledge.
func TestCloseStopsDelivery(t *testing.T) {
	h := NewHub(orders)

	c := earliestConsumer(t, h, orders, "svc")

	var got collector
	start(t, c, got.ack())

	require.NoError(t, h.PublishBytes(orders, []byte("one")))
	waitFor(t, "the message", func() bool { return len(got.got()) == 1 })

	require.NoError(t, c.Close())
	for i := 0; i < 5; i++ {
		require.NoError(t, h.PublishBytes(orders, []byte("after-close")))
	}
	settle(t)
	require.Len(t, got.got(), 1, "a closed consumer is not handed anything")
	require.Equal(t, int64(5), h.Lag(orders, "svc"),
		"what it did not consume is still owed, and whoever takes the partition next reads it")
}

// What the hub holds is observable in the order a consumer would read it: a test that
// asserts an event was published asserts the bytes and the key that route them.
func TestWhatTheHubHolds(t *testing.T) {
	h := NewHub()
	h.CreateTopic(orders, 2)

	require.NoError(t, h.PublishTo(orders, 0, broker.Message{Key: "k1", Value: []byte("a")}))
	require.NoError(t, h.Publish(orders, broker.Message{Key: "k1", Value: []byte("b")}))
	require.NoError(t, h.PublishTo(orders, 1, broker.Message{Key: "k2", Value: []byte("c")}))

	msgs := h.Messages(orders)
	require.Equal(t, [][]byte{[]byte("a"), []byte("b"), []byte("c")}, h.Values(orders),
		"partition by partition, in arrival order")
	require.Equal(t, []string{"k1", "k1", "k2"}, []string{msgs[0].Key, msgs[1].Key, msgs[2].Key},
		"a key is kept, because it is what routes the message")

	for _, m := range msgs {
		require.Equal(t, orders, m.Topic, "the topic is stamped by the hub, because a Job needs it")
		require.False(t, m.PublishTime.IsZero(), "a message with no publish time cannot be aged")
	}
	require.Equal(t, 0, msgs[0].ID, "the hub's handle is the message's position, which Commit needs")
	require.Equal(t, 1, msgs[1].ID)
	require.Equal(t, 0, msgs[2].ID, "a position is per partition, not global")
}

func TestHubKnowsOnlyTheTopicsItWasGiven(t *testing.T) {
	h := NewHub(orders, trades)
	require.True(t, h.Topics().Has(orders))
	require.True(t, h.Topics().Has(trades))
	require.False(t, h.Topics().Has(accounts))
	require.False(t, h.Topics().Has(""))

	h.CreateTopic(accounts, 3)
	require.True(t, h.Topics().Has(accounts),
		"CreateTopic is how a test builds the shape a broker's own tooling gives a real cluster")

	// A topic created with no partitions is still a topic somebody can read.
	h.CreateTopic("fx.quotes", 0)
	c, err := NewConsumer(h, ConsumerOptions{Topic: "fx.quotes", Group: "svc", Verified: h.Topics()})
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	require.Equal(t, []int32{0}, c.Owned())
}

// The hub is the same seam: a service written against the real adapters compiles
// against this one, which is the only way a unit test of a Handler means anything.
var (
	_ broker.Producer = (*Producer)(nil)
	_ broker.Consumer = (*Consumer)(nil)
	_ broker.Handler  = func(context.Context, broker.Job) error { return nil }
)
