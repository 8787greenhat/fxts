// Package membroker is an in-memory broker: the same Consumer and Producer
// contracts the Kafka and Pulsar adapters satisfy, with no process to start and no
// port to collide with.
//
// It exists to test what the seam promises rather than what a broker happens to do:
//
//   - nothing is acknowledged before the Handler calls Job.Commit, so a test can
//     assert a message is still unacknowledged while its work is unfinished;
//   - a shared group splits a topic's partitions across its members, and a
//     per-instance group sees every message — the two subscription shapes every
//     service here uses;
//   - a partition's messages arrive in order, and a key's messages land on one
//     member, which is what Key_Shared routing buys on Pulsar;
//   - Lag reports what a group has not committed, and losing a partition to another
//     member runs the handler's OnRevoked equivalent.
//
// What it does not model is anything a test should not depend on: no retention, no
// rebalance timing, no redelivery delay, no offsets surviving the process. Only an
// integration test against a real broker can check those, and that is what the
// broker/kafka and broker/pulsar integration tests are for.
package membroker

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
)

// pollIntervalDefault bounds how long a consumer waits before looking for work
// again. Short enough that a test asserting delivery does not wait, long enough that
// a test asserting non-delivery is not spinning.
const pollIntervalDefault = 5 * time.Millisecond

// The whole point of this package is that the two interfaces the Kafka and Pulsar
// adapters implement are the ones a test can drive. If either assertion breaks, a
// service written against the real adapters would not compile against the fake one.
var (
	_ broker.Producer = (*Producer)(nil)
	_ broker.Consumer = (*Consumer)(nil)
)

// Hub is the broker: the topics that exist, the messages in them, and what each
// subscription has committed.
type Hub struct {
	mu sync.Mutex

	topics map[string][]*partition
	// offsets is each subscription's committed offset per topic and partition. A
	// subscription with no entry here is one that has never read anything.
	offsets map[string]map[partKey]int
	// members is the consumers registered under a topic and subscription name, in
	// the order they registered.
	members map[string][]*Consumer

	pollInterval time.Duration
}

type partition struct {
	msgs []broker.Message
}

type partKey struct {
	topic     string
	partition int32
}

// NewHub returns a broker with the named topics, each with one partition.
func NewHub(topics ...string) *Hub {
	h := &Hub{
		topics:       make(map[string][]*partition),
		offsets:      make(map[string]map[partKey]int),
		members:      make(map[string][]*Consumer),
		pollInterval: pollIntervalDefault,
	}
	for _, name := range topics {
		h.CreateTopic(name, 1)
	}
	return h
}

// CreateTopic makes a topic with n partitions. A test that wants to check partition
// ownership uses this rather than assuming one partition.
func (h *Hub) CreateTopic(name string, partitions int) {
	if partitions < 1 {
		partitions = 1
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	parts := make([]*partition, partitions)
	for i := range parts {
		parts[i] = &partition{}
	}
	h.topics[name] = parts
}

// Topics is the set of names this hub has, which is what a Producer or Consumer is
// gated on: a name outside it is refused exactly as the real adapters refuse it.
func (h *Hub) Topics() *broker.Topics {
	h.mu.Lock()
	defer h.mu.Unlock()
	names := make([]string, 0, len(h.topics))
	for name := range h.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	return broker.NewTopics(names...)
}

// Publish appends a message to a topic, choosing its partition by key the way a
// broker does: the same key always goes to the same partition, so a key's messages
// stay in order — which is the only reason a test can assert one account's events
// arrive in order. A message with no key lands on partition 0.
//
// A test uses it to put a message on a topic before a consumer starts, the way a
// producer outside the process would.
func (h *Hub) Publish(topic string, msg broker.Message) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	parts, ok := h.topics[topic]
	if !ok {
		return fmt.Errorf("membroker: publish to %s: %w", topic, broker.ErrTopicNotVerified)
	}
	part := int32(0)
	if msg.Key != "" {
		part = keyPartition(msg.Key, len(parts))
	}
	return h.appendLocked(topic, parts, part, msg)
}

// PublishTo appends a message to a named partition. Partition ownership is not part
// of the seam — no adapter lets a caller choose one — so this exists for the test
// that wants to know which member of a group receives what.
func (h *Hub) PublishTo(topic string, partition int32, msg broker.Message) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	parts, ok := h.topics[topic]
	if !ok {
		return fmt.Errorf("membroker: publish to %s: %w", topic, broker.ErrTopicNotVerified)
	}
	if partition < 0 || int(partition) >= len(parts) {
		return fmt.Errorf("membroker: %s has %d partitions, cannot publish to %d", topic, len(parts), partition)
	}
	return h.appendLocked(topic, parts, partition, msg)
}

func (h *Hub) appendLocked(topic string, parts []*partition, part int32, msg broker.Message) error {
	msg.Topic = topic
	if msg.PublishTime.IsZero() {
		msg.PublishTime = time.Now()
	}
	// The transport's handle is the message's position, which is what a Job's
	// Commit needs to acknowledge the right run.
	msg.ID = len(parts[part].msgs)
	parts[part].msgs = append(parts[part].msgs, msg)
	return nil
}

// PublishBytes appends a value with no key, on partition 0.
func (h *Hub) PublishBytes(topic string, value []byte) error {
	return h.Publish(topic, broker.Message{Value: value})
}

// keyPartition routes a key to a partition deterministically: a broker's key
// routing means the same key always reaches the same member, and that is the only
// reason a test can assert one account's events arrive in order.
func keyPartition(key string, parts int) int32 {
	var sum uint64
	for i := 0; i < len(key); i++ {
		sum = sum*31 + uint64(key[i])
	}
	return int32(sum % uint64(parts))
}

// Producer publishes through the hub, and refuses a topic it has not verified — the
// rule both real adapters enforce.
type Producer struct {
	hub      *Hub
	verified *broker.Topics
}

// NewProducer returns a producer over the hub, gated on the set Gate would have
// handed back.
func NewProducer(h *Hub, verified *broker.Topics) *Producer {
	if verified == nil {
		verified = h.Topics()
	}
	return &Producer{hub: h, verified: verified}
}

// Produce appends every message, refusing the whole call if any topic is not
// verified: a producer that published half a batch and reported success is a
// producer whose caller cannot tell what landed.
func (p *Producer) Produce(ctx context.Context, msgs []broker.Message) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for _, m := range msgs {
		if !p.verified.Has(m.Topic) {
			return fmt.Errorf("membroker: produce to %s: %w", m.Topic, broker.ErrTopicNotVerified)
		}
	}
	for _, m := range msgs {
		if err := p.hub.Publish(m.Topic, m); err != nil {
			return err
		}
	}
	return nil
}

func (p *Producer) Close() error { return nil }

// ConsumerOptions configures one subscription over one topic.
type ConsumerOptions struct {
	// Topic is the name to subscribe to. It must be in Verified.
	Topic string
	// Verified is the set the hub gates on, normally hub.Topics().
	Verified *broker.Topics
	// Group is the subscription name. Members of one group split the topic's
	// partitions; a group with a single member gets all of them, which is how a
	// per-instance subscription ends up receiving every message.
	Group string
	// FromEarliest starts a brand-new group at the start of each partition. A
	// group that already has offsets continues from them either way.
	FromEarliest bool
	// OnRevoked runs when this consumer loses a partition to another member — what
	// Kafka's OnRevoked stands for here, and the reason a service reconciles
	// instead of assuming it saw everything.
	OnRevoked func(topic string, partition int32)
}

// Consumer is one subscription over one topic.
type Consumer struct {
	hub   *Hub
	opts  ConsumerOptions
	quit  chan struct{}
	close sync.Once

	mu        sync.Mutex
	partition []int32
}

// NewConsumer registers a subscription. Nothing is delivered until Start, so a
// consumer that exists before the decision loop is running holds its backlog on the
// hub rather than in memory — the same shape the real adapters have.
func NewConsumer(h *Hub, opts ConsumerOptions) (*Consumer, error) {
	if opts.Group == "" {
		return nil, errors.New("membroker: a consumer needs a subscription name")
	}
	if opts.Verified == nil {
		return nil, errors.New("membroker: a consumer needs the set of verified topics")
	}
	if !opts.Verified.Has(opts.Topic) {
		return nil, fmt.Errorf("membroker: subscribe %s as %s: %w", opts.Topic, opts.Group, broker.ErrTopicNotVerified)
	}
	c := &Consumer{hub: h, opts: opts, quit: make(chan struct{})}
	h.register(c)
	return c, nil
}

// Start delivers Jobs until ctx is cancelled or Close is called.
//
// Each Job is one partition's run of unread messages, and Commit advances only that
// partition's offset. A Handler that never commits leaves the messages unread and
// unacknowledged, which is the point of the seam rather than an accident of this
// implementation.
func (c *Consumer) Start(ctx context.Context, handler broker.Handler) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.quit:
			return nil
		case <-time.After(c.hub.pollInterval):
		}

		for _, part := range c.Owned() {
			msgs, offset := c.hub.read(c.opts.Topic, c.opts.Group, part, c.opts.FromEarliest)
			if len(msgs) == 0 {
				continue
			}
			job := broker.Job{
				Topic:     c.opts.Topic,
				Partition: part,
				Msgs:      msgs,
				Commit:    func() error { return c.hub.commit(c.opts.Topic, c.opts.Group, part, offset) },
			}
			if err := handler(ctx, job); err != nil {
				return err
			}
		}
	}
}

// Close stops delivery and gives this consumer's partitions to whoever else is in
// the group, telling them what they gained.
func (c *Consumer) Close() error {
	c.close.Do(func() { close(c.quit) })
	c.hub.release(c)
	return nil
}

// Lag reports what this consumer's group has not consumed on the partitions it
// owns: the same question the real adapters answer from the broker.
func (c *Consumer) Lag() map[string]int64 {
	total := int64(0)
	for _, part := range c.Owned() {
		total += c.hub.pending(c.opts.Topic, c.opts.Group, part)
	}
	return map[string]int64{c.opts.Topic: total}
}

// Owned lists the partitions this consumer currently holds, which is what a test
// reads to see what a rebalance did.
func (c *Consumer) Owned() []int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]int32, len(c.partition))
	copy(out, c.partition)
	return out
}

// register adds a member and re-splits the group's partitions.
func (h *Hub) register(c *Consumer) {
	h.mu.Lock()
	key := groupKey(c.opts.Topic, c.opts.Group)
	h.members[key] = append(h.members[key], c)
	split := h.splitLocked(c.opts.Topic, key)
	h.mu.Unlock()
	apply(split)
}

// release drops a member and re-splits what is left, telling the members that lost
// or gained partitions.
func (h *Hub) release(c *Consumer) {
	h.mu.Lock()
	key := groupKey(c.opts.Topic, c.opts.Group)
	members := h.members[key]
	kept := make([]*Consumer, 0, len(members))
	for _, m := range members {
		if m != c {
			kept = append(kept, m)
		}
	}
	if len(kept) == 0 {
		delete(h.members, key)
		h.mu.Unlock()
		return
	}
	h.members[key] = kept
	split := h.splitLocked(c.opts.Topic, key)
	h.mu.Unlock()
	apply(split)
}

// splitLocked divides a topic's partitions among the group's members, in
// registration order, and reports what each member now owns and what it lost.
func (h *Hub) splitLocked(topic, key string) []ownership {
	members := h.members[key]
	if len(members) == 0 {
		return nil
	}
	parts := h.topics[topic]
	out := make([]ownership, 0, len(members))
	for i, member := range members {
		var owned, lost []int32
		for _, prev := range member.Owned() {
			if int(prev)%len(members) != i {
				lost = append(lost, prev)
			}
		}
		for p := 0; p < len(parts); p++ {
			if p%len(members) == i {
				owned = append(owned, int32(p))
			}
		}
		out = append(out, ownership{member: member, owned: owned, lost: lost})
	}
	return out
}

type ownership struct {
	member *Consumer
	owned  []int32
	lost   []int32
}

// apply installs the new ownership and reports revoked partitions. It runs outside
// the hub's lock so an OnRevoked callback can call back into the hub.
func apply(split []ownership) {
	for _, o := range split {
		o.member.setOwnership(o.owned, o.lost)
	}
}

func (c *Consumer) setOwnership(parts []int32, revoked []int32) {
	c.mu.Lock()
	c.partition = parts
	onRevoked := c.opts.OnRevoked
	c.mu.Unlock()
	if onRevoked != nil {
		for _, p := range revoked {
			onRevoked(c.opts.Topic, p)
		}
	}
}

// read returns a partition's unread messages and the offset just past them. It
// advances nothing: only Commit does. A brand-new subscription that did not ask for
// the start is positioned at what exists now — that is what a `latest` subscription
// means — and that position is recorded so the next message produced is unread.
func (h *Hub) read(topic, group string, part int32, fromEarliest bool) ([]broker.Message, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	parts, ok := h.topics[topic]
	if !ok {
		return nil, 0
	}
	p := parts[int(part)]
	key := partKey{topic, part}
	at, seen := h.offsets[group][key]
	if !seen {
		if fromEarliest {
			at = 0
		} else {
			h.offsetOf(group, key, len(p.msgs))
			return nil, len(p.msgs)
		}
	}
	if at > len(p.msgs) {
		at = len(p.msgs)
	}
	msgs := make([]broker.Message, len(p.msgs[at:]))
	copy(msgs, p.msgs[at:])
	return msgs, len(p.msgs)
}

func (h *Hub) offsetOf(group string, key partKey, at int) {
	g, ok := h.offsets[group]
	if !ok {
		g = make(map[partKey]int)
		h.offsets[group] = g
	}
	g[key] = at
}

// commit advances a subscription's offset, which is what acknowledging the messages
// a Job carried means.
func (h *Hub) commit(topic, group string, part int32, offset int) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.offsetOf(group, partKey{topic, part}, offset)
	return nil
}

// pending reports how many messages a subscription has not committed on a partition.
func (h *Hub) pending(topic, group string, part int32) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	parts, ok := h.topics[topic]
	if !ok || int(part) >= len(parts) {
		return 0
	}
	at, seen := h.offsets[group][partKey{topic, part}]
	if !seen {
		return int64(len(parts[int(part)].msgs))
	}
	return int64(len(parts[int(part)].msgs) - at)
}

// Lag reports what a subscription has not consumed across a whole topic.
func (h *Hub) Lag(topic, group string) int64 {
	h.mu.Lock()
	parts := h.topics[topic]
	h.mu.Unlock()
	var total int64
	for p := range parts {
		total += h.pending(topic, group, int32(p))
	}
	return total
}

// Committed returns the offset a subscription has committed on a partition, and
// whether it has committed anything there. A test asserts a message is still
// unacknowledged by checking this rather than by counting log lines.
func (h *Hub) Committed(topic, group string, part int32) (int, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	at, seen := h.offsets[group][partKey{topic, part}]
	return at, seen
}

// Messages returns every message a topic holds, partition by partition in order.
func (h *Hub) Messages(topic string) []broker.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []broker.Message
	for _, p := range h.topics[topic] {
		out = append(out, p.msgs...)
	}
	return out
}

// Values returns the values a topic holds, which is most of what a test compares
// against.
func (h *Hub) Values(topic string) [][]byte {
	msgs := h.Messages(topic)
	out := make([][]byte, len(msgs))
	for i, m := range msgs {
		out[i] = m.Value
	}
	return out
}

func groupKey(topic, group string) string { return topic + "\x00" + group }
