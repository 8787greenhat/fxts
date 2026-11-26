// Package kafka implements broker.Consumer and broker.Producer on Kafka,
// Redpanda or any Kafka-compatible broker.
//
// Two consumer shapes matter here, and they are opposite on purpose:
//
//   - fx.trades joins one shared group, so each partition has exactly one
//     consumer and one account's events stay in order;
//   - fx.quotes joins a group named after the instance, so the instance is its
//     own group and receives every quote batch. A shared group would hand this
//     process a sixth of the prices, and every account in a partition that saw
//     no quotes would be Unpriced forever.
//
// Offsets are committed manually, by the handler, and only after the handler has
// finished. Auto-commit would advance offsets the moment records are fetched,
// which is before any decision has been published: that turns a crash into
// accounts nobody is watching.
package kafka

import (
	"context"
	"hash/fnv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"fxts_risk/internal/broker"
	"fxts_risk/internal/logger"
)

// ConsumerOptions configures one Kafka consumer group.
type ConsumerOptions struct {
	Brokers []string
	Group   string
	Topics  []string
	// FromEarliest replays the topic on first join, when the group has no
	// committed offsets. Quotes want that: prices are absolute and last-wins
	// makes a replay harmless. Events do not — a replay of close deltas would
	// credit the same balance twice against a snapshot that already contains
	// them.
	FromEarliest bool
	// MaxPoll caps records per poll, which bounds how much work one Job carries.
	MaxPoll int
	// QueueSize is how many Jobs may wait for a partition worker. Full means the
	// poll loop stops, so lag grows rather than memory.
	QueueSize int
	// OnRevoked runs after the workers for the lost partitions have stopped.
	// This service uses it to reconcile immediately: its state comes from the
	// snapshot plus events, not from partition ownership, so losing a partition
	// must not lose the accounts that came from it.
	OnRevoked func(topics []string)
}

// Consumer polls assigned partitions and delivers one Job per partition poll.
//
// Each partition gets its own worker goroutine: a worker that blocks stops its
// own partition's delivery and leaves the others alone.
type Consumer struct {
	client *kgo.Client
	opts   ConsumerOptions

	// per partition: a queue of jobs plus a cancel that stops its worker
	workers map[tpKey]*partitionWorker

	// lag is records behind the high watermark per partition, as last polled.
	lag   map[tpKey]int64
	lagMu sync.Mutex
}

// commitTimeout bounds an offset commit. It gets its own context, not the
// poller's, so a shutdown signal cannot strand work that is already applied.
const commitTimeout = 5 * time.Second

// tpKey identifies one partition of one topic.
type tpKey struct {
	topic     string
	partition int32
}

type partitionWorker struct {
	jobs chan broker.Job
	done chan struct{}
}

func NewConsumer(o ConsumerOptions) (*Consumer, error) {
	if o.MaxPoll <= 0 {
		o.MaxPoll = 200
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 1000
	}

	offset := kgo.NewOffset().AtEnd()
	if o.FromEarliest {
		offset = kgo.NewOffset().AtStart()
	}

	c := &Consumer{
		opts:    o,
		workers: make(map[tpKey]*partitionWorker),
		lag:     make(map[tpKey]int64),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(o.Brokers...),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topics...),
		kgo.ConsumeStartOffset(offset),
		// Committing is always the handler's decision, for the reason in the
		// package comment.
		kgo.DisableAutoCommit(),
		kgo.RequestTimeoutOverhead(10*time.Second),
		kgo.RetryBackoffFn(func(attempt int) time.Duration {
			d := time.Duration(1<<uint(attempt)) * 50 * time.Millisecond
			if d > 2*time.Second {
				d = 2 * time.Second
			}
			return d
		}),
		kgo.OnPartitionsRevoked(c.revoke),
		kgo.OnPartitionsLost(c.revoke),
	)
	if err != nil {
		return nil, err
	}
	c.client = client
	return c, nil
}

// Start polls until ctx is cancelled. It returns when every partition worker has
// finished its in-flight job.
func (c *Consumer) Start(ctx context.Context, handler broker.Handler) error {
	for {
		fetches := c.client.PollRecords(ctx, c.opts.MaxPoll)
		if ctx.Err() != nil {
			c.stopAll()
			return ctx.Err()
		}
		if fetches.IsClientClosed() {
			c.stopAll()
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			logger.L.Warn("fetch error", "topic", topic, "partition", partition, "err", err)
		})

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			key := tpKey{topic: p.Topic, partition: p.Partition}
			c.observeLag(key, p)
			if len(p.Records) == 0 {
				return
			}
			w, ok := c.worker(key, ctx, handler)
			if !ok {
				// This partition was revoked while we were polling. Its offsets
				// were never committed, so the new owner reads these records again.
				return
			}
			job := broker.Job{
				Topic:     p.Topic,
				Partition: p.Partition,
				Msgs:      messages(p.Records),
				// Commit on a context of its own: a shutdown signal stops intake, it
				// must not strand work that has already been applied. Kafka offsets
				// are cumulative, so the last record of a poll covers everything
				// before it.
				Commit: func() error {
					cctx, cancel := context.WithTimeout(context.Background(), commitTimeout)
					defer cancel()
					return c.client.CommitRecords(cctx, p.Records[len(p.Records)-1])
				},
			}
			select {
			case w.jobs <- job:
			case <-w.done:
			case <-ctx.Done():
			}
		})
	}
}

// observeLag records how far behind the high watermark this partition is. An
// empty fetch means caught up; records mean the distance past the last one
// fetched, which is the distance the handler still has to work through.
func (c *Consumer) observeLag(key tpKey, p kgo.FetchTopicPartition) {
	lag := int64(0)
	if n := len(p.Records); n > 0 {
		lag = p.HighWatermark - (p.Records[n-1].Offset + 1)
		if lag < 0 {
			lag = 0
		}
	}
	c.lagMu.Lock()
	c.lag[key] = lag
	c.lagMu.Unlock()
}

// Lag reports records behind the high watermark, summed per topic. Partitions
// that have never been fetched are not counted: reporting them as zero would
// make a consumer that never started look caught up.
func (c *Consumer) Lag() map[string]int64 {
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	out := make(map[string]int64)
	for key, lag := range c.lag {
		out[key.topic] += lag
	}
	return out
}

// worker returns the partition's queue, creating its worker goroutine on first
// use. It reports false once the partition has been revoked.
func (c *Consumer) worker(key tpKey, ctx context.Context, handler broker.Handler) (*partitionWorker, bool) {
	w, ok := c.workers[key]
	if ok {
		return w, true
	}
	w = &partitionWorker{
		jobs: make(chan broker.Job, c.opts.QueueSize),
		done: make(chan struct{}),
	}
	c.workers[key] = w
	go func() {
		defer close(w.done)
		for job := range w.jobs {
			// The poll context is the right one to hand down: when it is cancelled
			// the service stops taking work and leaves the job unacked, which is
			// what makes a shutdown a replay rather than a loss.
			if err := handler(ctx, job); err != nil {
				logger.L.Warn("handler failed, offsets left uncommitted",
					"topic", job.Topic, "partition", job.Partition, "err", err)
			}
		}
	}()
	return w, true
}

// revoke stops delivering to the lost partitions and lets their workers finish
// the job in flight. Anything still queued is dropped: those offsets were never
// committed, so the new owner of the partition reads them again. Draining a queue
// we no longer own would only produce duplicate events.
func (c *Consumer) revoke(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	for topic, partitions := range revoked {
		for _, partition := range partitions {
			key := tpKey{topic: topic, partition: partition}
			w, ok := c.workers[key]
			if !ok {
				continue
			}
			close(w.jobs)
			select {
			case <-w.done:
			case <-ctx.Done():
				logger.L.Warn("rebalance timeout, dropping queued work",
					"topic", topic, "partition", partition)
			}
			delete(c.workers, key)

			c.lagMu.Lock()
			delete(c.lag, key)
			c.lagMu.Unlock()
		}
	}
	if len(revoked) > 0 {
		topics := make([]string, 0, len(revoked))
		for topic := range revoked {
			topics = append(topics, topic)
		}
		logger.L.Info("partitions revoked", "topics", topics)
		if c.opts.OnRevoked != nil {
			c.opts.OnRevoked(topics)
		}
	}
}

func (c *Consumer) stopAll() {
	for key, w := range c.workers {
		close(w.jobs)
		<-w.done
		delete(c.workers, key)
	}
	c.lagMu.Lock()
	c.lag = make(map[tpKey]int64)
	c.lagMu.Unlock()
}

func (c *Consumer) Close() error {
	c.client.Close()
	return nil
}

func messages(rs []*kgo.Record) []broker.Message {
	out := make([]broker.Message, 0, len(rs))
	for _, r := range rs {
		out = append(out, broker.Message{
			Topic:       r.Topic,
			Key:         string(r.Key),
			Value:       r.Value,
			Headers:     headers(r),
			PublishTime: r.Timestamp,
			ID:          r,
		})
	}
	return out
}

func headers(r *kgo.Record) map[string]string {
	if len(r.Headers) == 0 {
		return nil
	}
	h := make(map[string]string, len(r.Headers))
	for _, kv := range r.Headers {
		h[kv.Key] = string(kv.Value)
	}
	return h
}

// Producer publishes with leader acks and key-based partitioning.
//
// The partitioner hashes the record key, which for the commands this service
// sends is the account_id. That is what keeps one account's commands in the
// order they were produced, so a close reaches trading before the next tick's
// re-send of the same decision.
type Producer struct {
	client *kgo.Client
}

// NewProducer connects a producer that cannot create topics.
//
// Auto-creation stays off: trading turns it on only so its dead-letter topics can
// appear on first use, and this service publishes no dead letters. A topic this
// service publishes to that does not exist is a misconfiguration, and the honest
// answer is an error, not a new empty topic nobody consumes.
func NewProducer(brokers []string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ProduceRequestTimeout(10*time.Second),
		kgo.ProducerLinger(time.Millisecond),
		kgo.RequestTimeoutOverhead(10*time.Second),
		kgo.RetryBackoffFn(func(attempt int) time.Duration {
			d := time.Duration(1<<uint(attempt)) * 50 * time.Millisecond
			if d > 2*time.Second {
				d = 2 * time.Second
			}
			return d
		}),
		kgo.RecordPartitioner(keyHashPartitioner{}),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{client: client}, nil
}

// Produce sends every message and waits for the broker to acknowledge them.
//
// The caller leaves the offsets uncommitted on a failure, so the same decision is
// re-made from the same records: no internal retry means no half-sent burst.
func (p *Producer) Produce(ctx context.Context, msgs []broker.Message) error {
	recs := make([]*kgo.Record, 0, len(msgs))
	for _, m := range msgs {
		r := &kgo.Record{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value}
		for k, v := range m.Headers {
			r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		recs = append(recs, r)
	}
	return p.client.ProduceSync(ctx, recs...).FirstErr()
}

func (p *Producer) Close() error {
	p.client.Close()
	return nil
}

// keyHashPartitioner routes a key to a stable partition. Consistency is what
// matters here, not matching any client's hash function: this family owns both
// ends and trading's partitioner is the same shape.
type keyHashPartitioner struct{}

func (keyHashPartitioner) ForTopic(string) kgo.TopicPartitioner { return keyHashPartitioner{} }

func (keyHashPartitioner) RequiresConsistency(*kgo.Record) bool { return true }

func (keyHashPartitioner) Partition(r *kgo.Record, n int) int {
	if n <= 0 {
		return 0
	}
	if len(r.Key) == 0 {
		// No key: any partition is fine, and a stable one is nicer than random.
		return int(fnv32(nil) % uint32(n))
	}
	return int(fnv32(r.Key) % uint32(n))
}

func fnv32(b []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(b)
	return h.Sum32()
}
