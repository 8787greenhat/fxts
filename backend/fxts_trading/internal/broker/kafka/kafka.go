// Package kafka implements broker.Consumer and broker.Producer on Kafka,
// Redpanda or any Kafka-compatible broker.
//
// Two consumer shapes matter here, and they are opposite on purpose:
//
//   - command topics join one shared group, so each partition has exactly one
//     consumer and one account's commands stay in order;
//   - the quote topic joins a group named after the instance, so every instance
//     is its own group and receives every quote batch. Shared groups would make
//     each instance see a sixth of the prices, and accounts in partitions that
//     saw no quotes would reject everything with NO_QUOTE.
//
// Offsets are committed manually and only after the database transaction
// committed, which is what makes redelivery the expected case rather than an
// anomaly. See docs/adr/0001-at-least-once-with-natural-key-idempotency.md.
package kafka

import (
	"context"
	"hash/fnv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"fxts_trading/internal/broker"
	"fxts_trading/internal/logger"
)

// ConsumerOptions configures one Kafka consumer group.
type ConsumerOptions struct {
	Brokers []string
	Group   string
	Topics  []string
	// FromEarliest replays the topic on first join, when the group has no
	// committed offsets. Command topics want the tail instead: a replay of old
	// commands produces nothing but STALE_COMMAND rejections.
	FromEarliest bool
	// MaxPoll caps records per poll. It bounds how much work one Job can carry,
	// which bounds the blast radius of a rolled-back batch.
	MaxPoll int
	// QueueSize is how many Jobs may wait for a partition worker. Full means the
	// poll loop stops, so lag grows rather than memory.
	QueueSize int
	// OnRevoked runs after the lost partitions have stopped being served and
	// their workers have finished. The service uses it to drop the account
	// pre-check cache: after a rebalance we may be reading partitions we read
	// before, and the rows we remember may have moved.
	OnRevoked func(topics []string)
}

// Consumer polls assigned partitions and delivers one Job per partition poll.
//
// Each partition gets its own worker goroutine: a worker that blocks stops its
// own partition's delivery and leaves the others alone, which is what keeps one
// slow account from slowing the whole instance.
type Consumer struct {
	client *kgo.Client
	opts   ConsumerOptions

	// per partition: a queue of jobs plus a cancel that stops its worker
	workers map[tpKey]*partitionWorker
}

// commitTimeout bounds an offset commit. It gets its own context, not the
// poller's, so a shutdown signal cannot strand work that is already durable.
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

	c := &Consumer{opts: o, workers: make(map[tpKey]*partitionWorker)}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(o.Brokers...),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topics...),
		kgo.ConsumeStartOffset(offset),
		// Auto-commit would advance offsets the moment records are fetched, which
		// is before any transaction has committed. That turns a crash into silent
		// data loss, so committing is always our decision.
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
			if len(p.Records) == 0 {
				return
			}
			key := tpKey{topic: p.Topic, partition: p.Partition}
			w, ok := c.worker(key, ctx, handler)
			if !ok {
				// This partition was revoked while we were polling. Its offsets were
				// never committed, so the new owner reads these records again.
				return
			}
			job := broker.Job{
				Topic:     p.Topic,
				Partition: p.Partition,
				Msgs:      messages(p.Records),
				// Commit on a context of its own: a shutdown signal stops intake, it
				// must not strand work that has already been made durable. Kafka
				// offsets are cumulative, so the last record of a poll covers
				// everything before it.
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
			// the engine stops taking work and leaves the job unacked, which is what
			// makes a shutdown a replay rather than a loss.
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
// committed, so the new owner of the partition reads them again. Draining a
// queue we no longer own would only produce duplicate events.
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
		}
	}
	if c.opts.OnRevoked != nil && len(revoked) > 0 {
		topics := make([]string, 0, len(revoked))
		for topic := range revoked {
			topics = append(topics, topic)
		}
		c.opts.OnRevoked(topics)
	}
}

func (c *Consumer) stopAll() {
	for key, w := range c.workers {
		close(w.jobs)
		<-w.done
		delete(c.workers, key)
	}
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
// The partitioner hashes the record key, which for fx.trades is the account_id.
// That is what keeps one account's status events in the order they were produced.
type Producer struct {
	client *kgo.Client
}

func NewProducer(brokers []string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		// Poison messages create <topic>.dlq on first use; a local broker without
		// auto-creation would otherwise turn a dead letter into a produce error.
		kgo.AllowAutoTopicCreation(),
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
// The caller logs and counts a failure rather than retrying: the database row
// already records what happened, so a lost status message is recoverable by
// reading Postgres.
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
// matters here, not matching any client's hash function: we own both ends.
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
