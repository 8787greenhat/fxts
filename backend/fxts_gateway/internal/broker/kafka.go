package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"fxts_gateway/internal/logger"
)

// kafka is the Kafka/Redpanda producer. One client for the whole process, since
// the client already pools connections and refreshes metadata itself.
type kafka struct {
	client *kgo.Client
}

func newKafka(brokers []string) (Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(keyHashPartitioner{}),
		// No kgo.AllowAutoTopicCreation(): the gateway must publish to a topic the
		// deployment created, not create one with the broker's default partition
		// count. fxts_trading opts in only for its DLQ topics, which it owns.
		//
		// No idempotent writes either: a retried publish can reach the broker twice,
		// and the receiver makes that harmless with the order_id primary key, so it
		// answers duplicate rather than double-executing. docs/adr/0003.
		kgo.DisableIdempotentWrite(),
	)
	if err != nil {
		return nil, fmt.Errorf("broker: cannot build the kafka client: %w", err)
	}
	return &kafka{client: client}, nil
}

// ProduceSync waits for the broker's ack, which is what makes "published" mean
// something to the caller: the gateway answers 202 accepted only once the record is
// on the broker, so a 202 never lies about a command that was lost.
func (k *kafka) Publish(ctx context.Context, topic string, msg Message) error {
	rec := &kgo.Record{Topic: topic, Key: msg.Key, Value: msg.Value}
	rec.Headers = headersOf(msg.Headers)

	if err := k.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("broker: publish to %s: %w", topic, err)
	}
	return nil
}

func (k *kafka) TopicExists(ctx context.Context, topic string) (bool, error) {
	name := topic
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &name}}

	resp, err := k.client.Request(ctx, req)
	if err != nil {
		return false, fmt.Errorf("broker: metadata request for %s: %w", topic, err)
	}
	md, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return false, errors.New("broker: unexpected metadata response")
	}

	for _, t := range md.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		err := kerr.ErrorForCode(t.ErrorCode)
		if errors.Is(err, kerr.UnknownTopicOrPartition) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("broker: metadata for %s: %w", topic, err)
		}
		// A topic the cluster reports with no partitions cannot be published to.
		return len(t.Partitions) > 0, nil
	}
	return false, nil
}

func (k *kafka) Close() error {
	k.client.Close()
	return nil
}

// keyHashPartitioner spreads messages by key, so one account's commands stay in
// order while different accounts spread across partitions. It is fxts_trading's
// partitioner reproduced rather than negotiated: both sides hash the key with the
// same function, so a key's partition is the same whichever client produced it.
//
// RequiresConsistency is what stops franz-go from batching records whose keys
// would land on different partitions together.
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

func headersOf(headers map[string]string) []kgo.RecordHeader {
	out := make([]kgo.RecordHeader, 0, len(headers))
	for name, value := range headers {
		out = append(out, kgo.RecordHeader{Key: name, Value: []byte(value)})
	}
	return out
}

// kafkaConsumerPollMax caps one poll. It bounds how many messages one Job can
// carry, which bounds how long one fan-out can take.
const kafkaConsumerPollMax = 200

// kafkaConsumer reads one topic under a group named after this instance.
//
// Offsets are never committed. Auto-commit is disabled rather than simply left
// alone, because franz-go would otherwise advance the group's position the moment
// it fetches — a position this service has no use for and would then be
// responsible for keeping true.
type kafkaConsumer struct {
	client *kgo.Client
	group  string
}

func newKafkaConsumer(o ConsumerOptions) (Consumer, error) {
	if len(o.KafkaBrokers) == 0 {
		return nil, errors.New("broker: a kafka consumer needs KAFKA_BROKERS")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(o.KafkaBrokers...),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topic),
		// The tail: a group that has never committed anything starts where the
		// topic ends, which is what a live stream is. franz-go would otherwise
		// begin at the topic's start for a brand-new group.
		kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()),
		kgo.DisableAutoCommit(),
		kgo.RequestTimeoutOverhead(10*time.Second),
		kgo.RetryBackoffFn(backoffFor),
		// A partition the group loses needs nothing here: nothing was ever
		// committed, so whoever owns it next reads it from wherever they started.
	)
	if err != nil {
		return nil, fmt.Errorf("broker: cannot build the kafka consumer: %w", err)
	}
	return &kafkaConsumer{client: client, group: o.Group}, nil
}

// Start polls until ctx is cancelled, handing each poll to handler inline. The
// handler is a fan-out that never blocks, so there is no worker pool to build
// here: a slow fan-out would hold up one poll, and the queue behind each
// connection is what absorbs it.
func (c *kafkaConsumer) Start(ctx context.Context, handler Handler) error {
	for {
		fetches := c.client.PollRecords(ctx, kafkaConsumerPollMax)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if fetches.IsClientClosed() {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			logger.L.Warn("broker: kafka fetch failed",
				"topic", topic, "partition", partition, "group", c.group, "error", err.Error())
		})

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			job := Job{
				Topic:     p.Topic,
				Partition: p.Partition,
				Msgs:      inboundOf(p.Records),
				// Nothing to store: "acknowledged" here means the fan-out is done.
				Commit: func() error { return nil },
			}
			if err := handler(ctx, job); err != nil {
				logger.L.Warn("broker: stream handler failed",
					"topic", job.Topic, "partition", job.Partition, "error", err.Error())
			}
		})
	}
}

func (c *kafkaConsumer) Close() error {
	c.client.Close()
	return nil
}

// backoffFor is the backoff curve fxts_trading's clients use: a broker that is
// unreachable should cost a growing pause rather than a spinning poll loop.
func backoffFor(attempt int) time.Duration {
	d := time.Duration(1<<uint(attempt)) * 50 * time.Millisecond
	if d > 2*time.Second {
		return 2 * time.Second
	}
	return d
}

// inboundOf renders records as Inbound messages, in the order the broker gave them.
func inboundOf(records []*kgo.Record) []Inbound {
	out := make([]Inbound, 0, len(records))
	for _, r := range records {
		out = append(out, Inbound{
			Topic:       r.Topic,
			Key:         string(r.Key),
			Value:       r.Value,
			Headers:     headersOfRecord(r.Headers),
			PublishTime: r.Timestamp,
		})
	}
	return out
}

func headersOfRecord(headers []kgo.RecordHeader) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	out := make(map[string]string, len(headers))
	for _, kv := range headers {
		out[kv.Key] = string(kv.Value)
	}
	return out
}
