package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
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
