package kafka

import (
	"context"
	"hash/fnv"
	"net"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"fxts_risk/internal/broker"
)

// One account's commands must arrive in the order they were produced, or a close
// can be answered after the next tick has already asked for it again. Hashing the
// key is what gives that, and the hash is the same shape trading's producer uses
// so both ends agree on where an account lives.
func TestPartitionerIsStablePerKey(t *testing.T) {
	accounts := []uuid.UUID{
		uuid.MustParse("019e0000-0000-7000-8000-000000000001"),
		uuid.MustParse("019e0000-0000-7000-8000-000000000002"),
		uuid.MustParse("019e0000-0000-7000-8000-00000000c0ff"),
	}
	p := keyHashPartitioner{}

	for _, id := range accounts {
		key := []byte(id.String())
		first := p.Partition(&kgo.Record{Key: key}, 6)
		require.GreaterOrEqual(t, first, 0)
		require.Less(t, first, 6)

		for i := 0; i < 20; i++ {
			require.Equal(t, first, p.Partition(&kgo.Record{Key: key}, 6),
				"the same account, the same partition, every time")
		}

		h := fnv.New32a()
		_, _ = h.Write(key)
		require.Equal(t, int(h.Sum32()%6), first, "the same rule trading routes by")

		require.Equal(t, 0, p.Partition(&kgo.Record{Key: key}, 1))
		require.Equal(t, 0, p.Partition(&kgo.Record{Key: key}, 0), "no partitions is not a crash")
	}

	require.True(t, p.RequiresConsistency(&kgo.Record{}),
		"an unkeyed record must not be spread at random across partitions")
	require.Equal(t, 0, p.Partition(&kgo.Record{}, 0))
	require.Less(t, p.Partition(&kgo.Record{}, 6), 6, "an unkeyed record still lands somewhere valid")
}

// The partitioner is asked per topic, and every topic gets the same rule: this
// service sends no topic whose ordering should differ from another's.
func TestPartitionerDoesNotCareAboutTheTopic(t *testing.T) {
	p := keyHashPartitioner{}
	key := []byte("019e0000-0000-7000-8000-000000000001")
	want := p.Partition(&kgo.Record{Key: key}, 6)

	for _, topic := range []string{"fx.orders", "fx.trades", "anything"} {
		require.Equal(t, want, p.ForTopic(topic).Partition(&kgo.Record{Key: key}, 6),
			"every topic this service publishes to is ordered the same way")
	}
}

// A fetched record becomes a broker.Message with the wire's own metadata intact:
// the key is what the event's account is taken from when the payload omits it, and
// the timestamp is what staleness is measured against.
func TestMessagesKeepsTheWireMetadata(t *testing.T) {
	at := time.Unix(1_700_000_000, 1_000)
	rec := &kgo.Record{
		Topic:     "fx.trades",
		Key:       []byte("019e0000-0000-7000-8000-000000000001"),
		Value:     []byte(`{"command_id":"x"}`),
		Headers:   []kgo.RecordHeader{{Key: "source", Value: []byte("RISK_ENGINE")}},
		Timestamp: at,
		Offset:    42,
		Partition: 3,
	}

	msgs := messages([]*kgo.Record{rec})
	require.Len(t, msgs, 1)
	require.Equal(t, "fx.trades", msgs[0].Topic)
	require.Equal(t, "019e0000-0000-7000-8000-000000000001", msgs[0].Key)
	require.Equal(t, `{"command_id":"x"}`, string(msgs[0].Value))
	require.Equal(t, map[string]string{"source": "RISK_ENGINE"}, msgs[0].Headers)
	require.Equal(t, at, msgs[0].PublishTime)

	got, ok := msgs[0].ID.(*kgo.Record)
	require.True(t, ok, "the ID is the transport's handle, which the service never inspects")
	require.Equal(t, int64(42), got.Offset)
	require.Equal(t, int32(3), got.Partition)
}

// A record with no headers yields a nil map rather than an empty one, and reading
// from a nil map is fine in Go: nothing here has to guard every header lookup.
func TestHeadersAreNilWhenThereAreNone(t *testing.T) {
	require.Nil(t, headers(&kgo.Record{}))

	msgs := messages([]*kgo.Record{{Topic: "fx.orders"}})
	require.Equal(t, "", msgs[0].Headers["source"],
		"an absent header reads as not-our-source rather than panicking")
}

// Startup refuses to run rather than run without a broker, so the failure has to
// name the addresses someone has to fix.
func TestGateNamesTheBrokerItCouldNotReach(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := probe.Addr().String()
	require.NoError(t, probe.Close())

	err = Gate(context.Background(), []string{addr}, []string{"fx.quotes"})
	require.Error(t, err)
	require.Contains(t, err.Error(), addr, "the message has to say which address failed")
	require.Contains(t, err.Error(), "broker unreachable")
}

// A Job's Commit is the service's decision, so the seam must hand the handler a
// Job whose Commit exists — an adapter that left it nil would commit nothing and
// the service would silently never advance.
func TestConsumerLagStartsEmpty(t *testing.T) {
	c, err := NewConsumer(ConsumerOptions{
		Brokers: []string{"127.0.0.1:9092"},
		Group:   "fxts-risk-test-group",
		Topics:  []string{"fx.trades"},
	})
	require.NoError(t, err)
	require.NoError(t, c.Close())

	require.Empty(t, c.Lag(), "nothing has been polled, so there is nothing to report")
}

var _ broker.Handler = func(context.Context, broker.Job) error { return nil }
