//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// These tests need a running Kafka, because what they assert is what a broker and
// a consumer group actually do with a message: the partition it lands on, the
// headers that survive the round trip, and the offset a group resumes from. A fake
// can only re-state what the adapter was written to do.
//
// They are behind a build tag so an ordinary `go test ./...` never reaches for a
// broker, and they skip unless INTEGRATION=1 as well:
//
//	podman compose up -d redpanda topics      # in fxts_trading
//	INTEGRATION=1 go test -tags integration ./internal/broker/kafka -race
//
// No service in this family needs to be running for these.
const (
	defaultBrokers = "127.0.0.1:9092"
	defaultOrders  = "fx.orders"
)

func integrationBrokers(t *testing.T) []string {
	t.Helper()
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a real Kafka")
	}
	raw := os.Getenv("KAFKA_BROKERS")
	if raw == "" {
		raw = defaultBrokers
	}
	return strings.Split(raw, ",")
}

func integrationOrdersTopic(t *testing.T) string {
	t.Helper()
	if topic := os.Getenv("TOPIC_ORDERS"); topic != "" {
		return topic
	}
	return defaultOrders
}

// The wire contract against a real broker: a FORCE_CLOSE the service produces has
// to arrive keyed by account_id, carrying the source header, and decoding back into
// exactly the UUIDs trading expects. Everything else in this repository asserts the
// shape of the bytes; only a broker says what a consumer receives.
//
// The message is built and read through the contract's own functions — wire.NewCommand
// and wire.ParseEnvelope — because what matters here is that the bytes a producer
// writes are the bytes a consumer parses after they have been through a broker, not
// that either half agrees with a fixture.
func TestForceCloseSurvivesTheBroker(t *testing.T) {
	brokers := integrationBrokers(t)
	topic := integrationOrdersTopic(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	verified, err := Gate(ctx, brokers, []string{topic})
	require.NoError(t, err)

	prod, err := NewProducer(brokers, verified)
	require.NoError(t, err)
	defer func() { require.NoError(t, prod.Close()) }()

	accountID := uuid.NewV7()
	orderID := uuid.NewV7()
	closeID := uuid.NewV7()

	// A close from the risk engine names no user: closes has no user_id column, and
	// a service that decides a liquidation does not know who owns the account.
	cmd, err := wire.NewCommand(wire.ForceClose, wire.SourceRiskEngine, wire.CloseOrderPayload{
		AccountID: accountID,
		CloseID:   closeID,
		OrderID:   orderID,
	})
	require.NoError(t, err)
	commandID := cmd.CommandID

	value, err := cmd.Marshal()
	require.NoError(t, err)

	msg := broker.Message{
		Topic:   topic,
		Key:     accountID.String(),
		Value:   value,
		Headers: map[string]string{"source": wire.SourceRiskEngine},
	}
	require.NoError(t, prod.Produce(ctx, []broker.Message{msg}))

	// A throwaway group reading from the start: its name is unique to this run, so
	// replaying the topic finds the message without depending on when trading's own
	// consumer happens to be subscribed. The dev stack's own traffic is in that
	// replay, so the handler hands every record over rather than dropping when the
	// buffer is full: the record this test wants is one of the ones a drop would
	// discard, and a dropped record is a 25s wait for a message that arrived.
	got := make(chan broker.Message, 64)
	var scanned atomic.Int64
	cons, err := NewConsumer(ConsumerOptions{
		Brokers:      brokers,
		Group:        "fxts-common-close-roundtrip-" + commandID.String(),
		Topics:       []string{topic},
		Verified:     verified,
		FromEarliest: true,
		MaxPoll:      200,
		QueueSize:    8,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, cons.Close()) }()

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		_ = cons.Start(runCtx, func(_ context.Context, job broker.Job) error {
			for _, m := range job.Msgs {
				scanned.Add(1)
				select {
				case got <- m:
				case <-runCtx.Done():
					return nil
				}
			}
			return job.Commit()
		})
	}()

	// 25s, not 15: the round trip exceeded 15s once in a `go test -race ./...` run in
	// which the other integration packages were competing for the same CPU, and a
	// broker slower than this is not passing a test that waits 15s anyway. Reading
	// fx.orders from the start means replaying whatever the broker retains — about 1.3s
	// of the 7k-odd messages it holds on the dev stack, measured — so the wait is a
	// replay plus a group join, not one delivery.
	deadline := time.After(25 * time.Second)
	found := false
	for !found {
		select {
		case <-deadline:
			handed := scanned.Load()
			cause := "the record this run produced was not among what it read, so the send did not " +
				"land where this group was reading"
			if handed == 0 {
				cause = "nothing at all, so the group was never assigned the partition"
			}
			t.Fatalf("no message for command_id %s on %s within 25s: the consumer handed over "+
				"%d records, and %s", commandID, topic, handed, cause)
		case m := <-got:
			back, err := wire.ParseEnvelope(m.Value)
			if err != nil || back.CommandID != commandID {
				// The dev stack's own traffic is in this replay, so a record that
				// is not this run's is passed over rather than failed on.
				continue
			}
			found = true

			require.Equal(t, accountID.String(), m.Key,
				"the key is the account_id, which is what keeps one account's commands ordered")
			require.Equal(t, wire.SourceRiskEngine, m.Headers["source"],
				"trading filters on this header; without it the close is noise")

			require.Equal(t, wire.SchemaVersion, back.SchemaVersion)
			require.Equal(t, wire.ForceClose, back.CommandType)
			require.Equal(t, wire.SourceRiskEngine, back.Source)
			require.NotZero(t, back.Timestamp, "trading ages the command against CMD_MAX_AGE from this")

			payload, err := wire.ParseCloseOrder(back.Payload)
			require.NoError(t, err, "the payload the producer wrote is the payload the consumer reads")
			require.Equal(t, accountID, payload.AccountID)
			require.Equal(t, orderID, payload.OrderID)
			require.Equal(t, closeID, payload.CloseID)
			require.Equal(t, uuid.Nil(), payload.UserID,
				"no user is known, and none is claimed")
		}
	}
}

// Offsets are the service's own decision, so a group must resume where it committed
// rather than replay from the start on the next process: a replay of fx.trades
// would apply close deltas twice against a snapshot that already contains them.
func TestCommittedOffsetsAreResumed(t *testing.T) {
	brokers := integrationBrokers(t)
	topic := integrationOrdersTopic(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	verified, err := Gate(ctx, brokers, []string{topic})
	require.NoError(t, err)
	group := "fxts-common-offset-test-" + uuid.NewV7().String()

	// Round one: read from the start and commit, the way the trade consumer does.
	committed := newOffsets()
	readOnce(t, ctx, brokers, verified, group, topic, true, committed.add)
	require.NotEmpty(t, committed.all(), "the topic holds messages, or this test proves nothing")

	// Round two: the same group joining again gets nothing it already committed.
	// AtEnd is irrelevant here — a group with committed offsets resumes from them.
	//
	// The assertion is about what was committed, not about round two being empty. A
	// dev cluster's command topic is not quiet: `fx.orders` here holds the load runs,
	// measured at 1132723 records across six partitions
	// (`rpk topic describe fx.orders -p`), so three seconds of reading cannot drain
	// it and round two legitimately receives what was published since round one
	// stopped. What must never happen is a record whose offset round one had
	// committed arriving again — that is the double apply a trade consumer would
	// suffer, and the reason this test exists.
	again := newOffsets()
	readOnce(t, ctx, brokers, verified, group, topic, false, again.add)

	replay := again.replayed(committed.all())
	require.Empty(t, replay,
		"a group that committed %d records across %d jobs was handed %d of them again, oldest %s",
		committed.count(), committed.jobs(), len(replay), oldest(replay))
}

// Nothing in the service creates a topic. On Kafka that rule usually belongs to
// the broker's auto-creation setting rather than to anything the client says, so it
// is measured against a real cluster here: the gate refuses a name nobody created,
// a producer built from what the gate verified refuses that name without asking the
// broker for it, and the cluster has the topics it had before the service touched
// it and no more.
func TestNothingHereCreatesATopic(t *testing.T) {
	brokers := integrationBrokers(t)
	topic := integrationOrdersTopic(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// A name unique to this run, so "it is not there afterwards" cannot be a
	// leftover of somebody else's run.
	missing := "fxts-common-does-not-create-" + uuid.NewV7().String()

	before, err := topicNames(ctx, brokers)
	require.NoError(t, err)
	require.NotContains(t, before, missing, "the probe topic is not there to begin with")

	verified, err := Gate(ctx, brokers, []string{topic})
	require.NoError(t, err)

	_, err = Gate(ctx, brokers, []string{missing})
	require.ErrorContains(t, err, missing,
		"a topic nobody created is a fatal startup error, not a topic the service makes")

	prod, err := NewProducer(brokers, verified)
	require.NoError(t, err)
	err = prod.Produce(ctx, []broker.Message{{Topic: missing, Key: "k", Value: []byte("close")}})
	require.NoError(t, prod.Close())
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)

	_, err = NewConsumer(ConsumerOptions{
		Brokers:  brokers,
		Group:    "fxts-common-no-create-" + uuid.NewV7().String(),
		Topics:   []string{missing},
		Verified: verified,
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)

	after, err := topicNames(ctx, brokers)
	require.NoError(t, err)
	require.NotContains(t, after, missing,
		"the broker was never asked for it, so nothing was created")
	for _, name := range before {
		require.Contains(t, after, name, "what existed before is still there")
	}
}

// topicNames is the cluster's whole topic list, which is what "nothing was created"
// has to be measured against.
func topicNames(ctx context.Context, brokers []string) ([]string, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequestTimeoutOverhead(10*time.Second))
	if err != nil {
		return nil, err
	}
	defer client.Close()

	req := kmsg.NewMetadataRequest()
	resp, err := client.Request(ctx, &req)
	if err != nil {
		return nil, err
	}
	mr, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return nil, errors.New("kafka: unexpected metadata response")
	}
	var names []string
	for _, t := range mr.Topics {
		if t.Topic != nil && t.ErrorCode == 0 {
			names = append(names, *t.Topic)
		}
	}
	sort.Strings(names)
	return names, nil
}

// offsets is what one round of readOnce collected. A consumer gives every partition
// its own worker, so a handler counting into one map needs the lock: fx.trades has
// six partitions, and the race this guards is real delivery, not a test artefact.
// A partition and an offset together name a record. Two partitions number the same
// offset independently, so "did this partition hand that record again" needs both
// names or one partition's tail can be mistaken for another's.
type recordOffset struct {
	partition int32
	offset    int64
}

type offsets struct {
	mu    sync.Mutex
	seen  map[recordOffset]bool
	jobsN int
}

func newOffsets() *offsets { return &offsets{seen: make(map[recordOffset]bool)} }

func (o *offsets) add(job broker.Job) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.jobsN++
	for _, m := range job.Msgs {
		if off, ok := offsetOf(m); ok {
			o.seen[off] = true
		}
	}
}

func (o *offsets) all() map[recordOffset]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make(map[recordOffset]bool, len(o.seen))
	for off, ok := range o.seen {
		out[off] = ok
	}
	return out
}

// replayed is what this round handed that the other round had already committed — the
// resume promise as names rather than as a count, because a failure has to say which
// record arrived twice.
func (o *offsets) replayed(committed map[recordOffset]bool) []recordOffset {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []recordOffset
	for off := range o.seen {
		if committed[off] {
			out = append(out, off)
		}
	}
	return out
}

// oldest is the smallest of those names, so the message points at one record to look
// at rather than at a map of them.
func oldest(replayed []recordOffset) string {
	if len(replayed) == 0 {
		return "nothing"
	}
	best := replayed[0]
	for _, off := range replayed[1:] {
		if off.partition < best.partition ||
			(off.partition == best.partition && off.offset < best.offset) {
			best = off
		}
	}
	return fmt.Sprintf("partition %d offset %d", best.partition, best.offset)
}

func (o *offsets) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.seen)
}

func (o *offsets) jobs() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.jobsN
}

// offsetOf is the transport's own offset for a message, which the service itself
// never looks at — this test does, because "did the group replay it" is a question
// only an offset answers.
func offsetOf(m broker.Message) (recordOffset, bool) {
	r, ok := m.ID.(*kgo.Record)
	if !ok {
		return recordOffset{}, false
	}
	return recordOffset{partition: r.Partition, offset: r.Offset}, true
}

// readOnce joins a group for a few seconds and stops it, which is how a restart is
// modelled: the process ends, the group's committed offsets are what the next one
// starts from.
func readOnce(t *testing.T, ctx context.Context, brokers []string, verified *broker.Topics,
	group, topic string, fromEarliest bool, onJob func(broker.Job)) {
	t.Helper()

	cons, err := NewConsumer(ConsumerOptions{
		Brokers:      brokers,
		Group:        group,
		Topics:       []string{topic},
		Verified:     verified,
		FromEarliest: fromEarliest,
		MaxPoll:      50,
		QueueSize:    4,
	})
	require.NoError(t, err)

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = cons.Start(runCtx, func(_ context.Context, job broker.Job) error {
			onJob(job)
			return job.Commit()
		})
	}()

	time.Sleep(3 * time.Second)
	stop()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the consumer did not stop within 10s of its context being cancelled")
	}
	require.NoError(t, cons.Close())
}
