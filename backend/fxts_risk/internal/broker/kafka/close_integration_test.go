//go:build integration

package kafka

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"fxts_risk/internal/broker"
	"fxts_risk/internal/model"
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
// Neither fxts_risk nor fxts_trading needs to be running for these.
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

// wireCommand is a published command as it arrives, read here rather than through
// model.ParseEvent because ParseEvent reads fx.trades events, which carry a status
// a command does not have. This is the shape trading's parser reads.
type wireCommand struct {
	SchemaVersion int    `json:"schema_version"`
	CommandID     string `json:"command_id"`
	CommandType   string `json:"command_type"`
	Source        string `json:"source"`
	Timestamp     int64  `json:"timestamp"`
	Payload       struct {
		UserID    string `json:"user_id"`
		AccountID string `json:"account_id"`
		CloseID   string `json:"close_id"`
		OrderID   string `json:"order_id"`
	} `json:"payload"`
}

// The wire contract against a real broker: a FORCE_CLOSE this service produces has
// to arrive keyed by account_id, carrying the source header, and decoding back into
// exactly the four UUIDs trading expects. Everything else in this repository
// asserts the shape of the bytes; only a broker says what a consumer receives.
func TestForceCloseSurvivesTheBroker(t *testing.T) {
	brokers := integrationBrokers(t)
	topic := integrationOrdersTopic(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	require.NoError(t, Gate(ctx, brokers, []string{topic}))

	accountID := uuid.NewV7()
	orderID := uuid.NewV7()
	closeID := uuid.NewV7()
	commandID := uuid.NewV7()

	prod, err := NewProducer(brokers)
	require.NoError(t, err)
	defer func() { require.NoError(t, prod.Close()) }()

	value := model.ClosePayload{
		CommandID: commandID, AccountID: accountID, CloseID: closeID, OrderID: orderID,
	}.Marshal()

	msg := broker.Message{
		Topic:   topic,
		Key:     accountID.String(),
		Value:   value,
		Headers: map[string]string{"source": model.SourceRiskEngine},
	}
	require.NoError(t, prod.Produce(ctx, []broker.Message{msg}))

	// A throwaway group reading from the start: its name is unique to this run, so
	// replaying the topic finds the message without depending on when trading's own
	// consumer happens to be subscribed.
	got := make(chan broker.Message, 64)
	cons, err := NewConsumer(ConsumerOptions{
		Brokers:      brokers,
		Group:        "fxts-risk-close-roundtrip-" + commandID.String(),
		Topics:       []string{topic},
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
				select {
				case got <- m:
				default:
				}
			}
			return job.Commit()
		})
	}()

	// 25s, not 15: the round trip exceeded 15s once in a `go test -race ./...` run in
	// which the other integration packages were competing for the same CPU, and a
	// broker slower than this is not passing a test that waits 15s anyway.
	deadline := time.After(25 * time.Second)
	found := false
	for !found {
		select {
		case <-deadline:
			t.Fatalf("no message for command_id %s on %s within 25s", commandID, topic)
		case m := <-got:
			var cmd wireCommand
			if err := json.Unmarshal(m.Value, &cmd); err != nil {
				continue
			}
			if cmd.CommandID != commandID.String() {
				continue
			}
			found = true

			require.Equal(t, accountID.String(), m.Key,
				"the key is the account_id, which is what keeps one account's commands ordered")
			require.Equal(t, model.SourceRiskEngine, m.Headers["source"],
				"trading filters on this header; without it the close is noise")

			require.Equal(t, model.SchemaVersion, cmd.SchemaVersion)
			require.Equal(t, "FORCE_CLOSE", cmd.CommandType)
			require.Equal(t, model.SourceRiskEngine, cmd.Source)
			require.NotZero(t, cmd.Timestamp, "trading ages the command against CMD_MAX_AGE from this")

			require.Equal(t, accountID.String(), cmd.Payload.AccountID)
			require.Equal(t, orderID.String(), cmd.Payload.OrderID)
			require.Equal(t, closeID.String(), cmd.Payload.CloseID)
			require.Equal(t, uuid.Nil().String(), cmd.Payload.UserID,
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

	require.NoError(t, Gate(ctx, brokers, []string{topic}))
	group := "fxts-risk-offset-test-" + uuid.NewV7().String()

	// Round one: read from the start and commit, the way the trade consumer does.
	committed := newOffsets()
	readOnce(t, ctx, brokers, group, topic, true, committed.add)
	require.NotEmpty(t, committed.all(), "the topic holds messages, or this test proves nothing")

	// Round two: the same group joining again sees nothing it already committed.
	// AtEnd is irrelevant here — a group with committed offsets resumes from them.
	again := newOffsets()
	readOnce(t, ctx, brokers, group, topic, false, again.add)

	require.Empty(t, again.all(),
		"a group that committed %d records across %d jobs must not be handed them again",
		committed.count(), committed.jobs())
}

// offsets is what one round of readOnce collected. A consumer gives every partition
// its own worker, so a handler counting into one map needs the lock: fx.trades has
// six partitions, and the race this guards is real delivery, not a test artefact.
type offsets struct {
	mu    sync.Mutex
	seen  map[int64]bool
	jobsN int
}

func newOffsets() *offsets { return &offsets{seen: make(map[int64]bool)} }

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

func (o *offsets) all() map[int64]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make(map[int64]bool, len(o.seen))
	for off, ok := range o.seen {
		out[off] = ok
	}
	return out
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
func offsetOf(m broker.Message) (int64, bool) {
	r, ok := m.ID.(*kgo.Record)
	if !ok {
		return 0, false
	}
	return r.Offset, true
}

// readOnce joins a group for a few seconds and stops it, which is how a restart is
// modelled: the process ends, the group's committed offsets are what the next one
// starts from.
func readOnce(t *testing.T, ctx context.Context, brokers []string, group, topic string,
	fromEarliest bool, onJob func(broker.Job)) {
	t.Helper()

	cons, err := NewConsumer(ConsumerOptions{
		Brokers:      brokers,
		Group:        group,
		Topics:       []string{topic},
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
