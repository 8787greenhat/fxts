//go:build integration

package pulsar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/require"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// These tests need a running Pulsar broker, for the same reason the Kafka suite
// does: they assert what a broker and a subscription actually do with a message —
// where a key routes, what a redelivery looks like, which cursor a restart resumes
// from, and how far behind the admin API says a subscription is. The fake-handle
// tests in this package can only re-state what the adapter was written to do.
//
// They are behind a build tag so an ordinary `go test ./...` never reaches for a
// broker, and they skip unless INTEGRATION=1 as well:
//
//	docker-compose --profile pulsar up -d pulsar   # in fxts_trading
//	INTEGRATION=1 go test -tags integration ./internal/broker/pulsar -race
//
// Trading's topics must already exist, as the gate refuses to create them, and
// the consuming service should be stopped while these run: the messages published here are not
// events it can apply, and a message it nacks comes back every nackRedeliveryDelay
// for as long as it stays subscribed. Each test names its own subscription uniquely
// and deletes it at the end, so a run leaves no cursor behind on the broker.
//
// These are the same topics the running service uses, and other processes publish on
// them: cmd/loadgen's events land on fx.trades, so a subscription that starts from
// Latest receives messages no test wrote. Every message published here carries a run
// marker, and deliveries counts only the messages carrying this run's marker. A count
// that included strangers would fail depending on whether someone else was trading,
// which is not a fact about Pulsar; the trade-off is that a stranger's message is
// committed rather than examined, so the cursor still moves.

const (
	defaultPulsarURL   = "pulsar://127.0.0.1:6650"
	defaultPulsarAdmin = "http://127.0.0.1:8082"
	defaultTrades      = "fx.trades"
	defaultOrders      = "fx.orders"
)

// integrationPulsar gives the two endpoints a Pulsar run needs and skips the test
// when it was not asked to talk to a broker. Both are required: the second is where
// a subscription's backlog comes from, so a run that had only the first would test
// the receive loop and not the metric.
func integrationPulsar(t *testing.T) (url, adminURL string) {
	t.Helper()
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a real Pulsar broker")
	}
	url = os.Getenv("PULSAR_URL")
	if url == "" {
		url = defaultPulsarURL
	}
	adminURL = os.Getenv("PULSAR_ADMIN_URL")
	if adminURL == "" {
		adminURL = defaultPulsarAdmin
	}
	return url, adminURL
}

func integrationTopic(t *testing.T, env, fallback string) string {
	t.Helper()
	if topic := os.Getenv(env); topic != "" {
		return topic
	}
	return fallback
}

// subscription names a subscription belonging to one test run, and registers its
// deletion before any consumer of it exists so the removal runs last: the broker
// refuses to delete a subscription with a connected consumer, and a test with two
// consumers of one subscription would otherwise try to delete it while its sibling is
// still there.
//
// Every name is unique because a subscription is the broker's, not the process's:
// reusing a name across runs inherits a cursor from the last one, and the resume test
// below would then be measuring someone else's stopping point.
func subscription(t *testing.T, kind, adminURL, topic string) string {
	t.Helper()
	sub := "fxts-common-" + kind + "-" + uuid.NewV7().String()
	t.Cleanup(func() { dropSubscription(t, adminURL, topic, sub) })
	return sub
}

// subscribeForTest subscribes the way the consuming service does, with the lag poll slowed down:
// these tests read the backlog by calling observeLag directly, and a poller on the
// default interval would only add admin traffic nobody is asserting on.
func subscribeForTest(t *testing.T, url, adminURL, topic, sub string, keyShared, fromEarliest bool) *Consumer {
	t.Helper()
	// Every test that calls this has already gated topic, so the set it subscribes
	// with is the one the broker confirmed; nothing here can subscribe a name the
	// test did not check.
	c, err := NewConsumer(ConsumerOptions{
		URL:          url,
		AdminURL:     adminURL,
		Topic:        topic,
		Verified:     broker.NewTopics(topic),
		Subscription: sub,
		KeyShared:    keyShared,
		FromEarliest: fromEarliest,
		ReceiverSize: 100,
		LagInterval:  time.Hour,
	})
	require.NoError(t, err)

	// Closing is not enough on its own: a subscription a test leaves behind keeps its
	// cursor on the broker and retains every message published after it for a
	// consumer that will never arrive. subscription registers that removal.
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

// dropSubscription deletes one subscription from the broker, which is how a test
// undoes what subscribing did, and reports a deletion the broker refused: a
// subscription left behind keeps its cursor and retains what comes after it for a
// consumer that never arrives.
func dropSubscription(t *testing.T, adminURL, topic, sub string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, DropSubscription(ctx, adminURL, topic, sub))
}

// requireGate is the startup gate with its assertion folded in: a test that needs a
// topic has already said so, and what comes back is the set it may use — the same
// hand-off the consuming service makes between Gate and its producers and consumers.
func requireGate(t *testing.T, ctx context.Context, adminURL string, topics ...string) *broker.Topics {
	t.Helper()
	verified, err := Gate(ctx, adminURL, topics)
	require.NoError(t, err)
	return verified
}

// The wire contract against a real broker: a FORCE_CLOSE the service produces
// arrives on a Key_Shared subscription — which is how trading consumes fx.orders —
// keyed by account_id, with the envelope intact including the zero user_id. The
// source travels inside the envelope rather than only as a property, which is what
// makes it survive a transport with no header concept to carry it in.
//
// The message is built and read through the contract's own functions — wire.NewCommand
// and wire.ParseEnvelope — because what matters here is that the bytes a producer
// writes are the bytes a consumer parses after they have been through a broker, not
// that either half agrees with a fixture.
func TestForceCloseSurvivesTheBroker(t *testing.T) {
	url, adminURL := integrationPulsar(t)
	topic := integrationTopic(t, "TOPIC_ORDERS", defaultOrders)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	verified := requireGate(t, ctx, adminURL, topic)

	prod, err := NewProducer(url, verified)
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

	require.NoError(t, prod.Produce(ctx, []broker.Message{{
		Topic:   topic,
		Key:     accountID.String(),
		Value:   value,
		Headers: map[string]string{"source": wire.SourceRiskEngine},
	}}))

	// A throwaway subscription reading from the start: its name is unique to this
	// run, so finding the message does not depend on when trading's own consumer
	// happens to be subscribed. Commands from earlier runs are replayed too and
	// skipped by command_id.
	got := make(chan broker.Message, 64)
	sub := subscription(t, "close-roundtrip", adminURL, topic)
	cons := subscribeForTest(t, url, adminURL, topic, sub, true, true)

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
			back, err := wire.ParseEnvelope(m.Value)
			if err != nil || back.CommandID != commandID {
				// Commands from earlier runs are in this replay too, so a record
				// that is not this run's is passed over rather than failed on.
				continue
			}
			found = true

			require.Equal(t, accountID.String(), m.Key,
				"the key is the account_id, which is what routes one account's commands to one consumer")
			require.Equal(t, wire.SourceRiskEngine, m.Headers["source"],
				"the property travels as a Pulsar property, for whoever filters on it")

			require.Equal(t, wire.SchemaVersion, back.SchemaVersion)
			require.Equal(t, wire.ForceClose, back.CommandType)
			require.Equal(t, wire.SourceRiskEngine, back.Source,
				"the envelope carries the source, which is what trading actually reads")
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

// delivery is one message one consumer was handed. A subscription has a worker per
// partition, so a handler counting into one slice needs the lock: fx.trades has six
// partitions in the dev stack, and the race this guards is real delivery rather than
// a test artefact.
type delivery struct {
	worker  string
	account string
	seq     int
	id      string
}

// deliveries counts the messages of one test run. The run marker is what separates
// them: see the note at the top of this file about traffic this suite did not publish.
type deliveries struct {
	run string

	mu        sync.Mutex
	seen      []delivery
	strangers int
}

func newDeliveries(run string) *deliveries { return &deliveries{run: run} }

// add records a message and reports whether it belongs to this run. A message from
// someone else is counted as a stranger rather than as a delivery: it is not this
// run's message to assert about, and on the nack test it is not this run's to leave
// unacked either.
func (d *deliveries) add(worker string, m broker.Message) bool {
	var body struct {
		Run       string `json:"run"`
		Seq       int    `json:"seq"`
		AccountID string `json:"account_id"`
	}
	if err := json.Unmarshal(m.Value, &body); err != nil {
		body.Seq = -1
	}
	if body.Run != d.run {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.strangers++
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen = append(d.seen, delivery{
		worker: worker, account: body.AccountID, seq: body.Seq, id: idOf(m),
	})
	return true
}

// count is this run's messages, which is what every assertion here is about.
func (d *deliveries) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.seen)
}

// note is what the run ignored, to put in a failure: a count that came up short is a
// different finding when strangers arrived than when nothing did.
func (d *deliveries) note() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.strangers == 0 {
		return "no other publisher's messages arrived"
	}
	return fmt.Sprintf("%d message(s) from other publishers arrived and were ignored", d.strangers)
}

// times is how many times one message id was delivered. A nacked message coming
// back twice is the finding; a payload that arrived twice under a new id is not.
func (d *deliveries) times(id string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, s := range d.seen {
		if s.id == id {
			n++
		}
	}
	return n
}

func (d *deliveries) ids() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, 0, len(d.seen))
	for _, s := range d.seen {
		out = append(out, s.id)
	}
	return out
}

// workersFor names the consumers that were handed this account's messages. More
// than one is the race Key_Shared exists to prevent.
func (d *deliveries) workersFor(account string) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	owners := map[string]bool{}
	for _, s := range d.seen {
		if s.account == account {
			owners[s.worker] = true
		}
	}
	out := make([]string, 0, len(owners))
	for worker := range owners {
		out = append(out, worker)
	}
	return out
}

// seqsInOrder is this account's sequence numbers in arrival order, which is what
// says whether a key's messages kept the order they were published in.
func (d *deliveries) seqsInOrder(account string) []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []int
	for _, s := range d.seen {
		if s.account == account {
			out = append(out, s.seq)
		}
	}
	return out
}

// idOf is the transport's own message id, which the service itself never looks at.
// This file does, because "did the same message come back" is a question only an id
// answers.
func idOf(m broker.Message) string {
	if id, ok := m.ID.(pulsar.MessageID); ok {
		return id.String()
	}
	return ""
}

// publishDeltas sends n events for each key, round-robin so no key's messages are
// all in one batch, on one producer: the same producer publishes a close burst, so
// this mirrors how the messages a consumer must keep ordered are actually written.
//
// Every body carries the run marker so deliveries can tell this test's messages from
// whatever else is being published on the topic.
func publishDeltas(t *testing.T, ctx context.Context, url, topic, run string, keys []uuid.UUID, n int) {
	t.Helper()

	// The topic was gated by the test that calls this, which is what a producer is
	// built from in a running process.
	prod, err := NewProducer(url, broker.NewTopics(topic))
	require.NoError(t, err)
	defer func() { require.NoError(t, prod.Close()) }()

	var msgs []broker.Message
	for seq := 0; seq < n; seq++ {
		for _, key := range keys {
			body, err := json.Marshal(map[string]any{"run": run, "seq": seq, "account_id": key.String()})
			require.NoError(t, err)
			msgs = append(msgs, broker.Message{
				Topic: topic,
				Key:   key.String(),
				Value: body,
			})
		}
	}
	require.NoError(t, prod.Produce(ctx, msgs))
}

// An acknowledged message must not come back. This is the whole reason a close
// delta is acknowledged only after it was applied: a replay of fx.trades would
// credit a balance twice against a snapshot that already contains it, and a broker
// that resumed from the start on every restart would make that the normal case.
func TestAnAcknowledgedMessageIsNotDeliveredAgain(t *testing.T) {
	url, adminURL := integrationPulsar(t)
	topic := integrationTopic(t, "TOPIC_TRADES", defaultTrades)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	requireGate(t, ctx, adminURL, topic)
	sub := subscription(t, "resume", adminURL, topic)
	run := uuid.NewV7().String()
	keys := []uuid.UUID{uuid.NewV7(), uuid.NewV7()}

	// Round one: subscribe, take what arrives, commit every message. Latest on a
	// first subscribe is what the trade consumer asks for, so publishing after
	// subscribing means this round sees only what it published.
	first := subscribeForTest(t, url, adminURL, topic, sub, true, false)
	round := newDeliveries(run)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = first.Start(runCtx, func(_ context.Context, job broker.Job) error {
			for _, m := range job.Msgs {
				round.add("first", m)
			}
			return job.Commit()
		})
	}()

	publishDeltas(t, ctx, url, topic, run, keys, 3)
	waitFor(t, 15*time.Second, func() bool { return round.count() == len(keys)*3 },
		func() string {
			return fmt.Sprintf("the consumer did not receive and commit what it published (%s)", round.note())
		})
	stop()
	waitClosed(t, done)
	require.NoError(t, first.Close())

	// Round two: the same subscription joining again, after round one's consumer is
	// gone — a second consumer still on the subscription would decide which of them
	// the partitions belong to, and "nothing arrived" would prove nothing about the
	// cursor. A first-subscribe position only applies to a subscription the broker
	// does not know yet, so this starts from where round one committed.
	time.Sleep(time.Second) // let the broker notice the departure
	second := subscribeForTest(t, url, adminURL, topic, sub, true, false)
	again := newDeliveries(run)
	runCtx2, stop2 := context.WithCancel(ctx)
	defer stop2()
	go func() {
		_ = second.Start(runCtx2, func(_ context.Context, job broker.Job) error {
			for _, m := range job.Msgs {
				again.add("second", m)
			}
			return job.Commit()
		})
	}()

	time.Sleep(3 * time.Second)
	require.Zero(t, again.count(),
		"a subscription that committed %d messages must not be handed them again", round.count())
}

// A handler that could not finish nacks its message, and a nacked message comes
// back. That is the Pulsar shape of leaving Kafka's offsets uncommitted: the
// decision is not lost, it is made again — which is what keeps a quote batch whose
// closes failed to publish unacknowledged rather than silently dropped.
func TestANackedMessageComesBack(t *testing.T) {
	url, adminURL := integrationPulsar(t)
	topic := integrationTopic(t, "TOPIC_TRADES", defaultTrades)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	requireGate(t, ctx, adminURL, topic)

	sub := subscription(t, "nack", adminURL, topic)
	cons := subscribeForTest(t, url, adminURL, topic, sub, true, false)
	run := uuid.NewV7().String()

	seen := newDeliveries(run)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		_ = cons.Start(runCtx, func(_ context.Context, job broker.Job) error {
			m := job.Msgs[0]
			if !seen.add("consumer", m) {
				// Not this run's message. Committing it keeps the subscription's
				// cursor moving and stops a stranger being redelivered while this
				// test waits for its own.
				return job.Commit()
			}

			// Failing on the first delivery only: the second is the redelivery the
			// test is waiting for, and committing it ends the run.
			if seen.times(idOf(m)) == 1 {
				return errors.New("the handler could not finish")
			}
			return job.Commit()
		})
	}()

	publishDeltas(t, ctx, url, topic, run, []uuid.UUID{uuid.NewV7()}, 1)

	waitFor(t, nackRedeliveryDelay+20*time.Second, func() bool {
		ids := seen.ids()
		return len(ids) > 1 && seen.times(ids[0]) == len(ids)
	}, func() string {
		return fmt.Sprintf("a nacked message was not redelivered (%s)", seen.note())
	})

	ids := seen.ids()
	require.Equal(t, ids[0], ids[1], "the same message id has to come back, not a new copy")
	require.Equal(t, 2, len(ids), "committing the redelivery ends it rather than looping")
}

// Key_Shared is the routing fx.trades depends on: one account's events go to one
// consumer, in order, so two closes for the same account cannot be applied
// concurrently by two workers. One subscription with two consumers is the only way
// to see it — a single consumer cannot tell routing from simply being the only
// consumer there is.
//
// The assertion is per key rather than per partition: the broker splits keys, not
// partitions, and it may hand a key to a different consumer after a rebalance. What
// must never happen is one key's messages being worked on by two consumers, which is
// why both are started before anything is published and given a moment to settle.
func TestKeySharedRoutesOneAccountToOneConsumer(t *testing.T) {
	url, adminURL := integrationPulsar(t)
	topic := integrationTopic(t, "TOPIC_TRADES", defaultTrades)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	requireGate(t, ctx, adminURL, topic)

	sub := subscription(t, "key-shared", adminURL, topic)
	run := uuid.NewV7().String()
	observed := newDeliveries(run)
	for _, worker := range []string{"first", "second"} {
		cons := subscribeForTest(t, url, adminURL, topic, sub, true, false)
		runCtx, stop := context.WithCancel(ctx)
		defer stop()
		w := worker
		go func() {
			_ = cons.Start(runCtx, func(_ context.Context, job broker.Job) error {
				for _, m := range job.Msgs {
					observed.add(w, m)
				}
				return job.Commit()
			})
		}()
	}

	// Give the broker a moment to hand out its key bundles before anything needs
	// routing: until it has, Key_Shared is still deciding who owns what.
	time.Sleep(2 * time.Second)

	keys := []uuid.UUID{uuid.NewV7(), uuid.NewV7(), uuid.NewV7()}
	publishDeltas(t, ctx, url, topic, run, keys, 4)
	waitFor(t, 30*time.Second, func() bool { return observed.count() == len(keys)*4 },
		func() string {
			return fmt.Sprintf("not every event reached a consumer (%s)", observed.note())
		})

	for _, key := range keys {
		require.Len(t, observed.workersFor(key.String()), 1,
			"account %s was worked on by more than one consumer", key)

		var want []int
		for seq := range 4 {
			want = append(want, seq)
		}
		require.Equal(t, want, observed.seqsInOrder(key.String()),
			"one account's events arrived out of the order they were published in")
	}
}

// The backlog the admin API reports is what the consumer lag metric means on Pulsar,
// and it is the only number that can catch a stalled fx.trades consumer: the client
// reports nothing about how far behind it is. The dev stack's fx.trades is
// partitioned, so this also pins that a partitioned topic's backlog is the sum of
// its partitions rather than a topic that answers 404 at its own name.
func TestLagIsTheBacklogTheBrokerReports(t *testing.T) {
	url, adminURL := integrationPulsar(t)
	topic := integrationTopic(t, "TOPIC_TRADES", defaultTrades)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	requireGate(t, ctx, adminURL, topic)

	sub := subscription(t, "lag", adminURL, topic)
	cons := subscribeForTest(t, url, adminURL, topic, sub, true, false)
	run := uuid.NewV7().String()

	// Subscribed but not receiving: everything published now is backlog, which is
	// the state the metric exists to report — a consumer that is there and is not
	// working through what arrived. What the subscription already holds is read
	// first, because trading publishes on this topic too and its events are backlog
	// as well: the finding is this run's three messages showing up, not the exact
	// total.
	idle := cons.Lag()[topic]

	keys := []uuid.UUID{uuid.NewV7()}
	publishDeltas(t, ctx, url, topic, run, keys, 3)

	waitFor(t, 15*time.Second, func() bool {
		cons.observeLag(ctx)
		return cons.Lag()[topic] >= idle+3
	}, func() string {
		return fmt.Sprintf("the admin API did not report the backlog of a subscription that is not receiving: %d, wanted at least %d", cons.Lag()[topic], idle+3)
	})

	lag := cons.Lag()
	require.Len(t, lag, 1,
		"lag is labelled by the configured topic name, not the partition the client names")
	require.GreaterOrEqual(t, lag[topic], idle+3)

	// Now receive and commit, and the same reading has to fall to zero: a number
	// that never moves would report a stall in a healthy process.
	caught := newDeliveries(run)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		_ = cons.Start(runCtx, func(_ context.Context, job broker.Job) error {
			for _, m := range job.Msgs {
				caught.add("consumer", m)
			}
			return job.Commit()
		})
	}()

	waitFor(t, 20*time.Second, func() bool {
		cons.observeLag(ctx)
		return cons.Lag()[topic] == 0
	}, func() string {
		return fmt.Sprintf("committing did not move the subscription's backlog, still %d (%s)",
			cons.Lag()[topic], caught.note())
	})
	require.Equal(t, 3, caught.count())
}

// waitFor polls until cond holds, then fails. Every assertion here is about a
// broker's own timing — dispatch, redelivery, the stats a partition reports — and a
// fixed sleep would make the suite slow to fail rather than slow to pass. The reason
// is read at the moment of failure rather than passed in, so a short count reports
// what the run had ignored alongside it.
func waitFor(t *testing.T, within time.Duration, cond func() bool, reason func() string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("%s (waited %s)", reason(), within)
}

// waitClosed waits for a consumer's Start to return after its context was
// cancelled, which is the shutdown the engine relies on: reconcile happens after the
// loop is gone, not while it is still receiving.
func waitClosed(t *testing.T, done chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the consumer did not stop within 10s of its context being cancelled")
	}
}

// Nothing in the service creates a topic. On Pulsar that is not a thing a client
// can decline: pulsar-client-go v0.21.0 has no option for it, and a namespace whose
// policy allows auto-creation answers a producer or a subscribe for a missing topic
// by creating one — measured against this broker, where both created a topic and
// neither reported an error. So the rule is the process refusing to ask, and it is
// measured here: the gate refuses a name nobody created, what the gate verified
// refuses it too without reaching the broker, and the namespace has the topics it had
// before and no more.
func TestNothingHereCreatesATopic(t *testing.T) {
	url, adminURL := integrationPulsar(t)
	topic := integrationTopic(t, "TOPIC_ORDERS", defaultOrders)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	name, err := ParseTopic(topic)
	require.NoError(t, err)

	// A name unique to this run, so "it is not there afterwards" cannot be a
	// leftover of somebody else's run.
	missing := "fx-common-does-not-create-" + uuid.NewV7().String()

	before := topicsIn(t, ctx, adminURL, name.Tenant, name.Namespace)
	require.NotContains(t, strings.Join(before, "\n"), missing,
		"the probe topic is not there to begin with")

	verified := requireGate(t, ctx, adminURL, topic)

	_, err = Gate(ctx, adminURL, []string{missing})
	require.ErrorContains(t, err, missing,
		"a topic nobody created is a fatal startup error, not a topic the service makes")

	prod, err := NewProducer(url, verified)
	require.NoError(t, err)
	err = prod.Produce(ctx, []broker.Message{{Topic: missing, Key: "k", Value: []byte("close")}})
	require.NoError(t, prod.Close())
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)

	_, err = NewConsumer(ConsumerOptions{
		URL:          url,
		AdminURL:     adminURL,
		Topic:        missing,
		Verified:     verified,
		Subscription: "fxts-common-no-create-" + uuid.NewV7().String(),
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)

	after := topicsIn(t, ctx, adminURL, name.Tenant, name.Namespace)
	require.NotContains(t, strings.Join(after, "\n"), missing,
		"neither the topic nor a partition of it was made, by the gate or the producer or the subscribe")
	for _, existing := range before {
		require.Contains(t, after, existing, "what existed before is still there")
	}
}

// topicsIn is the broker's own list of topic names in a namespace, which is what
// "nothing was created" has to be measured against. Pulsar 5.0.1 lists them at the
// persistent-topic path — `topics` and `topics-list` answer 404 on this broker — and
// lists a partitioned topic as its partitions, which is why the assertion above
// searches the joined list for a name rather than comparing one entry per topic.
func topicsIn(t *testing.T, ctx context.Context, adminURL, tenant, namespace string) []string {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		adminURL+"/admin/v2/persistent/"+url.PathEscape(tenant)+"/"+url.PathEscape(namespace), nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var names []string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&names))
	sort.Strings(names)
	return names
}
