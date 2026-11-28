package pulsar

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// adminServer stands in for the broker's HTTP admin API. It answers whatever the
// test says, and records the paths it was asked about: which endpoint was asked is
// half of what these tests are checking, because subscribing and producing both
// create a topic and the gate must not do either.
//
// The shapes here are copied from what a real broker answers — `partitions` and
// `deleted` on `/partitions`, `subscriptions` on a partition's `stats` — because an
// endpoint invented here is exactly the mistake that let the gate report every real
// topic as missing.
func adminServer(t *testing.T, byPath map[string]string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := byPath[r.URL.Path]
		if !ok {
			// Pulsar's admin answers 404 with the reason in the body, so anything
			// unlisted is treated as a topic nobody created.
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("Topic not found"))
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// plainTopicAdmin is a broker that holds topic as an unpartitioned topic — the shape
// trading's dev stack auto-creates — and reports this subscription's backlog at
// whatever the test says. It saves every consumer test from spelling the endpoints
// twice: a backlog read is a partition count and one stats call.
func plainTopicAdmin(t *testing.T, stats string) *httptest.Server {
	t.Helper()
	return adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":0,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades/stats":      stats,
	})
}

func TestHealthyAcceptsWhatPulsarAnswers(t *testing.T) {
	for _, code := range []int{http.StatusNoContent, http.StatusOK} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code)
			}))
			defer srv.Close()

			require.NoError(t, newAdmin(srv.URL).healthy(context.Background()))
		})
	}
}

// A broker that answers the Pulsar protocol but not its admin API is usable for
// producing, so an admin answer that is not ok is reported as the admin being
// unreachable rather than as every topic being missing.
func TestHealthyReportsWhatTheAdminAnswered(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("Broker is not initialized"))
	}))
	defer srv.Close()

	err := newAdmin(srv.URL).healthy(context.Background())
	require.ErrorContains(t, err, srv.URL)
	require.ErrorContains(t, err, "Broker is not initialized",
		"the broker's own reason is the half an operator can act on")

	// A URL that answers nothing is a different finding, and the URL has to be in
	// it: a wrong PULSAR_ADMIN_URL is the most likely reason for this at startup.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := closed.URL
	closed.Close()
	require.ErrorContains(t, newAdmin(url).healthy(context.Background()), "not reachable")
}

// The gate asks for a topic's partition metadata, which is the one read that cannot
// create a topic. Subscribing and producing both conjure one when the namespace
// allows auto-creation, and Pulsar standalone's does.
//
// `/partitions` is the endpoint a real broker answers this on. There is no
// `/metadata` endpoint: it answers 404 for a topic that exists, which is how a
// gate written against it fails to start against a working broker.
func TestExistsAsksForThePartitionsEndpoint(t *testing.T) {
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.Path)
		_, _ = w.Write([]byte(`{"partitions":6,"deleted":false}`))
	}))
	defer srv.Close()

	name := TopicName{Tenant: "public", Namespace: "default", Name: "fx.quotes"}
	ok, err := newAdmin(srv.URL).exists(context.Background(), name)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []string{"/admin/v2/persistent/public/default/fx.quotes/partitions"}, asked,
		"a metadata read is the only request that cannot create the topic")
}

// One endpoint answers for both shapes a topic can have: trading's dev topics are
// auto-created as plain ones, and its documented cluster creates partitioned ones.
func TestExistsAnswersForBothTopicShapes(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.quotes/partitions": `{"partitions":0,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":6,"deleted":false}`,
	})

	for _, topic := range []string{"fx.quotes", "fx.trades"} {
		ok, err := newAdmin(srv.URL).exists(context.Background(), TopicName{
			Tenant: "public", Namespace: "default", Name: topic,
		})
		require.NoError(t, err)
		require.True(t, ok, topic+" exists whichever shape the broker holds it in")
	}

	// A deleted topic still has metadata, so a 200 alone is not evidence that
	// anything can publish to it.
	gone := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.orders/partitions": `{"partitions":6,"deleted":true}`,
	})
	ok, err := newAdmin(gone.URL).exists(context.Background(), TopicName{
		Tenant: "public", Namespace: "default", Name: "fx.orders",
	})
	require.NoError(t, err)
	require.False(t, ok, "metadata for a topic that was deleted is not a topic")
}

func TestExistsDistinguishesMissingFromCannotTell(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":6,"deleted":false}`,
	})

	ok, err := newAdmin(srv.URL).exists(context.Background(), TopicName{
		Tenant: "public", Namespace: "default", Name: "fx.trades",
	})
	require.NoError(t, err)
	require.True(t, ok, "the broker named the topic")

	// 404 is the only answer that means "nobody created this". Anything else is not
	// a measurement, and reporting it as a missing topic would send an operator to
	// create a topic that exists.
	ok, err = newAdmin(srv.URL).exists(context.Background(), TopicName{
		Tenant: "public", Namespace: "default", Name: "fx.quotes",
	})
	require.NoError(t, err)
	require.False(t, ok, "404 is the broker's honest answer for a topic nobody created")

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("Access denied on tenant public"))
	}))
	defer failing.Close()

	_, err = newAdmin(failing.URL).exists(context.Background(), TopicName{
		Tenant: "public", Namespace: "default", Name: "fx.quotes",
	})
	require.ErrorContains(t, err, "Access denied")
}

// The backlog is what the consumer lag metric means on Pulsar: messages this
// subscription has not acknowledged, which is the analogue of records behind a high
// watermark. A plain topic answers at its own name.
func TestBacklogReadsTheSubscriptionsBacklog(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.quotes/partitions": `{"partitions":0,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.quotes/stats": `{
			"msgBacklogNoDelayed": 0,
			"subscriptions": {
				"fxts-common-quotes-omarchy": {"msgBacklog": 7, "type": "Shared"},
				"someone-elses-group": {"msgBacklog": 99}
			}
		}`,
	})

	lag, ok, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.quotes"}, "fxts-common-quotes-omarchy")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(7), lag, "another subscription's backlog is not this instance's lag")
}

// A partitioned topic's stats endpoint at the topic's own name answers 404 — the
// broker serves stats per partition and nothing else — so the total is the sum of
// the partitions it reports.
func TestBacklogSumsThePartitionsTheBrokerServes(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":3,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades-partition-0/stats": `{
			"subscriptions": {"fxts-common-trades": {"msgBacklog": 3, "type": "Key_Shared"}}
		}`,
		"/admin/v2/persistent/public/default/fx.trades-partition-1/stats": `{
			"subscriptions": {"fxts-common-trades": {"msgBacklog": 4}}
		}`,
		"/admin/v2/persistent/public/default/fx.trades-partition-2/stats": `{
			"subscriptions": {"fxts-common-trades": {"msgBacklog": 0}}
		}`,
	})

	lag, ok, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(7), lag)
}

// A partition that has gone is a finding, not a zero to add to the sum: half a
// topic's backlog measured is a lag reading better than the truth.
func TestBacklogOfAPartitionThatVanishedIsAnError(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":3,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades-partition-0/stats": `{
			"subscriptions": {"fxts-common-trades": {"msgBacklog": 3}}
		}`,
	})

	_, _, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.ErrorContains(t, err, "fx.trades-partition-1")
	require.ErrorContains(t, err, "no longer exists")
}

// A subscription the broker has never named is not a consumer that has caught up.
// Reporting it as zero would make a consumer that never subscribed look healthy on
// the one metric that exists to catch exactly that.
func TestBacklogAbsentIsNotBacklogZero(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":0,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"subscriptions": {"another-group": {"msgBacklog": 5}}
		}`,
	})

	lag, ok, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.NoError(t, err)
	require.False(t, ok, "no such subscription is not a measurement")
	require.Zero(t, lag)

	zero := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":0,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"subscriptions": {"fxts-common-trades": {"msgBacklog": 0}}
		}`,
	})

	lag, ok, err = newAdmin(zero.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.NoError(t, err)
	require.True(t, ok, "a subscription the broker named at zero is a measurement")
	require.Zero(t, lag)
}

// A subscription named on some partitions and not others is still a measurement:
// the partitions that never had a message of this account's may name nobody yet.
func TestBacklogNamedOnSomePartitionsIsStillMeasured(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/partitions": `{"partitions":2,"deleted":false}`,
		"/admin/v2/persistent/public/default/fx.trades-partition-0/stats": `{
			"subscriptions": {"fxts-common-trades": {"msgBacklog": 2}}
		}`,
		"/admin/v2/persistent/public/default/fx.trades-partition-1/stats": `{
			"subscriptions": {}
		}`,
	})

	lag, ok, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(2), lag)
}

// A topic that existed at the gate and is gone now is a finding, and it is reported
// as one rather than as a backlog nobody can see.
func TestBacklogOfATopicThatVanishedIsAnError(t *testing.T) {
	srv := adminServer(t, nil)
	_, _, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.ErrorContains(t, err, "no longer exists")
}

// A body that is not the JSON the API promises is an error rather than a zero, for
// the same reason a missing subscription is: neither says the consumer caught up.
func TestBacklogOfAnUnreadableBodyIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html>proxy error</html>"))
	}))
	defer srv.Close()

	_, _, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-common-trades")
	require.ErrorContains(t, err, "topic metadata")
}

// dropServer answers a subscription deletion the way a broker does, and counts the
// attempts: whether the caller retried is as much of the contract as what it was
// asked to delete.
type dropServer struct {
	mu       sync.Mutex
	attempts int
	// replies is consumed one per request, and the last one repeats: a broker that
	// keeps refusing keeps refusing.
	replies []int
	asked   []string
}

func (d *dropServer) handler(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.attempts++
	d.asked = append(d.asked, r.Method+" "+r.URL.Path)

	reply := d.replies[len(d.replies)-1]
	if d.attempts < len(d.replies) {
		reply = d.replies[d.attempts-1]
	}
	if reply == http.StatusPreconditionFailed {
		// Pulsar's own reason for a consumer that has not finished leaving.
		w.WriteHeader(reply)
		_, _ = w.Write([]byte(`{"reason":"Subscription has active connected consumers"}`))
		return
	}
	w.WriteHeader(reply)
}

func (d *dropServer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.attempts
}

func (d *dropServer) paths() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.asked...)
}

func newDropServer(t *testing.T, replies ...int) (*httptest.Server, *dropServer) {
	t.Helper()
	d := &dropServer{replies: replies}
	srv := httptest.NewServer(http.HandlerFunc(d.handler))
	t.Cleanup(srv.Close)
	return srv, d
}

// A subscription is removed on the whole topic, which is what the admin API accepts
// and what covers every partition of a partitioned topic in one request: deleting a
// cursor a test created is how it leaves no backlog behind in someone else's topic.
func TestDropSubscriptionDeletesTheWholeTopic(t *testing.T) {
	srv, d := newDropServer(t, http.StatusNoContent)

	require.NoError(t, DropSubscription(context.Background(), srv.URL, "fx.trades", "fxts-common-test"))
	require.Equal(t, []string{"DELETE /admin/v2/persistent/public/default/fx.trades/subscription/fxts-common-test"}, d.paths())
	require.Equal(t, 1, d.count(), "a broker that said gone needs no second asking")
}

// 404 means there is nothing left to remove. It is a success rather than an error
// because whoever shares this subscription may have removed it first — a test with
// two consumers of one subscription deletes it once, not once per consumer.
func TestDropSubscriptionAcceptsABrokerThatDoesNotKnowIt(t *testing.T) {
	srv, d := newDropServer(t, http.StatusNotFound)
	require.NoError(t, DropSubscription(context.Background(), srv.URL, "fx.trades", "fxts-common-test"))
	require.Equal(t, 1, d.count())
}

// A consumer's Close is asynchronous from the broker's side of the connection, so the
// first deletion can arrive while the cursor still has a consumer on it. Waiting that
// out is what keeps a test's cleanup from leaving a subscription behind because it
// asked once, too early.
func TestDropSubscriptionWaitsForAConsumerToLeave(t *testing.T) {
	srv, d := newDropServer(t, http.StatusPreconditionFailed, http.StatusPreconditionFailed, http.StatusNoContent)

	require.NoError(t, DropSubscription(context.Background(), srv.URL, "fx.trades", "fxts-common-test"))
	require.Equal(t, 3, d.count(), "a refusal that clears is worth asking again")
}

// A refusal that never clears is an error rather than a loop: the deadline in ctx is
// what bounds it, and the broker's reason travels so the caller can see that it was a
// consumer that would not leave rather than a broker that would not answer.
func TestDropSubscriptionGivesUpOnAConsumerThatStays(t *testing.T) {
	srv, d := newDropServer(t, http.StatusPreconditionFailed)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	err := DropSubscription(ctx, srv.URL, "fx.trades", "fxts-common-test")
	require.ErrorContains(t, err, "active connected consumers")
	require.ErrorContains(t, err, "deadline exceeded")
	require.Greater(t, d.count(), 1, "it asked again before it gave up")
}

// A refusal this function cannot wait out — a broker declining on permissions — is
// reported once rather than retried until a deadline happens to run out.
func TestDropSubscriptionReportsARefusalItCannotWaitOut(t *testing.T) {
	srv, d := newDropServer(t, http.StatusForbidden)

	err := DropSubscription(context.Background(), srv.URL, "fx.trades", "fxts-common-test")
	require.ErrorContains(t, err, "403")
	require.Equal(t, 1, d.count())
}

// A topic name the service would refuse to subscribe to is refused here too, before
// anything is asked of the broker: the deletion is of a subscription on a topic this
// adapter would never have used.
func TestDropSubscriptionRefusesATopicItCannotName(t *testing.T) {
	srv, d := newDropServer(t, http.StatusNoContent)

	require.ErrorContains(t,
		DropSubscription(context.Background(), srv.URL, "non-persistent://public/default/fx.quotes", "fxts-common-test"),
		"not a persistent topic")
	require.Zero(t, d.count())
}
