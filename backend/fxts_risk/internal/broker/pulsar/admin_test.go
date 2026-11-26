package pulsar

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// adminServer stands in for the broker's HTTP admin API. It answers whatever the
// test says, and records the paths it was asked about: which endpoint was asked is
// half of what these tests are checking, because subscribing and producing both
// create a topic and the gate must not do either.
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

// The gate asks for metadata, which is the one read that cannot create a topic.
// Subscribing and producing both conjure one when the namespace allows
// auto-creation, and Pulsar standalone's does.
func TestExistsAsksForMetadataOnly(t *testing.T) {
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.Path)
		_, _ = w.Write([]byte(`{"broker":"127.0.0.1:8080"}`))
	}))
	defer srv.Close()

	name := TopicName{Tenant: "public", Namespace: "default", Name: "fx.quotes"}
	ok, err := newAdmin(srv.URL).exists(context.Background(), name)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []string{"/admin/v2/persistent/public/default/fx.quotes/metadata"}, asked,
		"a metadata read is the only request that cannot create the topic")
}

func TestExistsDistinguishesMissingFromCannotTell(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/metadata": `{"broker":"127.0.0.1:8080"}`,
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

// The backlog is what fxts_risk_consumer_lag means on Pulsar: messages this
// subscription has not acknowledged, which is the analogue of records behind a high
// watermark.
func TestBacklogReadsTheSubscriptionsBacklog(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"msgBacklogNoDelayed": 0,
			"subscriptions": {
				"fxts-risk-trades": {"msgBacklog": 7, "type": "Key_Shared"},
				"someone-elses-group": {"msgBacklog": 99}
			}
		}`,
	})

	lag, ok, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(7), lag, "another subscription's backlog is not this instance's lag")
}

// A partitioned topic's stats call answers one entry per partition, and brokers
// differ in whether they also fill the aggregate. Reading the aggregate when it is
// there and summing the partitions when it is not is what makes the metric the same
// number either way.
func TestBacklogSumsPartitionsWhenTheBrokerDoesNot(t *testing.T) {
	partitioned := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"subscriptions": {},
			"topics": {
				"persistent://public/default/fx.trades-partition-0": {
					"subscriptions": {"fxts-risk-trades": {"msgBacklog": 3}}
				},
				"persistent://public/default/fx.trades-partition-1": {
					"subscriptions": {"fxts-risk-trades": {"msgBacklog": 4}}
				}
			}
		}`,
	})

	lag, ok, err := newAdmin(partitioned.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(7), lag)

	aggregate := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"subscriptions": {"fxts-risk-trades": {"msgBacklog": 7}},
			"topics": {
				"persistent://public/default/fx.trades-partition-0": {
					"subscriptions": {"fxts-risk-trades": {"msgBacklog": 7}}
				}
			}
		}`,
	})

	lag, ok, err = newAdmin(aggregate.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(7), lag, "the aggregate is read as the total, not added to the partitions")
}

// A subscription the broker has never named is not a consumer that has caught up.
// Reporting it as zero would make a consumer that never subscribed look healthy on
// the one metric that exists to catch exactly that.
func TestBacklogAbsentIsNotBacklogZero(t *testing.T) {
	srv := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"subscriptions": {"another-group": {"msgBacklog": 5}}
		}`,
	})

	lag, ok, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
	require.NoError(t, err)
	require.False(t, ok, "no such subscription is not a measurement")
	require.Zero(t, lag)

	zero := adminServer(t, map[string]string{
		"/admin/v2/persistent/public/default/fx.trades/stats": `{
			"subscriptions": {"fxts-risk-trades": {"msgBacklog": 0}}
		}`,
	})

	lag, ok, err = newAdmin(zero.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
	require.NoError(t, err)
	require.True(t, ok, "a subscription the broker named at zero is a measurement")
	require.Zero(t, lag)
}

// A topic that existed at the gate and is gone now is a finding, and it is reported
// as one rather than as a backlog nobody can see.
func TestBacklogOfATopicThatVanishedIsAnError(t *testing.T) {
	srv := adminServer(t, nil)
	_, _, err := newAdmin(srv.URL).backlog(context.Background(),
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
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
		TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, "fxts-risk-trades")
	require.ErrorContains(t, err, "topic stats")
}
