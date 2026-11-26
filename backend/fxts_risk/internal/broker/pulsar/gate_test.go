package pulsar

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// gateServer is a broker whose admin API answers health and knows the topics listed.
// It records what it was asked, because "it did not subscribe" is as much the point
// of the gate as "it found the topics": on Pulsar standalone, subscribing or
// producing creates a topic, so a gate that used either would pass a stack where
// nobody ever created the topics and the engine would watch an empty one.
type gateServer struct {
	mu     sync.Mutex
	asked  []string
	exists map[string]bool
	// unwell makes the health endpoint fail, which stands in for a broker answering
	// the Pulsar protocol but not its admin API.
	unwell bool
	server *httptest.Server
}

func newGateServer(t *testing.T, existing ...string) *gateServer {
	t.Helper()
	g := &gateServer{exists: map[string]bool{}}
	for _, topic := range existing {
		g.exists["/admin/v2/persistent/public/default/"+topic+"/metadata"] = true
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		g.asked = append(g.asked, r.URL.Path)
		g.mu.Unlock()

		if r.URL.Path == "/admin/v2/brokers/health" {
			if g.unwell {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("Broker is not initialized"))
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if g.exists[r.URL.Path] {
			_, _ = w.Write([]byte(`{"broker":"127.0.0.1:8080"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("Topic not found"))
	}))
	t.Cleanup(srv.Close)

	g.server = srv
	return g
}

func (g *gateServer) url() string { return g.server.URL }

func (g *gateServer) paths() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.asked...)
}

// Topics are trading's to create. The gate asks each by its full name — the bare
// TOPIC_* names are not what the admin API answers — and refuses to start without
// all three.
func TestGatePassesWhenEveryTopicExists(t *testing.T) {
	g := newGateServer(t, "fx.orders", "fx.quotes", "fx.trades")

	require.NoError(t, Gate(context.Background(), g.url(),
		[]string{"fx.orders", "fx.quotes", "fx.trades"}))
	require.Equal(t, []string{
		"/admin/v2/brokers/health",
		"/admin/v2/persistent/public/default/fx.orders/metadata",
		"/admin/v2/persistent/public/default/fx.quotes/metadata",
		"/admin/v2/persistent/public/default/fx.trades/metadata",
	}, g.paths(), "a health check and three metadata reads, and no subscribe")
}

// One missing topic names all of them: an operator who has not created the topics
// has not created any of them, and being told which are missing is the difference
// between running the setup and guessing.
func TestGateNamesEveryMissingTopic(t *testing.T) {
	g := newGateServer(t, "fx.trades")

	err := Gate(context.Background(), g.url(), []string{"fx.quotes", "fx.trades", "fx.orders"})
	require.Error(t, err)
	require.ErrorContains(t, err, "persistent://public/default/fx.orders")
	require.ErrorContains(t, err, "persistent://public/default/fx.quotes")
	require.NotContains(t, err.Error(), "fx.trades", "the topic that exists is not reported as missing")
	require.ErrorContains(t, err, "fxts_trading", "the error says who creates these topics")
	require.ErrorContains(t, err, "will not let a client conjure empty ones")
}

// An admin API that does not answer is not a broker with no topics. Conflating the
// two sends an operator to create topics that exist, so the health check runs first
// and nothing else is asked.
func TestGateRefusesAnUnreachableAdminWithoutNamingTopics(t *testing.T) {
	g := newGateServer(t, "fx.orders")
	g.unwell = true

	err := Gate(context.Background(), g.url(), []string{"fx.orders"})
	require.ErrorContains(t, err, "Broker is not initialized")
	require.NotContains(t, err.Error(), "fx.orders",
		"an admin that cannot be asked is not evidence that a topic is missing")
	require.Equal(t, []string{"/admin/v2/brokers/health"}, g.paths())
}

// A topic name this service cannot parse is a typo in TOPIC_*, and it is reported as
// that rather than as a topic the broker happens to be missing.
func TestGateRefusesAnUnparseableTopicName(t *testing.T) {
	g := newGateServer(t)

	err := Gate(context.Background(), g.url(), []string{"non-persistent://public/default/fx.quotes"})
	require.ErrorContains(t, err, "not a persistent topic")
	require.Equal(t, []string{"/admin/v2/brokers/health"}, g.paths(),
		"a typo is refused before the broker is asked about it")
}
